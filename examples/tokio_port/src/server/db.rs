//! The keys with their expirations, and the channels with their subscribers.

use core::time::Duration;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rsasync::buffer::Lease;
use rsasync::capacity::{Budget, Permit};
use rsasync::channel::mpmc::{self, Receiver, Sender};
use rsasync::clock::NativeClock;
use rsasync::event::Event;
use rsasync::task::{First, select, timer};
use rsasync::time::{Deadline, Instant};

use super::Error;

/// The most messages that wait for one subscriber. A subscriber with a full queue misses the next
/// ones.
const MESSAGES_MAX: u32 = 1024;

/// The longest wait for the next expiration. A timer refuses a deadline after its range of 795 days,
/// and an expiration can be later.
const PURGE_WAIT_MAX: Duration = Duration::from_hours(24);

/// A message in the queues of its subscribers. The last one that takes it ends its charge.
pub(super) struct Message {
    _charge: Permit,
    pub(super) channel: String,
    pub(super) bytes: Vec<u8>,
}

pub(super) struct Db {
    bytes: Budget,
    clock: NativeClock,
    state: Mutex<State>,
    /// Wakes [`Db::purge`] when a new key expires before all others.
    sooner: Event,
}

#[derive(Default)]
struct State {
    entries: HashMap<String, Entry>,
    /// The time of each expiration in nanoseconds of the clock, and its key.
    expirations: BTreeSet<(u64, String)>,
    channels: HashMap<String, Vec<Subscription>>,
    /// The number that the next subscriber gets.
    next_subscriber: u64,
}

struct Entry {
    value: Lease,
    expires: Option<u64>,
    _charge: Permit,
}

struct Subscription {
    subscriber: u64,
    messages: Sender<Arc<Message>>,
    _charge: Permit,
}

impl Db {
    pub(super) fn new(bytes: Budget, clock: NativeClock) -> Self {
        Self {
            bytes,
            clock,
            state: Mutex::default(),
            sooner: Event::new(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn get(&self, key: &str) -> Option<Lease> {
        self.state().entries.get(key).map(|entry| entry.value.clone())
    }

    /// Sets `key` to `value`, and removes it after `expire`.
    pub(super) fn set(&self, key: &str, value: &[u8], expire: Option<Duration>) -> Result<(), Error> {
        let charge = self.bytes.reserve((2 * key.len() + value.len()) as u64)?;
        let expires = match expire {
            Some(after) => Some(self.clock.now().checked_add(after)?.as_nanos()),
            None => None,
        };
        let entry = Entry {
            value: Lease::from(value.to_vec()),
            expires,
            _charge: charge,
        };
        let mut state = self.state();
        if let Some(old) = state.entries.insert(key.to_owned(), entry).and_then(|old| old.expires) {
            state.expirations.remove(&(old, key.to_owned()));
        }
        if let Some(expires) = expires {
            if state.expirations.first().is_none_or(|&(first, _)| expires < first) {
                self.sooner.notify_one();
            }
            state.expirations.insert((expires, key.to_owned()));
        }
        Ok(())
    }

    /// Removes each key at its expiration.
    pub(super) async fn purge(&self) -> Result<!, Error> {
        loop {
            let mut next = self.clock.now().checked_add(PURGE_WAIT_MAX)?;
            if let Some(expires) = self.remove_expired() {
                next = Instant::new(next.domain(), next.as_nanos().min(expires));
            }
            if let First::Left(fired) = select(timer(Deadline::at(next))?, self.sooner.wait()).await {
                fired?;
            }
        }
    }

    /// Removes the keys that expired, and gives the time of the next expiration.
    fn remove_expired(&self) -> Option<u64> {
        let mut state = self.state();
        let now = self.clock.now().as_nanos();
        while state.expirations.first()?.0 <= now {
            let (_, key) = state.expirations.pop_first()?;
            state.entries.remove(&key);
        }
        state.expirations.first().map(|&(next, _)| next)
    }

    /// Gives a message to each subscriber of `channel` that has room for it, and counts them.
    pub(super) fn publish(&self, channel: &str, bytes: &[u8]) -> Result<usize, Error> {
        let message = Arc::new(Message {
            _charge: self.bytes.reserve((channel.len() + bytes.len()) as u64)?,
            channel: channel.to_owned(),
            bytes: bytes.to_vec(),
        });
        let took = |subscription: &&Subscription| subscription.messages.try_send(Arc::clone(&message)).is_ok();
        let state = self.state();
        Ok(state.channels.get(channel).into_iter().flatten().filter(took).count())
    }

    /// A subscriber with no channel.
    pub(super) fn subscriber(&self) -> Result<Subscriber<'_>, Error> {
        let (sender, messages) = mpmc::channel(&self.bytes, MESSAGES_MAX)?;
        let mut state = self.state();
        state.next_subscriber += 1;
        Ok(Subscriber {
            db: self,
            number: state.next_subscriber,
            channels: BTreeSet::new(),
            sender,
            messages,
        })
    }
}

/// The channels of one client, and one queue for all their messages. Its drop leaves each channel.
pub(super) struct Subscriber<'a> {
    db: &'a Db,
    number: u64,
    pub(super) channels: BTreeSet<String>,
    sender: Sender<Arc<Message>>,
    pub(super) messages: Receiver<Arc<Message>>,
}

impl Subscriber<'_> {
    pub(super) fn subscribe(&mut self, channel: &str) -> Result<(), Error> {
        let subscription = Subscription {
            subscriber: self.number,
            messages: self.sender.clone(),
            _charge: self
                .db
                .bytes
                .reserve((2 * channel.len() + size_of::<Subscription>()) as u64)?,
        };
        if self.channels.insert(channel.to_owned()) {
            self.db
                .state()
                .channels
                .entry(channel.to_owned())
                .or_default()
                .push(subscription);
        }
        Ok(())
    }

    pub(super) fn unsubscribe(&mut self, channel: &str) {
        if self.channels.remove(channel) {
            self.leave(channel);
        }
    }

    fn leave(&self, channel: &str) {
        let mut state = self.db.state();
        if let Some(subscriptions) = state.channels.get_mut(channel) {
            subscriptions.retain(|subscription| subscription.subscriber != self.number);
            if subscriptions.is_empty() {
                state.channels.remove(channel);
            }
        }
    }
}

impl Drop for Subscriber<'_> {
    fn drop(&mut self) {
        self.channels.iter().for_each(|channel| self.leave(channel));
    }
}

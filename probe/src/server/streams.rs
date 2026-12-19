//! The stream comparison. The optional audit counts ownership transitions at the application boundary.

use core::alloc::Layout;
use core::num::NonZeroU32;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use rsasync::buffer::{Buffer as _, Lease};
use rsasync::local::TcpStream;
use rsasync::runtime::ReceiveBuffers;

use super::{Receive, send_all, value};

const SLOT: usize = 64 << 10;
const VIEW: usize = 16;
const INTERVAL: usize = 32;

#[derive(Clone)]
pub(super) struct Plan {
    pub(super) pools: ReceiveBuffers,
    period: Option<usize>,
    audit: Option<Arc<Mutex<Audit>>>,
}

impl Plan {
    pub(super) fn parse(arguments: &[String], receive: Receive) -> Result<Self, String> {
        let slots = value::<u32>(arguments, "stream-slots")?;
        if !(2..=2048).contains(&slots) {
            return Err("use 2 to 2048 stream slots including the whole pool".into());
        }
        let layout = Layout::from_size_align(SLOT, SLOT).map_err(|error| error.to_string())?;
        let incremental = receive == Receive::Regions;
        let pools = if incremental {
            let stream = NonZeroU32::new(slots - 1).ok_or("missing stream slots")?;
            ReceiveBuffers::new(NonZeroU32::MIN, layout).with_stream_regions(stream, layout)
        } else {
            ReceiveBuffers::new(NonZeroU32::new(slots).ok_or("missing whole slots")?, layout)
        };
        let period = if arguments.iter().any(|arg| arg == "--retain") {
            let bytes = value::<usize>(arguments, "retain")?;
            if !matches!(bytes, 64 | 4096) {
                return Err("use --retain 64 or 4096".into());
            }
            Some(INTERVAL * bytes)
        } else {
            None
        };
        let audit = arguments.iter().any(|arg| arg == "--audit").then(|| {
            Arc::new(Mutex::new(Audit {
                incremental,
                ..Audit::default()
            }))
        });
        Ok(Self { pools, period, audit })
    }

    pub(super) fn report(&self) -> Result<String, String> {
        let audit = self.audit.as_ref().ok_or("enable --audit to count slots")?;
        let a = audit.lock().map_err(|error| error.to_string())?;
        Ok(format!(
            "{{\"bytes\":{},\"regions\":{},\"suffixes\":{},\"returns\":{},\"live\":{},\"peak\":{},\"retained\":{},\"views\":{}}}",
            a.bytes,
            a.regions,
            a.suffixes,
            a.returns,
            a.slots.len(),
            a.peak,
            a.retained,
            a.views
        ))
    }

    pub(super) async fn echo(self, mut stream: TcpStream) {
        let (mut read, mut write) = stream.split();
        let mut held = Retained::default();
        while let Ok(receive) = read.recv_selected() {
            let Ok(Ok(buffer)) = receive.await else { break };
            if buffer.bytes().is_empty() {
                break;
            }
            let lease = Lease::from(buffer);
            if let Some(audit) = &self.audit {
                audit.lock().expect("audit").received(&lease);
            }
            let Ok(sent) = send_all(&mut write, lease).await else {
                break;
            };
            if let Some(period) = self.period {
                held.sent(&sent, period, self.audit.as_deref());
            }
            if let Some(audit) = &self.audit {
                audit.lock().expect("audit").release(&sent);
            }
        }
        if let Some(audit) = &self.audit {
            let mut a = audit.lock().expect("audit");
            a.drop_views(&held.current);
            a.drop_views(&held.next);
        }
        drop(held);
        if let Ok(close) = stream.close() {
            let _closed = close.await;
        }
    }
}

/// Each stream holds the last 16 bytes of the previous period while the next view arrives.
/// Each list has at most 16 entries, even when each receive gives only one byte.
#[derive(Default)]
struct Retained {
    offset: usize,
    current: Vec<Lease>,
    next: Vec<Lease>,
}

impl Retained {
    fn sent(&mut self, lease: &Lease, period: usize, audit: Option<&Mutex<Audit>>) {
        let mut start = 0;
        while start < lease.initialized() {
            let end = lease.initialized().min(start + (period - self.offset));
            let from = start + (period - VIEW).saturating_sub(self.offset);
            if from < end {
                let part = lease.view(from..end).expect("the view ends in this reply");
                if let Some(audit) = audit {
                    audit.lock().expect("audit").retain(&part);
                }
                self.next.push(part);
            }
            self.offset += end - start;
            start = end;
            if self.offset == period {
                if let Some(audit) = audit {
                    let mut a = audit.lock().expect("audit");
                    a.views += 1;
                    a.drop_views(&self.current);
                }
                self.current.clear();
                core::mem::swap(&mut self.current, &mut self.next);
                self.offset = 0;
            }
        }
    }
}

/// A split view lasts until the last byte of the next period. One receive can cross several.
#[test]
fn retained_bytes_follow_replies_across_split_and_combined_reads() {
    let period = INTERVAL * 64;
    let mut held = Retained::default();
    let mut data = vec![0; 4 * period];
    let bytes = |held: &Retained| {
        held.current
            .iter()
            .flat_map(|view| view.bytes().iter().copied())
            .collect::<Vec<_>>()
    };
    data[period - VIEW..period].copy_from_slice(b"first view bytes");
    data[4 * period - VIEW..].copy_from_slice(b"final view bytes");
    let send = |held: &mut Retained, range: core::ops::Range<usize>| {
        held.sent(&Lease::from(data[range].to_vec()), period, None)
    };
    send(&mut held, 0..period - 7);
    assert!(held.current.is_empty());
    send(&mut held, period - 7..2 * period - 1);
    assert_eq!(bytes(&held), b"first view bytes");
    send(&mut held, 2 * period - 1..4 * period);
    assert_eq!(bytes(&held), b"final view bytes");
}

/// A whole slot is released in one receive. Incremental regions can reach different tasks
/// out of order. Count their bytes and the live references before counting one return.
#[derive(Default)]
struct Audit {
    incremental: bool,
    slots: BTreeMap<usize, Slot>,
    peak: usize,
    retained: usize,
    bytes: u64,
    returns: u64,
    regions: u64,
    suffixes: u64,
    views: u64,
}

#[derive(Default)]
struct Slot {
    released: usize,
    owners: usize,
    views: usize,
}

impl Audit {
    fn received(&mut self, lease: &Lease) {
        let address = lease.as_ptr().addr();
        self.regions += 1;
        self.bytes += lease.initialized() as u64;
        self.suffixes += u64::from(!address.is_multiple_of(SLOT));
        let slot = self.slots.entry(address / SLOT).or_default();
        slot.owners += 1;
        slot.released += if self.incremental { lease.initialized() } else { SLOT };
        assert!(slot.released <= SLOT);
        self.peak = self.peak.max(self.slots.len());
    }

    fn retain(&mut self, lease: &Lease) {
        let slot = self
            .slots
            .get_mut(&(lease.as_ptr().addr() / SLOT))
            .expect("a live slot");
        self.retained += usize::from(slot.views == 0);
        slot.views += 1;
        slot.owners += 1;
    }

    fn drop_views(&mut self, views: &[Lease]) {
        for view in views {
            let slot = self.slots.get_mut(&(view.as_ptr().addr() / SLOT)).expect("a held slot");
            slot.views -= 1;
            self.retained -= usize::from(slot.views == 0);
            self.release(view);
        }
    }

    fn release(&mut self, lease: &Lease) {
        let key = lease.as_ptr().addr() / SLOT;
        let slot = self.slots.get_mut(&key).expect("a live slot");
        slot.owners -= 1;
        if slot.released == SLOT && slot.owners == 0 {
            self.slots.remove(&key);
            self.returns += 1;
        }
    }
}

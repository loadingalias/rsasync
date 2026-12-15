//! The group commit of the syncs of a file (R533): a sync that starts while a flush of its file
//! runs waits for the next flush, and that one flush serves each sync that waits. So each sync
//! covers each write that ended before it started, and the count of flushes is at most the count
//! of batches.

use alloc::vec::Vec;
use core::alloc::AllocError;

use super::{Held, Op, Target};
use crate::driver::{Completion, Driver, ECANCELED, Kind, OpId, Refused, Tag};
use crate::memory::room;

/// The flushes that run, and the syncs that wait for one: at most one entry for each operation.
#[derive(Debug)]
pub(crate) struct Group {
    /// Each flush that runs, with its file.
    flushes: Vec<(Target, OpId)>,
    /// Each sync that waits, with its file and the flags of its entry.
    riders: Vec<(Target, OpId, u32, Ride)>,
}

/// Where a sync that waits is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ride {
    /// It waits for the next flush of its file.
    Next,
    /// The flush `OpId` serves it.
    On(OpId),
    /// Its flush ended with this result.
    Ended(i32),
}

impl Group {
    /// The group of a driver with room for `operations` operations.
    pub(crate) fn new(operations: u32) -> Result<Self, AllocError> {
        Ok(Self {
            flushes: room(operations as usize)?,
            riders: room(operations as usize)?,
        })
    }

    /// Notes the end of the operation `id` with `result`: when it is a flush, each sync that it
    /// serves ends at the next [`Driver::attend`].
    pub(crate) fn ended(&mut self, id: OpId, result: i32) {
        if let Some(index) = self.flushes.iter().position(|&(_, flush)| flush == id) {
            self.flushes.swap_remove(index);
            for rider in &mut self.riders {
                if rider.3 == Ride::On(id) {
                    rider.3 = Ride::Ended(result);
                }
            }
        }
    }

    /// Whether a sync waits.
    pub(crate) const fn waits(&self) -> bool {
        !self.riders.is_empty()
    }

    /// Whether a flush of `file` runs.
    fn flushes(&self, file: &Target) -> bool {
        self.flushes.iter().any(|(running, _)| running.same(file))
    }
}

impl Driver {
    /// Starts a sync of `file` with the entry `flags`: a flush when none of the file runs, else a
    /// sync that waits for the next one.
    pub(super) fn begin_grouped(&mut self, file: Target, flags: u32) -> Result<Completion, Refused<()>> {
        self.own_target(&file, ())?;
        if !self.group.flushes(&file) {
            let completion = self.begin_fsync(file.clone(), Op::Sync, flags)?;
            self.group.flushes.push((file, completion.id().op));
            return Ok(completion);
        }
        let tag = Tag::new(file.resource(), Kind::File(Op::Sync));
        let id = self
            .open(tag, 0, (), |()| file.hold(Held::default()))
            .map_err(|(reason, value)| Refused { reason, value })?;
        self.count_start(&file);
        self.group.riders.push((file, id, flags, Ride::Next));
        Ok(self.completion(id, false))
    }

    /// Ends each sync whose flush ended, with its result, and starts one flush for the syncs of
    /// each file that wait while no flush of the file runs, with the strongest of their modes: the
    /// AND of their flags. A refused flush leaves its syncs waiting for a later turn.
    pub(crate) fn settle_syncs(&mut self) {
        let mut index = 0;
        while let Some(&(_, id, _, ride)) = self.group.riders.get(index) {
            if let Ride::Ended(result) = ride {
                self.group.riders.swap_remove(index);
                self.complete_now(id, result);
            } else {
                index += 1;
            }
        }
        for index in 0..self.group.riders.len() {
            let (file, _, _, ride) = &self.group.riders[index];
            if *ride != Ride::Next || self.group.flushes(file) {
                continue;
            }
            let file = file.clone();
            let next = |(rider, _, _, ride): &&(Target, OpId, u32, Ride)| *ride == Ride::Next && rider.same(&file);
            let flags = self
                .group
                .riders
                .iter()
                .filter(next)
                .fold(u32::MAX, |all, rider| all & rider.2);
            let Ok(flush) = self.begin_fsync(file.clone(), Op::Sync, flags) else {
                continue;
            };
            // The flush runs on with no future: its end serves the syncs.
            let flush = flush.id().op;
            for rider in &mut self.group.riders {
                if rider.3 == Ride::Next && rider.0.same(&file) {
                    rider.3 = Ride::On(flush);
                }
            }
            self.group.flushes.push((file, flush));
        }
    }

    /// Ends each sync that waits for a flush that has not started, at a teardown.
    pub(crate) fn end_waiting_syncs(&mut self) {
        let mut index = 0;
        while let Some(&(_, id, _, ride)) = self.group.riders.get(index) {
            if ride == Ride::Next {
                self.group.riders.swap_remove(index);
                self.complete_now(id, -ECANCELED);
            } else {
                index += 1;
            }
        }
    }
}

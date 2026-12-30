//! Writing: one record for each sync, and on to a new segment when one is full (Raft design
//! 13.4).

use crabraft_core::{Entry, HardState, Restored};

use crate::files::{FileError, Files};
use crate::format::{Content, Header, MOST_ENTRY_BYTES, Place, encode};
use crate::process::Operation;
use crate::recovery::{Identity, Repair, Tip, decide, segment_name};
use crate::refusal::{Cause, OpenError, StorageFailed};

/// The two sizes of the log. Neither is part of the format, and both may change between two
/// starts of a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogSettings {
    segment_bytes: u64,
    record_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("segment_bytes must be at least 1, and record_bytes at most {MOST_ENTRY_BYTES}")]
pub struct BadSettings;

impl LogSettings {
    /// # Errors
    /// If `segment_bytes` is 0 or `record_bytes` is above [`MOST_ENTRY_BYTES`].
    pub fn new(segment_bytes: u64, record_bytes: u64) -> Result<Self, BadSettings> {
        if segment_bytes < 1 || record_bytes > MOST_ENTRY_BYTES {
            return Err(BadSettings);
        }
        Ok(Self {
            segment_bytes,
            record_bytes,
        })
    }
}

/// The two records of a rollover, as bytes.
struct Rollover {
    segment: u64,
    /// The number of the header. The link has the one before it.
    number: u64,
    header: Vec<u8>,
    link: Vec<u8>,
}

/// The log of a node that runs.
#[derive(Debug)]
pub struct Log<F> {
    files: F,
    identity: Identity,
    settings: LogSettings,
    /// Where the next record goes, and what the last synced one says.
    tip: Tip,
    hard_state: HardState,
    failed: Option<StorageFailed>,
    reported: Vec<StorageFailed>,
}

pub(crate) fn done<T>(
    result: Result<T, FileError>,
    operation: Operation,
    file: &str,
) -> Result<T, StorageFailed> {
    result.map_err(|error| failed(file, Cause::Operation(operation, error)))
}

pub(crate) fn failed(file: &str, cause: Cause) -> StorageFailed {
    StorageFailed {
        file: file.to_owned(),
        cause,
    }
}

/// A length as the files count it. No slice is longer.
fn wide(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

/// Step two of recovery, in the order of Raft design 13.7. Gives the failures of step 5, which
/// change nothing.
fn repair(
    files: &mut impl Files,
    tip: &Tip,
    repair: &Repair,
) -> Result<Vec<StorageFailed>, StorageFailed> {
    // The leftover of a rollover is emptied and synced before it is deleted: Windows gives a
    // deletion no durability, and an old file that came back must not have a valid header.
    if let Some(leftover) = repair.leftover {
        let name = segment_name(leftover);
        done(files.set_len(&name, 0), Operation::SetLen, &name)?;
        done(files.sync(&name), Operation::Sync, &name)?;
        done(files.delete(&name), Operation::Delete, &name)?;
        done(files.sync_folder(), Operation::SyncFolder, &name)?;
    }
    let last = segment_name(tip.segment);
    if repair.tail {
        done(files.set_len(&last, tip.end), Operation::SetLen, &last)?;
    }
    // The same bytes at the same place make the pages dirty again, so that the sync has
    // something to do even after a sync that failed (rule K3).
    let written = &repair.written;
    let name = segment_name(written.segment);
    done(
        files.write(&name, written.at, &written.bytes),
        Operation::Write,
        &name,
    )?;
    done(files.sync(&name), Operation::Sync, &name)?;
    // The record written last can stand in the segment in front of the one that was cut.
    if repair.tail && written.segment != tip.segment {
        done(files.sync(&last), Operation::Sync, &last)?;
    }
    Ok(delete_unneeded(files, repair))
}

/// Step 5. The segments go from the oldest up and end at the first failure, so that the ones
/// that stay are still below a gap.
fn delete_unneeded(files: &mut impl Files, repair: &Repair) -> Vec<StorageFailed> {
    let mut delete = |name: &str| done(files.delete(name), Operation::Delete, name);
    let mut old = repair.old_segments.iter();
    let segment = old.find_map(|&id| delete(&segment_name(id)).err());
    let snapshots = repair.unused_snapshots.iter();
    let snapshots = snapshots.filter_map(|name| delete(name).err());
    segment.into_iter().chain(snapshots).collect()
}

impl<F: Files> Log<F> {
    /// Takes the lock, reads the log and decides (rules K10 and K11), and then repairs its end
    /// before anything can be promised (rule K3). Gives the log and what the core starts with.
    ///
    /// # Errors
    /// Why the node doesn't start, together with the files.
    pub fn open(
        mut files: F,
        identity: &Identity,
        settings: LogSettings,
    ) -> Result<(Self, Restored), (OpenError, F)> {
        let found = match decide(&mut files, identity) {
            Ok(found) => found,
            Err(refusal) => return Err((OpenError::Refused(Box::new(refusal)), files)),
        };
        let reported = match repair(&mut files, &found.tip, &found.repair) {
            Ok(reported) => reported,
            Err(failed) => return Err((OpenError::Failed(failed), files)),
        };
        let log = Self {
            files,
            identity: identity.clone(),
            settings,
            tip: found.tip,
            hard_state: HardState {
                term: found.restored.term,
                vote: found.restored.vote,
            },
            failed: None,
            reported,
        };
        Ok((log, found.restored))
    }

    /// Writes and syncs **one** record with the new term and vote and as many of the entries as
    /// `record_bytes` allows, at least one. Says how many it took: the caller calls again with
    /// the rest (rule K4).
    ///
    /// # Errors
    /// After the first error nothing is written any more, and every later call gives the same
    /// error (rule K2).
    pub fn store(
        &mut self,
        hard_state: HardState,
        entries: &[Entry],
    ) -> Result<usize, StorageFailed> {
        if let Some(failed) = &self.failed {
            return Err(failed.clone());
        }
        let result = self.write_record(hard_state, entries);
        if let Err(error) = &result {
            self.failed = Some(error.clone());
        }
        result
    }

    /// What the start couldn't delete. None of it stops the node.
    #[must_use]
    pub fn reported(&self) -> &[StorageFailed] {
        &self.reported
    }

    /// The files, to read.
    #[must_use]
    pub fn files(&self) -> &F {
        &self.files
    }

    /// The files, to plan a crash in a test.
    pub fn files_mut(&mut self) -> &mut F {
        &mut self.files
    }

    /// Ends the log and gives the files back.
    #[must_use]
    pub fn into_files(self) -> F {
        self.files
    }

    /// How many entries go into the next record.
    fn fit(&self, entries: &[Entry]) -> usize {
        let mut bytes = 0_u64;
        let fitting = entries.iter().take_while(|entry| {
            bytes = bytes.saturating_add(entry.counted_bytes());
            bytes <= self.settings.record_bytes
        });
        fitting.count().max(1).min(entries.len())
    }

    /// The link and the header of a rollover, encoded before anything is written.
    fn rollover(&self) -> Result<Rollover, StorageFailed> {
        let name = segment_name(self.tip.segment);
        let overflow = || failed(&name, Cause::Overflow);
        let segment = self.tip.segment.checked_add(1).ok_or_else(overflow)?;
        let linked = self.tip.number.checked_add(1).ok_or_else(overflow)?;
        let number = linked.checked_add(1).ok_or_else(overflow)?;
        // Both say what the last synced record says, never what the new `Ready` does.
        let header = Content::Header(Header {
            cluster: self.identity.cluster,
            node: self.identity.node,
            members: self.identity.members.clone(),
            snapshot: self.tip.snapshot,
            last_index: self.tip.last.0,
            last_term: self.tip.last.1,
        });
        let header_place = Place {
            segment,
            position: 0,
            sequence: number,
        };
        let link_place = Place {
            segment: self.tip.segment,
            position: self.tip.end,
            sequence: linked,
        };
        let does_not_fit = |_| failed(&name, Cause::DoesNotFit);
        let link = Content::Link { next: segment };
        Ok(Rollover {
            segment,
            number,
            header: encode(header_place, self.hard_state, &header).map_err(does_not_fit)?,
            link: encode(link_place, self.hard_state, &link).map_err(does_not_fit)?,
        })
    }

    /// Makes the next segment the one that is written, in the order of rule K8: the link comes
    /// last, so that it never leads to nothing.
    fn roll_over(&mut self, rollover: &Rollover) -> Result<(), StorageFailed> {
        let next = segment_name(rollover.segment);
        let current = segment_name(self.tip.segment);
        done(self.files.create(&next), Operation::Create, &next)?;
        done(
            self.files.write(&next, 0, &rollover.header),
            Operation::Write,
            &next,
        )?;
        done(self.files.sync(&next), Operation::Sync, &next)?;
        done(self.files.sync_folder(), Operation::SyncFolder, &next)?;
        done(
            self.files.write(&current, self.tip.end, &rollover.link),
            Operation::Write,
            &current,
        )?;
        done(self.files.sync(&current), Operation::Sync, &current)?;

        self.tip.segment = rollover.segment;
        self.tip.end = wide(rollover.header.len());
        self.tip.number = rollover.number;
        self.tip.holds_data = false;
        Ok(())
    }

    fn write_record(
        &mut self,
        hard_state: HardState,
        entries: &[Entry],
    ) -> Result<usize, StorageFailed> {
        let taken = entries.get(..self.fit(entries)).unwrap_or(entries);
        // A segment is full only with data in it, so that a new one never is.
        let full = self.tip.end >= self.settings.segment_bytes && self.tip.holds_data;
        let rollover = full.then(|| self.rollover()).transpose()?;
        // Behind the new header, or behind the last record.
        let (segment, at, last) = match &rollover {
            Some(next) => (next.segment, wide(next.header.len()), next.number),
            None => (self.tip.segment, self.tip.end, self.tip.number),
        };
        let name = segment_name(segment);
        // Everything that can't be written is found before anything is.
        let number = last
            .checked_add(1)
            .ok_or_else(|| failed(&name, Cause::Overflow))?;
        let place = Place {
            segment,
            position: at,
            sequence: number,
        };
        let record = encode(place, hard_state, &Content::Entries(taken.to_vec()))
            .map_err(|_| failed(&name, Cause::DoesNotFit))?;
        let end = at
            .checked_add(wide(record.len()))
            .ok_or_else(|| failed(&name, Cause::Overflow))?;

        if let Some(next) = &rollover {
            self.roll_over(next)?;
        }
        done(
            self.files.write(&name, at, &record),
            Operation::Write,
            &name,
        )?;
        done(self.files.sync(&name), Operation::Sync, &name)?;

        // Only now is this the last synced record.
        self.hard_state = hard_state;
        self.tip.end = end;
        self.tip.number = number;
        self.tip.holds_data = true;
        if let Some(last) = taken.last() {
            self.tip.last = (last.index, last.term);
        }
        Ok(taken.len())
    }
}

//! Writing: one record for each sync (Raft design 13.4).

use crabraft_core::{Entry, HardState, Restored};

use crate::files::{FileError, Files};
use crate::format::{Content, MOST_ENTRY_BYTES, Place, encode};
use crate::process::Operation;
use crate::recovery::{Identity, Tip, decide, segment_name};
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

/// The log of a node that runs.
#[derive(Debug)]
pub struct Log<F> {
    files: F,
    settings: LogSettings,
    /// Where the next record goes, and what the last synced one says.
    tip: Tip,
    hard_state: HardState,
    failed: Option<StorageFailed>,
}

fn done<T>(
    result: Result<T, FileError>,
    operation: Operation,
    file: &str,
) -> Result<T, StorageFailed> {
    result.map_err(|error| failed(file, Cause::Operation(operation, error)))
}

fn failed(file: &str, cause: Cause) -> StorageFailed {
    StorageFailed {
        file: file.to_owned(),
        cause,
    }
}

impl<F: Files> Log<F> {
    /// Takes the lock and reads the log (rules K10 and K11). Gives the log and what the core
    /// starts with.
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
        // A node never writes behind a tail or a leftover.
        if found.tip.needs_repair {
            return Err((OpenError::Unrepaired, files));
        }
        let log = Self {
            files,
            settings,
            tip: found.tip,
            hard_state: HardState {
                term: found.restored.term,
                vote: found.restored.vote,
            },
            failed: None,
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

    fn write_record(
        &mut self,
        hard_state: HardState,
        entries: &[Entry],
    ) -> Result<usize, StorageFailed> {
        let taken = entries.get(..self.fit(entries)).unwrap_or(entries);
        let name = segment_name(self.tip.segment);
        // Everything that can't be written is found before anything is.
        let number = self
            .tip
            .number
            .checked_add(1)
            .ok_or_else(|| failed(&name, Cause::Overflow))?;
        let place = Place {
            segment: self.tip.segment,
            position: self.tip.end,
            sequence: number,
        };
        let record = encode(place, hard_state, &Content::Entries(taken.to_vec()))
            .map_err(|_| failed(&name, Cause::DoesNotFit))?;
        let end = u64::try_from(record.len())
            .ok()
            .and_then(|len| self.tip.end.checked_add(len))
            .ok_or_else(|| failed(&name, Cause::Overflow))?;

        done(
            self.files.write(&name, self.tip.end, &record),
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

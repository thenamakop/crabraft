//! The log in memory: synced records, and at most one that isn't.

use crate::process::{Operation, Process};
use crate::record::Record;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogOp {
    Write,
    Sync,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StorageError {
    #[error("{0:?} failed")]
    Failed(LogOp),
    #[error("a record was written before the one before it was synced")]
    Unsynced,
}

/// A killed process changes nothing here. A power failure can lose the unsynced record.
#[derive(Clone, Debug, Default)]
pub struct MemLog {
    synced: Vec<Record>,
    unsynced: Option<Record>,
    /// The planted failure: the operation and how many calls of it are left until it fails.
    fail: Option<(LogOp, u32)>,
    /// Boxed, to keep the log small where an error returns it.
    process: Box<Process>,
}

impl MemLog {
    /// Adds a record that isn't durable until `sync`.
    ///
    /// # Errors
    /// If the planted failure is due, or the record before it isn't synced.
    pub fn write(&mut self, record: Record) -> Result<(), StorageError> {
        if !self.process.operate(Operation::Write).done() {
            return Err(StorageError::Failed(LogOp::Write));
        }
        self.run(LogOp::Write)?;
        if self.unsynced.is_some() {
            return Err(StorageError::Unsynced);
        }
        self.unsynced = Some(record);
        Ok(())
    }

    /// Makes the written record durable.
    ///
    /// # Errors
    /// If the planted failure is due. The record then stays unsynced.
    pub fn sync(&mut self) -> Result<(), StorageError> {
        if !self.process.operate(Operation::Sync).done() {
            return Err(StorageError::Failed(LogOp::Sync));
        }
        self.run(LogOp::Sync)?;
        self.synced.extend(self.unsynced.take());
        Ok(())
    }

    /// Power goes: the unsynced record reached the disk, or it didn't.
    pub fn power_failure(&mut self, keep_unsynced: bool) {
        let record = self.unsynced.take();
        self.synced.extend(record.filter(|_| keep_unsynced));
    }

    /// What a power failure would certainly leave.
    #[must_use]
    pub fn synced(&self) -> &[Record] {
        &self.synced
    }

    /// Every record that a read shows, in order.
    pub fn records(&self) -> impl Iterator<Item = &Record> {
        self.synced.iter().chain(&self.unsynced)
    }

    /// The `nth` call of `op` from now on fails. For tests.
    pub fn fail_nth(&mut self, op: LogOp, nth: u32) {
        self.fail = Some((op, nth));
    }

    /// The operations of this start. The caller of a node counts its messages and answers
    /// here, after the step that gave them: no step has both them and an operation of the log.
    pub fn process(&mut self) -> &mut Process {
        &mut self.process
    }

    fn run(&mut self, op: LogOp) -> Result<(), StorageError> {
        if let Some((planted, left)) = &mut self.fail
            && *planted == op
        {
            *left = left.saturating_sub(1);
            if *left == 0 {
                self.fail = None;
                return Err(StorageError::Failed(op));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crabraft_core::{HardState, Term};

    use super::*;
    use crate::process::Planned;
    use crate::record::Body;

    fn record(term: u64) -> Record {
        let hard_state = HardState {
            term: Term(term),
            vote: None,
        };
        Record {
            hard_state,
            body: Body::Entries(Vec::new()),
        }
    }

    fn terms(log: &MemLog) -> Vec<u64> {
        log.records()
            .map(|record| record.hard_state.term.0)
            .collect()
    }

    /// Term 1 synced, term 2 written only.
    fn log() -> MemLog {
        let mut log = MemLog::default();
        log.write(record(1)).unwrap();
        log.sync().unwrap();
        log.write(record(2)).unwrap();
        log
    }

    #[test]
    fn the_synced_records_leave_out_the_unsynced_one() {
        assert_eq!(log().synced(), [record(1)]);
    }

    #[test]
    fn a_killed_process_keeps_the_unsynced_record() {
        assert_eq!(terms(&log()), [1, 2]);
    }

    #[test]
    fn a_power_failure_may_drop_the_unsynced_record() {
        let mut log = log();
        log.power_failure(false);
        assert_eq!(terms(&log), [1]);
    }

    #[test]
    fn a_power_failure_may_keep_the_unsynced_record() {
        let mut log = log();
        log.power_failure(true);
        log.power_failure(false);
        assert_eq!(terms(&log), [1, 2]);
    }

    #[test]
    fn no_record_is_written_before_the_last_one_is_synced() {
        let mut log = log();
        assert_eq!(log.write(record(3)), Err(StorageError::Unsynced));
        assert_eq!(terms(&log), [1, 2]);
    }

    /// The counts of synced and of all records after a write and a sync, with a crash at
    /// the `k`-th of the two.
    fn crashed_at(k: u64, done: bool) -> (usize, usize) {
        let mut log = MemLog::default();
        let part = if done { u64::MAX } else { 0 };
        log.process().plan(k, Planned { tag: 0, part });
        let written = log.write(record(1));
        let synced = written.and_then(|()| log.sync());
        assert_eq!(synced.is_ok(), k == 2 && done, "nothing works after it");
        assert!(log.process().crashed().is_some());
        (log.synced().len(), log.records().count())
    }

    #[test]
    fn a_crash_at_a_write_or_a_sync_does_it_or_not() {
        assert_eq!(crashed_at(1, false), (0, 0));
        assert_eq!(crashed_at(1, true), (0, 1));
        assert_eq!(crashed_at(2, false), (0, 1));
        assert_eq!(crashed_at(2, true), (1, 1));
    }

    #[test]
    fn a_failed_write_adds_nothing() {
        let mut log = MemLog::default();
        log.fail_nth(LogOp::Write, 1);
        assert_eq!(
            log.write(record(1)),
            Err(StorageError::Failed(LogOp::Write))
        );
        assert_eq!(terms(&log), []);
    }

    #[test]
    fn a_failed_sync_leaves_the_record_unsynced() {
        let mut log = log();
        log.fail_nth(LogOp::Sync, 1);
        assert_eq!(log.sync(), Err(StorageError::Failed(LogOp::Sync)));
        log.power_failure(false);
        assert_eq!(terms(&log), [1]);
    }

    #[test]
    fn the_planted_failure_waits_for_its_turn() {
        let mut log = MemLog::default();
        log.fail_nth(LogOp::Sync, 2);
        assert_eq!(log.sync(), Ok(()));
        assert_eq!(log.write(record(1)), Ok(()));
        assert_eq!(log.sync(), Err(StorageError::Failed(LogOp::Sync)));
        assert_eq!(log.sync(), Ok(()));
    }
}

//! The operations of one start of a node, counted, and a crash or an error that is planned
//! for one of them (Sim 7.4).

use std::collections::BTreeMap;

/// What a start of a node does that others can see. Reads, lists and the lock change
/// nothing, so they aren't counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Write,
    Sync,
    Message,
    Answer,
    Create,
    SetLen,
    SyncFolder,
    SyncParent,
    Delete,
    MakeFolder,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Planned {
    /// Says which plan caused the crash or the error.
    pub tag: u64,
    /// How much of the operation is done, as a share of 2^64. See [`part_of`].
    pub part: u64,
}

/// From this part on, an operation that can't be done in part is done.
const HALF: u64 = 1 << 63;

/// How many of `n` bytes are done: `n × (part + 1) / 2^64`, so that 0 does nothing and
/// `u64::MAX` does everything.
#[must_use]
pub fn part_of(n: u64, part: u64) -> u64 {
    let product = u128::from(n).wrapping_mul(u128::from(part).wrapping_add(1));
    // At most `n`, so it fits.
    u64::try_from(product >> 64).unwrap_or(n)
}

/// What happens to an operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Turn {
    /// It is done as usual.
    Run,
    /// The process ends at it. This part of it is done.
    Crash(u64),
    /// It fails with an error. This part of it may have been done.
    Fail(u64),
    /// The process has ended before it.
    Dead,
}

impl Turn {
    /// Whether an operation that can't be done in part is done, and nothing fails.
    #[must_use]
    pub fn done(self) -> bool {
        match self {
            Self::Run => true,
            Self::Crash(part) => part >= HALF,
            Self::Fail(_) | Self::Dead => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Crashed {
    pub tag: u64,
    /// The number of the operation within the start, from 1.
    pub operation: u64,
    pub kind: Operation,
}

/// An injected error, and what the node did afterwards. A node that goes on after an error
/// is a violation (Sim 8.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failed {
    pub tag: u64,
    pub operation: u64,
    pub kind: Operation,
    pub after: After,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct After {
    /// A file operation that is counted. Reads and lists don't show here.
    pub files: bool,
    pub messages: bool,
    pub answers: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Process {
    operations: u64,
    /// The crashes, by the number of the operation at which the process ends.
    plans: BTreeMap<u64, Planned>,
    /// The errors, by the number of the first operation that may fail because of them.
    errors: BTreeMap<u64, Planned>,
    crashed: Option<Crashed>,
    failed: Option<Failed>,
}

impl Process {
    /// The process ends at its `k`-th operation from now on, `k` at least 1. Of two plans for
    /// one operation, the one that was made last counts.
    pub fn plan(&mut self, k: u64, planned: Planned) {
        let at = self.operations.saturating_add(k);
        self.plans.insert(at, planned);
    }

    /// The first file operation from the `k`-th on fails, `k` at least 1. The process lives.
    /// Every plan fires, and [`Process::failed`] keeps the first error.
    pub fn plan_error(&mut self, k: u64, planned: Planned) {
        let at = self.operations.saturating_add(k);
        self.errors.insert(at, planned);
    }

    /// Counts an operation and says what happens to it.
    pub fn operate(&mut self, kind: Operation) -> Turn {
        if self.crashed.is_some() {
            return Turn::Dead;
        }
        self.operations = self.operations.saturating_add(1);
        if let Some(failed) = &mut self.failed {
            match kind {
                Operation::Message => failed.after.messages = true,
                Operation::Answer => failed.after.answers = true,
                _ => failed.after.files = true,
            }
        }
        if let Some(plan) = self.plans.get(&self.operations) {
            self.crashed = Some(Crashed {
                tag: plan.tag,
                operation: self.operations,
                kind,
            });
            return Turn::Crash(plan.part);
        }
        let file = !matches!(kind, Operation::Message | Operation::Answer);
        if file
            && let Some((&at, &planned)) = self.errors.first_key_value()
            && at <= self.operations
        {
            self.errors.remove(&at);
            self.failed.get_or_insert(Failed {
                tag: planned.tag,
                operation: self.operations,
                kind,
                after: After::default(),
            });
            return Turn::Fail(planned.part);
        }
        Turn::Run
    }

    /// Forgets the waiting crashes and errors and gives their tags.
    pub fn drop_plans(&mut self) -> Vec<u64> {
        let plans = std::mem::take(&mut self.plans);
        let errors = std::mem::take(&mut self.errors);
        let waiting = plans.into_values().chain(errors.into_values());
        waiting.map(|planned| planned.tag).collect()
    }

    #[must_use]
    pub fn crashed(&self) -> Option<Crashed> {
        self.crashed
    }

    #[must_use]
    pub fn failed(&self) -> Option<Failed> {
        self.failed
    }

    /// The first error, and forgets it, so that a later one is kept. For an error that the
    /// node is allowed to go on after.
    pub fn take_failed(&mut self) -> Option<Failed> {
        self.failed.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn planned(tag: u64, done: bool) -> Planned {
        let part = if done { u64::MAX } else { 0 };
        Planned { tag, part }
    }

    #[test]
    fn a_part_is_nothing_at_0_and_everything_at_the_largest() {
        for (n, half) in [(1, 0), (187, 93)] {
            assert_eq!(part_of(n, 0), 0, "{n}");
            assert_eq!(part_of(n, u64::MAX), n, "{n}");
            assert_eq!(part_of(n, HALF), half, "{n}");
        }
        assert!(!Turn::Crash(HALF - 1).done());
        assert!(Turn::Crash(HALF).done());
    }

    #[test]
    fn the_process_ends_at_the_planned_operation() {
        for done in [false, true] {
            let mut process = Process::default();
            assert_eq!(process.operate(Operation::Sync), Turn::Run);
            process.plan(2, planned(7, done));
            assert_eq!(process.operate(Operation::Write), Turn::Run);
            assert_eq!(process.crashed(), None);
            let turn = process.operate(Operation::Sync);
            assert_eq!(turn, Turn::Crash(planned(7, done).part));
            assert_eq!(turn.done(), done);
            let crashed = Crashed {
                tag: 7,
                operation: 3,
                kind: Operation::Sync,
            };
            assert_eq!(process.crashed(), Some(crashed));
            // Nothing after it is done, and the crash stays the same one.
            assert_eq!(process.operate(Operation::Message), Turn::Dead);
            assert_eq!(process.operate(Operation::Answer), Turn::Dead);
            assert_eq!(process.crashed(), Some(crashed));
        }
    }

    #[test]
    fn the_plan_made_last_wins() {
        let mut process = Process::default();
        process.plan(1, planned(3, true));
        process.plan(1, planned(4, true));
        process.operate(Operation::Write);
        assert_eq!(process.crashed().map(|crashed| crashed.tag), Some(4));
    }

    #[test]
    fn an_earlier_operation_ends_it_before_a_later_plan() {
        let mut process = Process::default();
        process.plan(2, planned(1, true));
        process.plan(1, planned(2, true));
        process.operate(Operation::Write);
        process.operate(Operation::Sync);
        assert_eq!(process.crashed().map(|crashed| crashed.tag), Some(2));
    }

    #[test]
    fn an_error_waits_for_a_file_operation_and_ends_nothing() {
        let mut process = Process::default();
        process.plan_error(2, planned(5, false));
        assert_eq!(process.operate(Operation::Write), Turn::Run);
        assert_eq!(process.operate(Operation::Message), Turn::Run);
        assert_eq!(process.failed(), None);
        assert_eq!(process.operate(Operation::Sync), Turn::Fail(0));
        let failed = Failed {
            tag: 5,
            operation: 3,
            kind: Operation::Sync,
            after: After::default(),
        };
        assert_eq!(process.failed(), Some(failed));
        assert_eq!(process.crashed(), None);
        assert_eq!(process.operate(Operation::Write), Turn::Run);
    }

    #[test]
    fn every_planned_error_fires_and_the_first_is_kept() {
        let mut process = Process::default();
        process.plan_error(1, planned(5, false));
        assert_eq!(process.operate(Operation::Write), Turn::Fail(0));
        process.plan_error(1, planned(6, false));
        assert_eq!(process.operate(Operation::Sync), Turn::Fail(0));
        let failed = process.failed().unwrap();
        assert_eq!((failed.tag, failed.after.files), (5, true));
    }

    #[test]
    fn an_error_that_was_taken_leaves_room_for_the_next() {
        let mut process = Process::default();
        process.plan_error(1, planned(5, false));
        process.operate(Operation::Delete);
        assert_eq!(process.take_failed().map(|failed| failed.tag), Some(5));
        process.plan_error(1, planned(6, false));
        process.operate(Operation::Sync);
        assert_eq!(process.failed().map(|failed| failed.tag), Some(6));
    }

    #[test]
    fn what_comes_after_an_error_is_kept() {
        for (kind, after) in [
            (Operation::Delete, (true, false, false)),
            (Operation::Message, (false, true, false)),
            (Operation::Answer, (false, false, true)),
        ] {
            let mut process = Process::default();
            process.plan_error(1, planned(5, false));
            process.operate(Operation::Sync);
            process.operate(kind);
            let found = process.failed().unwrap().after;
            assert_eq!((found.files, found.messages, found.answers), after);
        }
    }

    #[test]
    fn a_crash_wins_over_an_error_at_the_same_operation() {
        let mut process = Process::default();
        process.plan_error(1, planned(1, false));
        process.plan(1, planned(2, false));
        assert_eq!(process.operate(Operation::Write), Turn::Crash(0));
        assert_eq!(process.failed(), None);
    }

    #[test]
    fn the_waiting_crashes_and_errors_are_dropped_together() {
        let mut process = Process::default();
        process.plan(3, planned(1, true));
        process.plan_error(3, planned(2, true));
        assert_eq!(process.drop_plans(), [1, 2]);
        for _ in 0..4 {
            assert_eq!(process.operate(Operation::Write), Turn::Run);
        }
    }
}

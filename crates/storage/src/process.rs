//! The operations of one start of a node, counted, and a crash that is planned for one of
//! them (Sim 7.4).

use std::collections::BTreeMap;

/// What a start of a node does that others can see. Reads aren't counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Write,
    Sync,
    Message,
    Answer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Planned {
    /// Says which plan caused the crash.
    pub tag: u64,
    /// The operation at the crash is done, or not at all.
    pub done: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Crashed {
    pub tag: u64,
    /// The number of the operation within the start, from 1.
    pub operation: u64,
    pub kind: Operation,
}

#[derive(Clone, Debug, Default)]
pub struct Process {
    operations: u64,
    /// By the number of the operation at which the process ends.
    plans: BTreeMap<u64, Planned>,
    crashed: Option<Crashed>,
}

impl Process {
    /// The process ends at its `k`-th operation from now on, `k` at least 1. Of two plans for
    /// one operation, the one that was made last counts.
    pub fn plan(&mut self, k: u64, planned: Planned) {
        let at = self.operations.saturating_add(k);
        self.plans.insert(at, planned);
    }

    /// Counts an operation and says whether it is done. After the crash none is.
    pub fn operate(&mut self, kind: Operation) -> bool {
        if self.crashed.is_some() {
            return false;
        }
        self.operations = self.operations.saturating_add(1);
        let Some(plan) = self.plans.get(&self.operations) else {
            return true;
        };
        self.crashed = Some(Crashed {
            tag: plan.tag,
            operation: self.operations,
            kind,
        });
        plan.done
    }

    /// Forgets the waiting crashes and gives their tags.
    pub fn drop_plans(&mut self) -> Vec<u64> {
        let plans = std::mem::take(&mut self.plans);
        plans.into_values().map(|planned| planned.tag).collect()
    }

    #[must_use]
    pub fn crashed(&self) -> Option<Crashed> {
        self.crashed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn planned(tag: u64, done: bool) -> Planned {
        Planned { tag, done }
    }

    #[test]
    fn the_process_ends_at_the_planned_operation() {
        for done in [false, true] {
            let mut process = Process::default();
            assert!(process.operate(Operation::Sync));
            process.plan(2, planned(7, done));
            assert!(process.operate(Operation::Write));
            assert_eq!(process.crashed(), None);
            assert_eq!(process.operate(Operation::Sync), done);
            let crashed = Crashed {
                tag: 7,
                operation: 3,
                kind: Operation::Sync,
            };
            assert_eq!(process.crashed(), Some(crashed));
            // Nothing after it is done, and the crash stays the same one.
            assert!(!process.operate(Operation::Message));
            assert!(!process.operate(Operation::Answer));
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
}

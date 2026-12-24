//! The state machine that stands behind the loop until the key-value store exists.

use crabraft_core::{Entry, LogIndex, Payload};

/// Keeps only a checksum of what it applied: FNV-1a, 64 bits, over index and command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TestMachine {
    applied: LogIndex,
    checksum: u64,
}

impl TestMachine {
    /// A machine that has everything up to `at`.
    #[must_use]
    pub fn new(at: LogIndex) -> Self {
        Self {
            applied: at,
            checksum: 0xcbf2_9ce4_8422_2325,
        }
    }

    pub fn apply(&mut self, entry: &Entry) {
        self.applied = entry.index;
        if let Payload::Command(command) = &entry.payload {
            for &byte in entry.index.0.to_le_bytes().iter().chain(command) {
                self.checksum = (self.checksum ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
            }
        }
    }

    #[must_use]
    pub fn applied(&self) -> LogIndex {
        self.applied
    }

    #[must_use]
    pub fn checksum(&self) -> u64 {
        self.checksum
    }
}

#[cfg(test)]
mod tests {
    use crabraft_core::Term;

    use super::*;

    fn apply(commands: &[(u64, Option<&str>)]) -> TestMachine {
        let mut machine = TestMachine::new(LogIndex(0));
        for &(index, command) in commands {
            let payload = command.map_or(Payload::Noop, |c| Payload::Command(c.into()));
            machine.apply(&Entry {
                index: LogIndex(index),
                term: Term(1),
                payload,
            });
        }
        machine
    }

    #[test]
    fn swapped_commands_give_another_checksum() {
        let ab = apply(&[(1, Some("a")), (2, Some("b"))]);
        let ba = apply(&[(1, Some("b")), (2, Some("a"))]);
        assert_ne!(ab.checksum(), ba.checksum());
    }

    #[test]
    fn the_checksum_depends_on_the_index() {
        assert_ne!(
            apply(&[(1, Some("a"))]).checksum(),
            apply(&[(2, Some("a"))]).checksum()
        );
    }

    #[test]
    fn a_noop_moves_applied_but_not_the_checksum() {
        let machine = apply(&[(1, None)]);
        assert_eq!(machine.applied(), LogIndex(1));
        assert_eq!(machine.checksum(), TestMachine::new(LogIndex(0)).checksum());
    }

    #[test]
    fn a_new_machine_starts_at_its_position() {
        assert_eq!(TestMachine::new(LogIndex(5)).applied(), LogIndex(5));
    }
}

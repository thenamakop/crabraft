//! What the checks see of a node: plain data, so that a test can write any situation (Sim 9.1).

use std::ops::{Deref, DerefMut};
use std::rc::Rc;

use crabraft_core::{Entry, LogIndex, NodeId, Restored, Role, Round, SnapshotMeta, Status, Term};
use crabraft_node::Node;
use crabraft_storage::{MemLog, replay};

/// A part of a view that most steps leave as it is. Views share it, so keeping one costs no
/// copy of the log. A change through a view copies it first, so no other view sees it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Shared<T>(Rc<T>);

impl<T> From<T> for Shared<T> {
    fn from(value: T) -> Self {
        Self(Rc::new(value))
    }
}

impl<T> Deref for Shared<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Clone> DerefMut for Shared<T> {
    fn deref_mut(&mut self) -> &mut T {
        Rc::make_mut(&mut self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct View {
    pub status: Status,
    pub snapshot: SnapshotMeta,
    /// The log above the snapshot position.
    pub entries: Shared<Vec<Entry>>,
    /// The last index that the state machine has applied.
    pub sm_applied: LogIndex,
    /// The checksum of the state machine.
    pub checksum: u64,
    /// What recovery would find if the power failed now.
    pub durable: Shared<Restored>,
}

impl View {
    /// A follower with nothing.
    #[must_use]
    pub fn new(id: NodeId) -> Self {
        let status = Status {
            id,
            role: Role::Follower,
            term: Term(0),
            vote: None,
            leader: None,
            commit: LogIndex(0),
            applied: LogIndex(0),
            persisted: LogIndex(0),
            elapsed: 0,
            timeout: 0,
            votes: Vec::new(),
            round: Round(0),
            beat: 0,
            broadcast_due: false,
            peers: Vec::new(),
        };
        Self {
            status,
            snapshot: SnapshotMeta::default(),
            entries: Shared::default(),
            sm_applied: LogIndex(0),
            checksum: 0,
            durable: Shared::default(),
        }
    }

    /// The view of a running node, with what is durable of it. It shares the entries with
    /// the view from before if they are the same.
    #[must_use]
    pub fn of(node: &Node, durable: Shared<Restored>, before: Option<&Self>) -> Self {
        let entries = match before {
            Some(before) if *before.entries == node.log().entries() => before.entries.clone(),
            _ => node.log().entries().to_vec().into(),
        };
        Self {
            status: node.status(),
            snapshot: node.log().snapshot(),
            entries,
            sm_applied: node.state().applied(),
            checksum: node.state().checksum(),
            durable,
        }
    }
}

/// What recovery would find if the power failed now: only what is synced.
pub(crate) fn durable_of(disk: &MemLog) -> Shared<Restored> {
    replay(disk.synced()).into()
}

#[cfg(test)]
mod tests {
    use crabraft_core::HardState;
    use crabraft_storage::{Body, Record};

    use super::*;

    #[test]
    fn durable_leaves_out_what_is_only_written() {
        let record = |term| Record {
            hard_state: HardState {
                term: Term(term),
                vote: None,
            },
            body: Body::Entries(Vec::new()),
        };
        let mut log = MemLog::default();
        log.write(record(1)).unwrap();
        log.sync().unwrap();
        log.write(record(2)).unwrap();
        assert_eq!(durable_of(&log).term, Term(1));
    }
}

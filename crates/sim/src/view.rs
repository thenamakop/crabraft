//! What the checks see of a node: plain data, so that a test can write any situation (Sim 9.1).

use crabraft_core::{Entry, LogIndex, NodeId, Restored, Role, Round, SnapshotMeta, Status, Term};
use crabraft_node::Node;
use crabraft_storage::{MemLog, replay};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct View {
    pub status: Status,
    pub snapshot: SnapshotMeta,
    /// The log above the snapshot position.
    pub entries: Vec<Entry>,
    /// The last index that the state machine has applied.
    pub sm_applied: LogIndex,
    /// The checksum of the state machine.
    pub checksum: u64,
    /// What recovery would find if the power failed now.
    pub durable: Restored,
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
            entries: Vec::new(),
            sm_applied: LogIndex(0),
            checksum: 0,
            durable: Restored::default(),
        }
    }

    /// The view of a running node, with what is durable of it.
    #[must_use]
    pub fn of(node: &Node, durable: Restored) -> Self {
        Self {
            status: node.status(),
            snapshot: node.log().snapshot(),
            entries: node.log().entries().to_vec(),
            sm_applied: node.state().applied(),
            checksum: node.state().checksum(),
            durable,
        }
    }
}

/// What recovery would find if the power failed now: only what is synced.
pub(crate) fn durable_of(disk: &MemLog) -> Restored {
    replay(disk.synced())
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

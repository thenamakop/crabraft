//! The simulator's own memory of what happened, outside all nodes (Raft 15.1). It only grows.

use std::collections::BTreeMap;

use crabraft_core::{Entry, LogIndex, NodeId, Payload, Term};

/// Who put something into the record, and at which event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Origin {
    pub node: NodeId,
    pub event: u64,
}

/// A committed entry: what entry was committed, the term of the leader that committed it, and the origin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Committed {
    pub entry: Entry,
    pub by_term: Term,
    pub origin: Origin,
}

/// An entry as it was first seen in a log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    pub payload: Payload,
    pub previous_term: Term,
    pub origin: Origin,
}

#[derive(Debug, Default)]
pub struct Record {
    pub(crate) leaders: BTreeMap<Term, Origin>,
    /// By voter and term: the candidate.
    pub(crate) votes: BTreeMap<(NodeId, Term), (NodeId, Origin)>,
    pub(crate) entries: BTreeMap<(LogIndex, Term), Stored>,
    /// Index → (checksum after this index was first applied, origin that first applied it).
    pub(crate) state: BTreeMap<LogIndex, (u64, Origin)>,
    /// Index → committed entry, with the term of the leader that committed it.
    pub(crate) committed: BTreeMap<LogIndex, Committed>,
}

impl Record {
    #[must_use]
    pub fn leader(&self, term: Term) -> Option<NodeId> {
        self.leaders.get(&term).map(|origin| origin.node)
    }

    #[must_use]
    pub fn vote(&self, voter: NodeId, term: Term) -> Option<NodeId> {
        self.votes
            .get(&(voter, term))
            .map(|(candidate, _)| *candidate)
    }

    #[must_use]
    pub fn entry(&self, index: LogIndex, term: Term) -> Option<&Stored> {
        self.entries.get(&(index, term))
    }

    #[must_use]
    pub fn committed_entry(&self, index: LogIndex) -> Option<&Committed> {
        self.committed.get(&index)
    }

    #[must_use]
    pub fn state_at(&self, index: LogIndex) -> Option<(u64, Origin)> {
        self.state.get(&index).copied()
    }
}

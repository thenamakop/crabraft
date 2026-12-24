//! The simulator's own memory of what happened, outside all nodes (Raft 15.1). It only grows.

use std::collections::BTreeMap;

use crabraft_core::{LogIndex, NodeId, Payload, Term};

/// Who put something into the record, and at which event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Origin {
    pub node: NodeId,
    pub event: u64,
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
}

//! What nodes send each other (Raft design 6).

use alloc::vec::Vec;

use crate::types::{Entry, LogIndex, NodeId, Term};

/// Numbers a leader's broadcasts within its term, from 1.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Round(pub u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub from: NodeId,
    pub to: NodeId,
    /// The sender's current term.
    pub term: Term,
    pub body: Body,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Body {
    RequestVote {
        last_index: LogIndex,
        last_term: Term,
    },
    VoteReply {
        granted: bool,
    },
    AppendEntries {
        prev_index: LogIndex,
        prev_term: Term,
        entries: Vec<Entry>,
        commit: LogIndex,
        round: Round,
    },
    InstallSnapshot {
        index: LogIndex,
        term_at_index: Term,
        round: Round,
    },
    /// The answer to `AppendEntries` and `InstallSnapshot`.
    AppendReply(AppendOutcome),
    /// Asks whether a vote would be granted, without changing a term.
    PreVote {
        /// The sender's term plus one.
        proposed_term: Term,
        last_index: LogIndex,
        last_term: Term,
    },
    PreVoteReply {
        proposed_term: Term,
        granted: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendOutcome {
    /// The sender's log equals the leader's up to `match_index`, and it is synced.
    Accepted { match_index: LogIndex, round: Round },
    /// The log doesn't hold the entry before the ones sent. The rest is a hint.
    Rejected {
        conflict_term: Term,
        conflict_index: LogIndex,
        round: Round,
    },
    /// The leader's term is over. It has no round, so that it can't confirm a read.
    StaleTerm,
}

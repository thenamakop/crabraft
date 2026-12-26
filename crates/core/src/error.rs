use crate::types::{LogIndex, NodeId, Term};

/// Why the core stopped for good.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StopReason {
    /// A term or an index can't grow any further.
    #[error("a term or an index overflowed")]
    Overflow,
    /// Another node sent as leader of a term that this node leads (Raft design 6.3, case 1).
    #[error("{other:?} also leads {term:?}, which this node leads")]
    LeaderHeardAnother { term: Term, other: NodeId },
    /// A node sent as leader of a term that has another leader (Raft design 6.3, case 2).
    #[error("{other:?} sends as leader of {term:?}, whose leader is {leader:?}")]
    TwoLeaders {
        term: Term,
        leader: NodeId,
        other: NodeId,
    },
    /// An entry or a `prev_term` differs from an entry we have committed, at the same
    /// index (Raft design 6.3, case 3).
    #[error(
        "the entry committed at {index:?} has term {expected:?}, but the message says {other:?}"
    )]
    CommittedConflict {
        index: LogIndex,
        expected: Term,
        other: Term,
    },
}

/// Why a call to the core failed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// An input arrived between `ready` and `advance`. Nothing changed.
    #[error("an input arrived between ready and advance")]
    ReadyOutstanding,
    /// The core has stopped for good. Every later call returns the same.
    #[error("the core has stopped: {0}")]
    Stopped(StopReason),
    /// Only the leader takes a command.
    #[error("not the leader")]
    NotLeader { leader: Option<NodeId> },
    #[error("the command is larger than MAX_COMMAND_BYTES")]
    TooLarge,
}

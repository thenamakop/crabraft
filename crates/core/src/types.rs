//! The types of Raft design 4.

use alloc::vec::Vec;

use serde::{Deserialize, Serialize};

/// The largest encoded command. `propose` refuses more.
pub const MAX_COMMAND_BYTES: u64 = 1 << 20;
/// The largest network frame.
pub const MAX_FRAME_BYTES: u64 = 4 << 20;
/// Upper bound for what an entry adds to its payload.
pub const ENTRY_OVERHEAD: u64 = 64;
/// Upper bound for everything in a record or frame that isn't an entry.
pub const ENVELOPE_OVERHEAD: u64 = 1 << 10;
/// The most members of a cluster.
pub const MAX_MEMBERS: usize = 9;

/// Fixed when the node is created.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NodeId(pub u64);

/// 0 before the first election.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Term(pub u64);

/// The first entry is 1. 0 means "before the log".
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LogIndex(pub u64);

impl Term {
    pub(crate) fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

impl LogIndex {
    pub(crate) fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

/// What an entry carries. The core never looks inside a command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Payload {
    Noop,
    Command(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub index: LogIndex,
    pub term: Term,
    pub payload: Payload,
}

impl Entry {
    #[must_use]
    pub fn counted_bytes(&self) -> u64 {
        let payload_len = match &self.payload {
            Payload::Noop => 0,
            Payload::Command(bytes) => bytes.len() as u64,
        };
        payload_len.saturating_add(ENTRY_OVERHEAD)
    }
}

/// What must be on disk besides the log. The commit index is not part of it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HardState {
    pub term: Term,
    pub vote: Option<NodeId>,
}

/// The last entry that the snapshot covers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SnapshotMeta {
    pub index: LogIndex,
    pub term: Term,
}

/// What recovery found. A new node has the default.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Restored {
    pub term: Term,
    pub vote: Option<NodeId>,
    pub snapshot: SnapshotMeta,
    pub entries: Vec<Entry>,
}

/// The snapshot position, followed by entries without gaps.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Log {
    pub(crate) snapshot: SnapshotMeta,
    pub(crate) entries: Vec<Entry>,
}

impl Log {
    #[must_use]
    pub fn snapshot(&self) -> SnapshotMeta {
        self.snapshot
    }

    /// The entries above the snapshot position.
    #[must_use]
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    #[must_use]
    pub fn last_index(&self) -> LogIndex {
        self.entries
            .last()
            .map_or(self.snapshot.index, |entry| entry.index)
    }

    #[must_use]
    pub fn last_term(&self) -> Term {
        self.entries
            .last()
            .map_or(self.snapshot.term, |entry| entry.term)
    }

    /// The first index at which the log has an entry of `term`.
    pub(crate) fn first_of(&self, term: Term) -> LogIndex {
        if self.snapshot.term == term {
            return self.snapshot.index;
        }
        let first = self.entries.iter().find(|entry| entry.term == term);
        first.map_or(self.snapshot.index, |entry| entry.index)
    }

    /// The last index at which the log has an entry of `term`, if any.
    pub(crate) fn last_of(&self, term: Term) -> Option<LogIndex> {
        let entry = self.entries.iter().rev().find(|entry| entry.term == term);
        match entry {
            Some(entry) => Some(entry.index),
            None if self.snapshot.term == term => Some(self.snapshot.index),
            None => None,
        }
    }

    /// The term at `index`, if the log knows it.
    #[must_use]
    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == self.snapshot.index {
            return Some(self.snapshot.term);
        }
        self.after(LogIndex(index.0.checked_sub(1)?))
            .first()
            .filter(|entry| entry.index == index)
            .map(|entry| entry.term)
    }

    /// The entries with a higher index than `index`.
    pub(crate) fn after(&self, index: LogIndex) -> &[Entry] {
        let skip = index.0.saturating_sub(self.snapshot.index.0);
        usize::try_from(skip)
            .ok()
            .and_then(|skip| self.entries.get(skip..))
            .unwrap_or_default()
    }
}

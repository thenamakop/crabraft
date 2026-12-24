//! A log record, and the one function that turns records into a state.

use crabraft_core::{Entry, HardState, Restored, SnapshotMeta};

/// Everything between two syncs (Raft design 13.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub hard_state: HardState,
    pub body: Body,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Body {
    /// New entries, or none if only the term or the vote changed.
    Entries(Vec<Entry>),
    Snapshot {
        meta: SnapshotMeta,
        kind: SnapshotKind,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotKind {
    /// Forget all earlier entries, whatever their index.
    Install,
    /// Forget the entries that the snapshot covers and keep the rest.
    Compact,
}

/// Term, vote, snapshot position and log, as the records leave them.
pub fn replay<'a>(records: impl IntoIterator<Item = &'a Record>) -> Restored {
    let mut state = Restored::default();
    for record in records {
        state.term = record.hard_state.term;
        state.vote = record.hard_state.vote;
        match &record.body {
            Body::Entries(entries) => {
                // An entry at or below the last index replaces everything from there on.
                if let Some(first) = entries.first() {
                    state.entries.retain(|entry| entry.index < first.index);
                }
                state.entries.extend_from_slice(entries);
            }
            Body::Snapshot { meta, kind } => {
                match kind {
                    SnapshotKind::Install => state.entries.clear(),
                    SnapshotKind::Compact => state.entries.retain(|entry| entry.index > meta.index),
                }
                state.snapshot = *meta;
            }
        }
    }
    state
}

#[cfg(test)]
mod tests {
    use crabraft_core::{LogIndex, NodeId, Payload, Term};

    use super::*;

    fn entry(index: u64, term: u64) -> Entry {
        Entry {
            index: LogIndex(index),
            term: Term(term),
            payload: Payload::Noop,
        }
    }

    fn record(term: u64, vote: Option<u64>, body: Body) -> Record {
        let hard_state = HardState {
            term: Term(term),
            vote: vote.map(NodeId),
        };
        Record { hard_state, body }
    }

    fn entries(list: &[(u64, u64)]) -> Body {
        Body::Entries(
            list.iter()
                .map(|&(index, term)| entry(index, term))
                .collect(),
        )
    }

    fn snapshot(index: u64, term: u64, kind: SnapshotKind) -> Body {
        let meta = SnapshotMeta {
            index: LogIndex(index),
            term: Term(term),
        };
        Body::Snapshot { meta, kind }
    }

    #[test]
    fn no_records_are_a_new_node() {
        assert_eq!(replay([]), Restored::default());
    }

    #[test]
    fn term_and_vote_are_those_of_the_last_record() {
        let records = [
            record(1, Some(2), entries(&[(1, 1)])),
            record(3, None, entries(&[])),
        ];
        let state = replay(&records);
        assert_eq!((state.term, state.vote), (Term(3), None));
        assert_eq!(state.entries, [entry(1, 1)]);
    }

    #[test]
    fn a_record_replaces_everything_from_its_first_index() {
        let records = [
            record(2, None, entries(&[(1, 1), (2, 1), (3, 1)])),
            record(3, None, entries(&[(2, 3)])),
        ];
        assert_eq!(replay(&records).entries, [entry(1, 1), entry(2, 3)]);
    }

    #[test]
    fn a_compaction_keeps_what_the_snapshot_does_not_cover() {
        let records = [
            record(1, None, entries(&[(1, 1), (2, 1), (3, 1)])),
            record(1, None, snapshot(2, 1, SnapshotKind::Compact)),
        ];
        let state = replay(&records);
        assert_eq!(
            state.snapshot,
            SnapshotMeta {
                index: LogIndex(2),
                term: Term(1)
            }
        );
        assert_eq!(state.entries, [entry(3, 1)]);
    }

    #[test]
    fn an_installed_snapshot_replaces_the_whole_log() {
        let records = [
            record(1, None, entries(&[(1, 1), (2, 1), (3, 1)])),
            record(2, None, snapshot(2, 2, SnapshotKind::Install)),
        ];
        let state = replay(&records);
        assert_eq!(state.snapshot.index, LogIndex(2));
        assert_eq!(state.entries, []);
    }
}

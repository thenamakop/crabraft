//! A log record, and the one place that turns records into a state.

use crabraft_core::{Entry, HardState, LogIndex, Restored, SnapshotMeta, Term};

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

/// Why a record doesn't follow from the records before it (F10, Raft design 13.6, point 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Rule {
    #[error("an entry leaves a gap after the last index")]
    Gap,
    #[error("an entry's term is below the term of the entry before it")]
    EntryTermDown,
    #[error("an entry's term is above the record's term")]
    EntryTermAbove,
    #[error("the term goes down")]
    TermDown,
    #[error("the vote changes or disappears within one term")]
    Vote,
    #[error("the header disagrees with the records before it")]
    Header,
    #[error("a record of this type doesn't belong here")]
    Place,
    #[error("the link names another segment than the next one")]
    Link,
    #[error("the entries don't have consecutive indexes")]
    Order,
    #[error("an entry has index 0, or an index at or below the snapshot position")]
    BelowSnapshot,
    #[error("a snapshot is above the last index, or below the snapshot position")]
    SnapshotPosition,
    #[error("a compact record gives another term than the log has at its index")]
    CompactTerm,
    #[error(
        "the term of a snapshot is above the term of its record, or below the term of the \
         snapshot before it"
    )]
    SnapshotTerm,
    #[error("the header contradicts itself")]
    HeaderItself,
}

/// What the records read so far have built, one record at a time.
#[derive(Debug, Default)]
pub(crate) struct State {
    pub(crate) restored: Restored,
    /// The index in front of the first entry that is present. It is above the snapshot position
    /// only if segments below the first one that is read were deleted.
    pub(crate) before: LogIndex,
    /// Its term, if it is known.
    pub(crate) before_term: Option<Term>,
}

impl State {
    /// The start of a reading above segment 1: the first header gives the last index and its
    /// term, and the entries up to there are not there.
    pub(crate) fn from_header(
        hard_state: HardState,
        snapshot: SnapshotMeta,
        last_index: LogIndex,
        last_term: Term,
    ) -> Self {
        let restored = Restored {
            term: hard_state.term,
            vote: hard_state.vote,
            snapshot,
            entries: Vec::new(),
        };
        Self {
            restored,
            before: last_index,
            before_term: Some(last_term),
        }
    }

    /// The last index, and its term if it is known.
    pub(crate) fn last(&self) -> (LogIndex, Option<Term>) {
        match self.restored.entries.last() {
            Some(entry) => (entry.index, Some(entry.term)),
            None => (self.before, self.term_at(self.before)),
        }
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == self.restored.snapshot.index {
            return Some(self.restored.snapshot.term);
        }
        // The indexes rise, so a search by halves finds an entry, also in a long log.
        let entries = &self.restored.entries;
        let present = entries.binary_search_by_key(&index, |entry| entry.index);
        match present.ok().and_then(|at| entries.get(at)) {
            Some(entry) => Some(entry.term),
            None if index == self.before => self.before_term,
            None => None,
        }
    }

    /// Whether entries are missing above the snapshot position.
    pub(crate) fn has_hole(&self) -> bool {
        self.before > self.restored.snapshot.index
    }

    /// Whether this record can follow. Nothing changes.
    pub(crate) fn check(&self, hard_state: HardState, body: &Body) -> Result<(), Rule> {
        let old = &self.restored;
        if hard_state.term < old.term {
            return Err(Rule::TermDown);
        }
        if hard_state.term == old.term && old.vote.is_some() && hard_state.vote != old.vote {
            return Err(Rule::Vote);
        }
        match body {
            Body::Entries(entries) => {
                let Some(first) = entries.first() else {
                    return Ok(());
                };
                let out_of_order = entries.windows(2).any(
                    |pair| matches!(pair, [a, b] if a.index.0.checked_add(1) != Some(b.index.0)),
                );
                if out_of_order {
                    return Err(Rule::Order);
                }
                // The snapshot position is at least 0, so this also refuses index 0.
                if first.index <= old.snapshot.index {
                    return Err(Rule::BelowSnapshot);
                }
                let previous = LogIndex(first.index.0.saturating_sub(1));
                if previous > self.last().0 {
                    return Err(Rule::Gap);
                }
                let mut before = self.term_at(previous);
                for entry in entries {
                    if before.is_some_and(|term| entry.term < term) {
                        return Err(Rule::EntryTermDown);
                    }
                    if entry.term > hard_state.term {
                        return Err(Rule::EntryTermAbove);
                    }
                    before = Some(entry.term);
                }
            }
            Body::Snapshot { meta, kind } => {
                let above = *kind == SnapshotKind::Compact && meta.index > self.last().0;
                if above || meta.index < old.snapshot.index {
                    return Err(Rule::SnapshotPosition);
                }
                if meta.term > hard_state.term || meta.term < old.snapshot.term {
                    return Err(Rule::SnapshotTerm);
                }
                // In a hole the term at the index isn't known, and nothing is compared.
                let known = self.term_at(meta.index);
                if *kind == SnapshotKind::Compact && known.is_some_and(|term| term != meta.term) {
                    return Err(Rule::CompactTerm);
                }
            }
        }
        Ok(())
    }

    /// Takes a record over.
    pub(crate) fn apply(&mut self, hard_state: HardState, body: &Body) {
        let state = &mut self.restored;
        state.term = hard_state.term;
        state.vote = hard_state.vote;
        match body {
            Body::Entries(entries) => {
                // An entry at or below the last index replaces everything from there on.
                if let Some(first) = entries.first() {
                    if first.index <= self.before {
                        self.before = LogIndex(first.index.0.saturating_sub(1));
                        self.before_term = None;
                    }
                    let kept = state.entries.partition_point(|e| e.index < first.index);
                    state.entries.truncate(kept);
                }
                state.entries.extend_from_slice(entries);
            }
            Body::Snapshot { meta, kind } => {
                match kind {
                    SnapshotKind::Install => state.entries.clear(),
                    SnapshotKind::Compact => state.entries.retain(|entry| entry.index > meta.index),
                }
                // The snapshot covers the missing entries up to its index, an installed one all.
                if *kind == SnapshotKind::Install || self.before <= meta.index {
                    self.before = meta.index;
                    self.before_term = Some(meta.term);
                }
                state.snapshot = *meta;
            }
        }
    }
}

/// Term, vote, snapshot position and log, as the records leave them.
pub fn replay<'a>(records: impl IntoIterator<Item = &'a Record>) -> Restored {
    let mut state = State::default();
    for record in records {
        state.apply(record.hard_state, &record.body);
    }
    state.restored
}

#[cfg(test)]
mod tests {
    use crabraft_core::{NodeId, Payload};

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

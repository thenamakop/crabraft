//! The checks of each step, on views only (Sim 9.2, Raft 15.2).

use std::collections::{BTreeMap, BTreeSet};

use crabraft_core::{
    AppendOutcome, Body, Entry, LogIndex, Message, NodeId, Restored, Role, SnapshotMeta, Term,
};
use crabraft_storage::{Body as RecordBody, Record as Written};

use crate::counts::Counts;
use crate::record::{Committed, Origin, Record, Stored};
use crate::view::{Shared, View};
use crate::watched::Durable;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Property {
    #[error("Election Safety")]
    ElectionSafety,
    #[error("One vote per term")]
    OneVotePerTerm,
    #[error("Elected by a majority")]
    ElectedByAMajority,
    #[error("Log Matching")]
    LogMatching,
    #[error("Stored state")]
    StoredState,
    #[error("C1")]
    C1,
    #[error("C2")]
    C2,
    #[error("C4")]
    C4,
    #[error("Leader Append-Only")]
    LeaderAppendOnly,
    #[error("Leader Completeness")]
    LeaderCompleteness,
    #[error("Commit order")]
    CommitOrder,
    #[error("Order of indexes")]
    OrderOfIndexes,
    #[error("Apply order")]
    ApplyOrder,
    #[error("State Machine Safety")]
    StateMachineSafety,
    #[error("Restart")]
    Restart,
    #[error("Recoverable")]
    Recoverable,
}

/// The row of the table of Sim 9.2, or the end of the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Row {
    Feed,
    Store,
    Send,
    Advance,
    Apply,
    Start,
    End,
}

/// A broken property.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{property} is broken at node {}: expected {expected}, found {found}", node.0)]
pub struct Violation {
    pub property: Property,
    pub row: Row,
    pub node: NodeId,
    /// The event in the trace.
    pub event: u64,
    /// With index and term.
    pub expected: String,
    pub found: String,
    /// Who put the expected part into the record.
    pub recorded: Option<Origin>,
}

/// The checks that ran, or the first property that is broken.
pub type Checked = Result<Vec<Property>, Box<Violation>>;

/// The record, and the last view of each node.
#[derive(Debug)]
pub struct Checker {
    members: Vec<NodeId>,
    record: Record,
    views: BTreeMap<NodeId, View>,
    /// For each node that has ended and not started since: what was durable, and that with
    /// the record that was being written. It may come up with either of the two.
    ended: BTreeMap<NodeId, (Shared<Restored>, Option<Restored>)>,
    /// Entries that a log has lost to other content, and how many of them were synced.
    replaced: u64,
    replaced_synced: u64,
    /// Entries of an older term that a leader knew to be on a majority before they were
    /// committed.
    waiting: BTreeSet<(LogIndex, Term)>,
}

impl Checker {
    #[must_use]
    pub fn new(members: Vec<NodeId>) -> Self {
        Self {
            members,
            record: Record::default(),
            views: BTreeMap::new(),
            ended: BTreeMap::new(),
            replaced: 0,
            replaced_synced: 0,
            waiting: BTreeSet::new(),
        }
    }

    #[must_use]
    pub fn record(&self) -> &Record {
        &self.record
    }

    /// For a test that needs a record that no run has made.
    #[cfg(test)]
    pub(crate) fn record_mut(&mut self) -> &mut Record {
        &mut self.record
    }

    /// The counts that only the views and the record can give (Sim 8.4).
    #[must_use]
    pub fn counts(&self) -> Counts {
        Counts::from([
            ("replaced entries", self.replaced),
            ("replaced entries that were synced", self.replaced_synced),
            (
                "entries of an older term on a majority",
                self.waiting.len() as u64,
            ),
        ])
    }

    #[must_use]
    pub fn view(&self, node: NodeId) -> Option<&View> {
        self.views.get(&node)
    }

    /// A step that no row of the table names: the view is only kept.
    pub fn observed(&mut self, view: View) {
        self.views.insert(view.status.id, view);
    }

    /// What is durable of a node, calculated again from its disk at the end of a run.
    pub fn recalculated(&mut self, node: NodeId, durable: Shared<Restored>) {
        if let Some(view) = self.views.get_mut(&node) {
            view.durable = durable;
        }
    }

    /// The row *Feed*.
    ///
    /// # Errors
    /// The first broken property.
    pub fn fed(&mut self, view: View, event: u64) -> Checked {
        self.after_input(view, Row::Feed, event, Vec::new())
    }

    /// The row *Store*, after the sync.
    ///
    /// # Errors
    /// The first broken property.
    pub fn stored(&mut self, view: View, event: u64) -> Checked {
        let at = At::new(Row::Store, view.status.id, event);
        if let Some(candidate) = view.durable.vote {
            self.one_vote(&at, view.durable.term, candidate)?;
            self.record_own_vote(&view, event);
        }
        counted_only_synced(&at, &view)?;
        self.observed(view);
        Ok(vec![Property::OneVotePerTerm, Property::C4])
    }

    /// The row *Send*, for one message, before it leaves.
    ///
    /// # Errors
    /// The first broken property.
    pub fn before_send(&mut self, message: &Message, event: u64) -> Checked {
        let at = At::new(Row::Send, message.from, event);
        let Some(view) = self.views.get(&message.from) else {
            let expected = "a view of the sender".to_owned();
            return Err(at.broken(Property::C1, expected, "none".to_owned()).into());
        };
        claims_only_synced(&at, view, message)?;
        let mut ran = vec![Property::C1];
        if message.body == (Body::VoteReply { granted: true }) {
            ran.push(Property::OneVotePerTerm);
            self.one_vote(&at, message.term, message.to)?;
            let origin = at.origin();
            self.record
                .votes
                .entry((message.from, message.term))
                .or_insert((message.to, origin));
        }
        Ok(ran)
    }

    /// The row *Advance*. The view that was kept is the one from before it.
    ///
    /// # Errors
    /// The first broken property.
    pub fn advanced(&mut self, view: View, event: u64) -> Checked {
        let id = view.status.id;
        let mut ran = Vec::new();
        if let Some(before) = self.views.get(&id) {
            ran.push(Property::StoredState);
            stored_state(&At::new(Row::Advance, id, event), before)?;
        }
        let mut ran = self.after_input(view, Row::Advance, event, ran)?;
        if let Some(view) = self.views.get(&id) {
            let at = At::new(Row::Advance, id, event);
            ran.push(Property::OrderOfIndexes);
            order_of_indexes(&at, view)?;
        }
        Ok(ran)
    }

    /// Helper to get the end of the durable log.
    fn end_of_durable(view: &View) -> String {
        let durable = &view.durable;
        let end = durable
            .entries
            .last()
            .map_or((durable.snapshot.index.0, durable.snapshot.term.0), |e| {
                (e.index.0, e.term.0)
            });
        format!("index {} term {}", end.0, end.1)
    }

    /// The row *Apply*. The view that was kept is the one from before it.
    ///
    /// # Errors
    /// The first broken property.
    pub fn apply(&mut self, view: View, event: u64) -> Checked {
        let id = view.status.id;
        let at = At::new(Row::Apply, id, event);
        let applied = view.sm_applied;
        // C2, before the step: the applied entry is synced; an index inside the
        // snapshot on disk counts as stored (Raft 15.3).
        let own = entry_at(view.snapshot, &view.entries, applied);
        let synced = applied <= view.durable.snapshot.index
            || entry_at(view.durable.snapshot, &view.durable.entries, applied) == own;
        if !synced {
            let expected = format!("entry {} on disk", applied.0);
            let found = format!("end of durable log at {}", Self::end_of_durable(&view));
            return Err(at.broken(Property::C2, expected, found).into());
        }
        // Apply order, before the step: with a before view, applied == before.sm_applied + 1;
        // without one, first applied == view.snapshot.index + 1 (Raft 15.3).
        let next = self
            .views
            .get(&id)
            .map_or(view.snapshot.index.0 + 1, |before| before.sm_applied.0 + 1);
        if applied.0 != next {
            let expected = format!(
                "applied index {} == before.sm_applied {} + 1",
                applied.0,
                next - 1
            );
            let found = format!(
                "applied index {} != before.sm_applied {} + 1 = {}",
                applied.0,
                next - 1,
                next
            );
            return Err(at.broken(Property::ApplyOrder, expected, found).into());
        }
        // State Machine Safety, after the step: the entry first (only when the index is
        // above the memory snapshot — inside it, the checksum covers it, 15.3), then the checksum.
        if applied.0 > view.snapshot.index.0
            && let Some(committed) = self.record.committed.get(&applied)
            && own != Some(&committed.entry)
        {
            let expected = format!(
                "state entry at index {} = committed entry {:?}",
                applied.0, committed.entry
            );
            let found = format!("state entry at index {} = {:?}", applied.0, own);
            let mut violation = at.broken(Property::StateMachineSafety, expected, found);
            violation.recorded = Some(committed.origin);
            return Err(violation.into());
        }
        // Record state machine state: insert or verify checksum matches. A checksum that
        // differs from the recorded one breaks State Machine Safety, with the origin of
        // whoever recorded it (Raft 15.2).
        match self.record.state.get(&applied) {
            Some(&(checksum, origin)) if checksum != view.checksum => {
                let expected = format!(
                    "state checksum at index {} = recorded {}",
                    applied.0, checksum
                );
                let found = format!("state checksum at index {} = {}", applied.0, view.checksum);
                let mut violation = at.broken(Property::StateMachineSafety, expected, found);
                violation.recorded = Some(origin);
                return Err(violation.into());
            }
            Some(_) => {}
            None => {
                self.record
                    .state
                    .insert(applied, (view.checksum, at.origin()));
            }
        }
        self.observed(view);
        Ok(vec![
            Property::C2,
            Property::ApplyOrder,
            Property::StateMachineSafety,
        ])
    }

    /// A node has ended. `writing` is the record it gave to the disk and didn't see synced.
    /// A node that ends again before a start has succeeded keeps the two states it had.
    pub fn ended(&mut self, node: NodeId, writing: Option<&Written>) {
        if let Some(view) = self.views.get(&node) {
            self.ended.entry(node).or_insert_with(|| {
                let with = writing.map(|record| with_record(&view.durable, record));
                (view.durable.clone(), with)
            });
        }
    }

    /// What was durable after each sync of one step, in order: *Recoverable*, and *One vote
    /// per term* for each vote on disk.
    ///
    /// # Errors
    /// The first broken property.
    pub fn synced(&mut self, node: NodeId, synced: &[Durable], row: Row, event: u64) -> Checked {
        let at = At::new(row, node, event);
        for durable in synced {
            match durable {
                Err(refusal) => {
                    let expected = "a disk that recovery can read".to_owned();
                    let found = format!("{refusal:?}");
                    return Err(at.broken(Property::Recoverable, expected, found).into());
                }
                Ok(durable) => {
                    if let Some(candidate) = durable.vote {
                        self.one_vote(&at, durable.term, candidate)?;
                    }
                }
            }
        }
        Ok(vec![Property::Recoverable, Property::OneVotePerTerm])
    }

    /// The row *Start*.
    ///
    /// # Errors
    /// The first broken property.
    pub fn started(&mut self, view: View, event: u64) -> Checked {
        let id = view.status.id;
        // Nothing of the earlier start is left to compare with.
        self.views.remove(&id);
        // The start has synced the log, so the vote that recovery found is a stored one.
        if let Some(candidate) = view.durable.vote {
            let at = At::new(Row::Start, id, event);
            self.one_vote(&at, view.durable.term, candidate)?;
        }
        self.record_own_vote(&view, event);
        let mut ran = vec![Property::OneVotePerTerm];
        if let Some((durable, with)) = self.ended.remove(&id) {
            ran.push(Property::Restart);
            let at = At::new(Row::Start, id, event);
            restarted(&at, &view, &durable, with.as_ref())?;
        }
        let mut ran = self.after_input(view, Row::Start, event, ran)?;
        if let Some(view) = self.views.get(&id) {
            let at = At::new(Row::Start, id, event);
            ran.push(Property::OrderOfIndexes);
            order_of_indexes(&at, view)?;
            ran.push(Property::StoredState);
            stored_state(&at, view)?;
        }
        Ok(ran)
    }

    /// The end of a run: everything once more, against the record.
    ///
    /// # Errors
    /// The first broken property.
    pub fn at_end(&self, event: u64) -> Checked {
        for (&id, view) in &self.views {
            let at = At::new(Row::End, id, event);
            self.election_safety(&at, view)?;
            if let Some(candidate) = view.durable.vote {
                self.one_vote(&at, view.durable.term, candidate)?;
            }
            self.logs_match(&at, view)?;
            Self::leader_append_only(&at, None, view)?;
            self.leader_completeness(&at, view)?;
            order_of_indexes(&at, view)?;
            self.commit_order(&at, None, view)?;
            // All checksums from the whole content: the state at the view's applied index,
            // recorded by the first node that applied it (Raft 15.2).
            if let Some(&(checksum, origin)) = self.record.state.get(&view.sm_applied)
                && checksum != view.checksum
            {
                let expected = format!(
                    "state checksum at index {} = recorded {}",
                    view.sm_applied.0, checksum
                );
                let found = format!(
                    "state checksum at index {} = {}",
                    view.sm_applied.0, view.checksum
                );
                let mut violation = at.broken(Property::StateMachineSafety, expected, found);
                violation.recorded = Some(origin);
                return Err(violation.into());
            }
        }
        Ok(vec![
            Property::ElectionSafety,
            Property::OneVotePerTerm,
            Property::LogMatching,
            Property::LeaderAppendOnly,
            Property::LeaderCompleteness,
            Property::OrderOfIndexes,
            Property::CommitOrder,
            Property::StateMachineSafety,
        ])
    }

    /// The points that the rows *Feed*, *Advance* and *Start* share (Sim 9.2).
    fn after_input(&mut self, view: View, row: Row, event: u64, ran: Vec<Property>) -> Checked {
        let before = self.views.remove(&view.status.id);
        let checked = self.compared(before.as_ref(), &view, row, event, ran);
        match (&checked, before) {
            (Ok(_), _) => self.observed(view),
            // A report shows the node as it was before the step that broke something.
            (Err(_), Some(before)) => self.observed(before),
            (Err(_), None) => {}
        }
        checked
    }

    fn compared(
        &mut self,
        before: Option<&View>,
        view: &View,
        row: Row,
        event: u64,
        mut ran: Vec<Property>,
    ) -> Checked {
        let at = At::new(row, view.status.id, event);
        let new_leader = view.status.role == Role::Leader
            && before.is_none_or(|old| {
                old.status.role != Role::Leader || old.status.term != view.status.term
            });
        self.note(before, view, event);
        // After `note`: what this step commits was never waiting.
        self.count_waiting(view);
        if let Some(before) = before {
            self.count_replaced(before, view);
        }
        ran.push(Property::ElectionSafety);
        self.election_safety(&at, view)?;
        if new_leader {
            ran.push(Property::ElectedByAMajority);
            self.elected(&at, view.status.term)?;
        }
        ran.push(Property::LeaderAppendOnly);
        Self::leader_append_only(&at, before, view)?;
        ran.push(Property::LogMatching);
        self.logs_match(&at, view)?;
        ran.push(Property::LeaderCompleteness);
        self.leader_completeness(&at, view)?;
        ran.push(Property::CommitOrder);
        self.commit_order(&at, before, view)?;
        ran.push(Property::C4);
        counted_only_synced(&at, view)?;
        Ok(ran)
    }

    /// A candidate's vote for itself counts as soon as it is durable: a cluster of one node
    /// sends no message.
    fn record_own_vote(&mut self, view: &View, event: u64) {
        let id = view.status.id;
        if view.durable.vote == Some(id) {
            let origin = Origin { node: id, event };
            self.record
                .votes
                .entry((id, view.durable.term))
                .or_insert((id, origin));
        }
    }

    /// Puts a leader and the entries that are new in this log into the record. It compares
    /// with the view before, and never asks the core what changed.
    fn note(&mut self, before: Option<&View>, view: &View, event: u64) {
        let origin = Origin {
            node: view.status.id,
            event,
        };
        if view.status.role == Role::Leader {
            // Record the leader's origin.
            self.record
                .leaders
                .entry(view.status.term)
                .or_insert(origin);
            // Record newly committed entries: compare the new view's commit with the previous view's commit.
            if let Some(before) = before {
                // The new view may have a higher commit index.
                if view.status.commit > before.status.commit {
                    // For each index in the log that is now committed but was not before,
                    // record the committed entry with the leader's term and origin.
                    for entry in view.entries.iter() {
                        let idx = LogIndex(entry.index.0);
                        // Only record an index that was not committed before and is committed now.
                        if before.status.commit < idx && idx <= view.status.commit {
                            // Record the committed entry with the leader's term and origin.
                            self.record
                                .committed
                                .entry(idx)
                                .or_insert_with(|| Committed {
                                    entry: entry.clone(),
                                    by_term: view.status.term,
                                    origin,
                                });
                        }
                    }
                }
            }
        }
        let mut previous_term = view.snapshot.term;
        for entry in view.entries.iter() {
            let seen = before.is_some_and(|old| {
                entry_at(old.snapshot, &old.entries, entry.index) == Some(entry)
            });
            if !seen {
                self.record
                    .entries
                    .entry((entry.index, entry.term))
                    .or_insert_with(|| Stored {
                        payload: entry.payload.clone(),
                        previous_term,
                        origin,
                    });
            }
            previous_term = entry.term;
        }
    }

    /// An entry that the log had before and now has other content at its index, or none. What
    /// a snapshot covers is not replaced, and what a crash loses has no view before.
    fn count_replaced(&mut self, before: &View, view: &View) {
        let durable = &before.durable;
        let above = |entry: &&Entry| entry.index > view.snapshot.index;
        for old in before.entries.iter().filter(above) {
            if entry_at(view.snapshot, &view.entries, old.index) != Some(old) {
                self.replaced += 1;
                let synced = entry_at(durable.snapshot, &durable.entries, old.index);
                self.replaced_synced += u64::from(synced == Some(old));
            }
        }
    }

    /// The entries that R4 holds back: of an older term than the leader's, known to it to be
    /// on a majority, and not committed.
    fn count_waiting(&mut self, view: &View) {
        let status = &view.status;
        if status.role != Role::Leader {
            return;
        }
        // The record holds every index up to its highest one, so the search from the end
        // stops at the first that it has.
        let committed = &self.record.committed;
        let newer = view.entries.iter().rev();
        for entry in newer.take_while(|entry| !committed.contains_key(&entry.index)) {
            if entry.term >= status.term {
                continue;
            }
            let own = usize::from(status.persisted >= entry.index);
            let peers = status.peers.iter();
            let peers = peers.filter(|(_, peer)| peer.matched >= entry.index);
            if (own + peers.count()) * 2 > self.members.len() {
                self.waiting.insert((entry.index, entry.term));
            }
        }
    }

    fn election_safety(&self, at: &At, view: &View) -> Result<(), Box<Violation>> {
        if view.status.role != Role::Leader {
            return Ok(());
        }
        let term = view.status.term;
        match self.record.leaders.get(&term) {
            Some(first) if first.node != at.node => {
                let expected = format!(
                    "node {} as the leader of term {}, in the record since event {}",
                    first.node.0, term.0, first.event
                );
                let found = format!(
                    "node {} leads term {} with its log at {}",
                    at.node.0,
                    term.0,
                    end_of(view)
                );
                let mut broken = at.broken(Property::ElectionSafety, expected, found);
                broken.recorded = Some(*first);
                Err(broken.into())
            }
            _ => Ok(()),
        }
    }

    fn one_vote(&self, at: &At, term: Term, candidate: NodeId) -> Result<(), Box<Violation>> {
        match self.record.votes.get(&(at.node, term)) {
            Some(&(first, origin)) if first != candidate => {
                let expected = format!(
                    "the vote of node {} in term {} for node {}, in the record since event {}",
                    at.node.0, term.0, first.0, origin.event
                );
                let found = format!("a vote for node {} in term {}", candidate.0, term.0);
                let mut broken = at.broken(Property::OneVotePerTerm, expected, found);
                broken.recorded = Some(origin);
                Err(broken.into())
            }
            _ => Ok(()),
        }
    }

    fn elected(&self, at: &At, term: Term) -> Result<(), Box<Violation>> {
        let voters: Vec<(u64, u64)> = self
            .members
            .iter()
            .filter_map(|&voter| {
                let &(candidate, origin) = self.record.votes.get(&(voter, term))?;
                (candidate == at.node).then_some((voter.0, origin.event))
            })
            .collect();
        if voters.len() * 2 > self.members.len() {
            return Ok(());
        }
        let expected = format!(
            "votes of more than half of {} nodes for node {} in term {}",
            self.members.len(),
            at.node.0,
            term.0
        );
        let found = format!("(voter, event) in the record: {voters:?}");
        Err(at
            .broken(Property::ElectedByAMajority, expected, found)
            .into())
    }

    fn logs_match(&self, at: &At, view: &View) -> Result<(), Box<Violation>> {
        let mut previous_term = view.snapshot.term;
        for entry in view.entries.iter() {
            // Only for a report: this loop runs over the whole log after every input.
            let found = || {
                format!(
                    "index {} term {} after term {}: {:?}",
                    entry.index.0, entry.term.0, previous_term.0, entry.payload
                )
            };
            match self.record.entry(entry.index, entry.term) {
                Some(stored)
                    if stored.payload == entry.payload && stored.previous_term == previous_term => {
                }
                Some(stored) => {
                    let expected = format!(
                        "index {} term {} after term {}: {:?}, as node {} showed at event {}",
                        entry.index.0,
                        entry.term.0,
                        stored.previous_term.0,
                        stored.payload,
                        stored.origin.node.0,
                        stored.origin.event
                    );
                    let mut broken = at.broken(Property::LogMatching, expected, found());
                    broken.recorded = Some(stored.origin);
                    return Err(broken.into());
                }
                None => {
                    let expected = "an entry that some step has shown".to_owned();
                    return Err(at.broken(Property::LogMatching, expected, found()).into());
                }
            }
            previous_term = entry.term;
        }
        Ok(())
    }

    fn leader_append_only(
        at: &At,
        before: Option<&View>,
        view: &View,
    ) -> Result<(), Box<Violation>> {
        let Some(old) = before else {
            return Ok(());
        };
        if old.status.role != Role::Leader
            || view.status.role != Role::Leader
            || old.status.term != view.status.term
        {
            return Ok(());
        }

        let old_last = old.entries.last().map_or(old.snapshot.index, |e| e.index);
        let new_last = view.entries.last().map_or(view.snapshot.index, |e| e.index);

        if new_last < old_last {
            let expected = format!("last index ≥ {}", old_last.0);
            let found = format!("last index {}", new_last.0);
            return Err(at
                .broken(Property::LeaderAppendOnly, expected, found)
                .into());
        }

        let start = old.snapshot.index.0 + 1;
        let end = old_last.0;
        for i in start..=end {
            let idx = LogIndex(i);
            if idx > view.snapshot.index && idx <= new_last {
                let old_entry = entry_at(old.snapshot, &old.entries, idx);
                let new_entry = entry_at(view.snapshot, &view.entries, idx);
                if old_entry != new_entry {
                    let expected = format!("entry at index {} unchanged", idx.0);
                    let found = format!("entry at index {} changed", idx.0);
                    return Err(at
                        .broken(Property::LeaderAppendOnly, expected, found)
                        .into());
                }
            }
        }

        Ok(())
    }

    fn leader_completeness(&self, at: &At, view: &View) -> Result<(), Box<Violation>> {
        if view.status.role != Role::Leader {
            return Ok(());
        }
        let term = view.status.term;
        for (&index, committed) in &self.record.committed {
            if committed.by_term < term {
                if index <= view.snapshot.index {
                    continue;
                }
                let current_entry = entry_at(view.snapshot, &view.entries, index);
                if current_entry != Some(&committed.entry) {
                    let expected = format!(
                        "entry at index {} term {} committed by term {}, as leader {} showed at event {}",
                        index.0,
                        committed.entry.term.0,
                        committed.by_term.0,
                        committed.origin.node.0,
                        committed.origin.event
                    );
                    let found = match current_entry {
                        Some(e) => format!("index {} term {}", e.index.0, e.term.0),
                        None => format!("no entry at index {}", index.0),
                    };
                    let mut broken = at.broken(Property::LeaderCompleteness, expected, found);
                    broken.recorded = Some(committed.origin);
                    return Err(broken.into());
                }
            }
        }
        Ok(())
    }

    fn commit_order(
        &self,
        at: &At,
        before: Option<&View>,
        view: &View,
    ) -> Result<(), Box<Violation>> {
        if let Some(old) = before {
            if view.status.term < old.status.term {
                let expected = format!("term ≥ {}", old.status.term.0);
                let found = format!("term {}", view.status.term.0);
                return Err(at.broken(Property::CommitOrder, expected, found).into());
            }
            if view.snapshot.index < old.snapshot.index {
                let expected = format!("snap.index ≥ {}", old.snapshot.index.0);
                let found = format!("snap.index {}", view.snapshot.index.0);
                return Err(at.broken(Property::CommitOrder, expected, found).into());
            }
            if view.status.applied < old.status.applied {
                let expected = format!("applied ≥ {}", old.status.applied.0);
                let found = format!("applied {}", view.status.applied.0);
                return Err(at.broken(Property::CommitOrder, expected, found).into());
            }
            if view.status.commit < old.status.commit {
                let expected = format!("commit ≥ {}", old.status.commit.0);
                let found = format!("commit {}", view.status.commit.0);
                return Err(at.broken(Property::CommitOrder, expected, found).into());
            }
        }

        let view_last = view.entries.last().map_or(view.snapshot.index, |e| e.index);

        for index in 1..=view.status.commit.0 {
            let idx = LogIndex(index);
            if idx > view.snapshot.index && idx <= view_last {
                // A leader commits first, so a commit that the record doesn't know is wrong.
                let Some(committed) = self.record.committed.get(&idx) else {
                    let expected = format!("index {} committed by a leader", idx.0);
                    let found = format!("commit {} and no leader did", view.status.commit.0);
                    return Err(at.broken(Property::CommitOrder, expected, found).into());
                };
                let current_entry = entry_at(view.snapshot, &view.entries, idx);
                if current_entry != Some(&committed.entry) {
                    let expected = format!(
                        "committed entry {:?} at index {}, as leader {} showed at event {}",
                        committed.entry, idx.0, committed.origin.node.0, committed.origin.event
                    );
                    let found = match current_entry {
                        Some(e) => format!("entry {e:?}"),
                        None => format!("no entry at index {}", idx.0),
                    };
                    let mut broken = at.broken(Property::CommitOrder, expected, found);
                    broken.recorded = Some(committed.origin);
                    return Err(broken.into());
                }
            }
        }

        Ok(())
    }
}

/// Where a check runs.
struct At {
    row: Row,
    node: NodeId,
    event: u64,
}

impl At {
    fn new(row: Row, node: NodeId, event: u64) -> Self {
        Self { row, node, event }
    }

    fn origin(&self) -> Origin {
        Origin {
            node: self.node,
            event: self.event,
        }
    }

    fn broken(&self, property: Property, expected: String, found: String) -> Violation {
        Violation {
            property,
            row: self.row,
            node: self.node,
            event: self.event,
            expected,
            found,
            recorded: None,
        }
    }
}

/// The last index of the log and its term, in words.
fn end_of(view: &View) -> String {
    let (index, term) = view
        .entries
        .last()
        .map_or((view.snapshot.index, view.snapshot.term), |entry| {
            (entry.index, entry.term)
        });
    format!("index {} term {}", index.0, term.0)
}

/// *Restart*: the state of the new core is one of the two of the node that ended.
fn restarted(
    at: &At,
    view: &View,
    durable: &Restored,
    with: Option<&Restored>,
) -> Result<(), Box<Violation>> {
    let core = Restored {
        term: view.status.term,
        vote: view.status.vote,
        snapshot: view.snapshot,
        entries: view.entries.to_vec(),
    };
    if core == *durable || Some(&core) == with {
        return Ok(());
    }
    let mut expected = format!("what was durable, {}", told(durable));
    if let Some(with) = with {
        expected = format!(
            "{expected}, or with the record being written, {}",
            told(with)
        );
    }
    Err(at.broken(Property::Restart, expected, told(&core)).into())
}

/// `durable` with `record` behind it (Raft 13.4). Written here a second time, so that
/// *Restart* doesn't compare a recovery with itself.
fn with_record(durable: &Restored, record: &Written) -> Restored {
    let mut state = durable.clone();
    state.term = record.hard_state.term;
    state.vote = record.hard_state.vote;
    // shortcut: a running node writes no snapshot record before Phase 8, which adds it here.
    if let RecordBody::Entries(entries) = &record.body
        && let Some(first) = entries.first()
    {
        state.entries.retain(|entry| entry.index < first.index);
        state.entries.extend_from_slice(entries);
    }
    state
}

/// A state in a report: the entries by index and term.
fn told(state: &Restored) -> String {
    let entries: Vec<(u64, u64)> = state
        .entries
        .iter()
        .map(|entry| (entry.index.0, entry.term.0))
        .collect();
    format!(
        "term {}, vote {:?}, snapshot {}, entries {entries:?}",
        state.term.0,
        state.vote.map(|node| node.0),
        state.snapshot.index.0
    )
}

/// The entry at `index`, if it is above the snapshot position and in the log.
fn entry_at(snapshot: SnapshotMeta, entries: &[Entry], index: LogIndex) -> Option<&Entry> {
    let position = index.0.checked_sub(snapshot.index.0 + 1)?;
    entries
        .get(usize::try_from(position).ok()?)
        .filter(|entry| entry.index == index)
}

fn term_at(snapshot: SnapshotMeta, entries: &[Entry], index: LogIndex) -> Option<Term> {
    if index == snapshot.index {
        return Some(snapshot.term);
    }
    entry_at(snapshot, entries, index).map(|entry| entry.term)
}

/// Whether the disk has the term that the log has at every index up to `last`. An index
/// inside the snapshot on disk counts as stored.
fn synced_to(view: &View, last: LogIndex) -> bool {
    let durable = &view.durable;
    (durable.snapshot.index.0 + 1..=last.0)
        .map(LogIndex)
        .all(|index| {
            let here = term_at(view.snapshot, &view.entries, index);
            here.is_some() && here == term_at(durable.snapshot, &durable.entries, index)
        })
}

/// Order of indexes: `snap.index ≤ applied ≤ commit ≤ last` and `persisted ≤ last`.
/// Evaluated after every `advance`.
fn order_of_indexes(at: &At, view: &View) -> Result<(), Box<Violation>> {
    let status = &view.status;
    let snap_index = view.snapshot.index.0;
    let last_idx = view
        .entries
        .last()
        .map_or(view.snapshot.index.0, |e| e.index.0);
    let applied = status.applied.0;
    let commit = status.commit.0;
    let persisted = status.persisted.0;

    // snap.index ≤ applied ≤ commit ≤ last
    if snap_index > applied {
        let expected = format!("snap.index {snap_index} ≤ applied {applied}");
        let found = format!("applied {applied} < snap.index {snap_index}");
        return Err(at.broken(Property::OrderOfIndexes, expected, found).into());
    }
    if applied > commit {
        let expected = format!("applied {applied} ≤ commit {commit}");
        let found = format!("commit {commit} < applied {applied}");
        return Err(at.broken(Property::OrderOfIndexes, expected, found).into());
    }
    if commit > last_idx {
        let expected = format!("commit {commit} ≤ last {last_idx}");
        let found = format!("last {last_idx} < commit {commit}");
        return Err(at.broken(Property::OrderOfIndexes, expected, found).into());
    }

    // persisted ≤ last
    if persisted > last_idx {
        let expected = format!("persisted {persisted} ≤ last {last_idx}");
        let found = format!("last {last_idx} < persisted {persisted}");
        return Err(at.broken(Property::OrderOfIndexes, expected, found).into());
    }

    Ok(())
}

/// C4: a node counts its own vote and its own entries only after the sync.
fn counted_only_synced(at: &At, view: &View) -> Result<(), Box<Violation>> {
    let status = &view.status;
    let durable = &view.durable;
    match status.role {
        Role::Candidate if status.votes.contains(&status.id) => {
            if durable.term != status.term || durable.vote != Some(status.id) {
                let expected = format!("a synced vote for itself in term {}", status.term.0);
                let found = format!(
                    "term {} and vote {:?} on disk",
                    durable.term.0, durable.vote
                );
                return Err(at.broken(Property::C4, expected, found).into());
            }
        }
        Role::Leader => {
            let counted = |entries: &[Entry]| -> Vec<Entry> {
                let up_to = entries.iter().filter(|e| e.index <= status.persisted);
                up_to.cloned().collect()
            };
            if counted(&view.entries) != counted(&durable.entries) {
                let expected = format!("its log on disk up to index {}", status.persisted.0);
                let found = format!(
                    "{} entries on disk, {} counted",
                    counted(&durable.entries).len(),
                    counted(&view.entries).len()
                );
                return Err(at.broken(Property::C4, expected, found).into());
            }
        }
        _ => {}
    }
    Ok(())
}

/// Term, vote, snapshot position and log are those that recovery would find.
fn stored_state(at: &At, view: &View) -> Result<(), Box<Violation>> {
    let (status, durable) = (&view.status, &view.durable);
    if status.term == durable.term
        && status.vote == durable.vote
        && view.snapshot == durable.snapshot
        && *view.entries == durable.entries
    {
        return Ok(());
    }
    let disk_end = durable
        .entries
        .last()
        .map_or((durable.snapshot.index.0, durable.snapshot.term.0), |e| {
            (e.index.0, e.term.0)
        });
    let expected = format!(
        "term {}, vote {:?}, log at {} on disk",
        status.term.0,
        status.vote,
        end_of(view)
    );
    let found = format!(
        "term {}, vote {:?}, log at index {} term {}",
        durable.term.0, durable.vote, disk_end.0, disk_end.1
    );
    Err(at.broken(Property::StoredState, expected, found).into())
}

/// C1: what a message claims is synced on its sender (Raft 7.3).
fn claims_only_synced(at: &At, view: &View, message: &Message) -> Result<(), Box<Violation>> {
    let durable = &view.durable;
    let broken = |expected: String| {
        let found = format!(
            "term {}, vote {:?}, {} entries on disk when {:?} leaves",
            durable.term.0,
            durable.vote,
            durable.entries.len(),
            message.body
        );
        Err(at.broken(Property::C1, expected, found).into())
    };
    if durable.term != message.term {
        return broken(format!("term {} on disk", message.term.0));
    }
    let on_disk = |index| term_at(durable.snapshot, &durable.entries, index);
    match &message.body {
        Body::RequestVote { .. } if durable.vote != Some(message.from) => {
            broken("a synced vote for itself".to_owned())
        }
        Body::VoteReply { granted: true } if durable.vote != Some(message.to) => {
            broken(format!("a synced vote for node {}", message.to.0))
        }
        Body::AppendEntries {
            prev_index,
            prev_term,
            entries,
            ..
        } => {
            let prefix = synced_to(view, *prev_index)
                && (*prev_index <= durable.snapshot.index
                    || on_disk(*prev_index) == Some(*prev_term));
            if prefix && entries.iter().all(|e| on_disk(e.index) == Some(e.term)) {
                return Ok(());
            }
            let count = entries.len();
            let (index, term) = (prev_index.0, prev_term.0);
            broken(format!(
                "the log on disk up to index {index} term {term}, and the {count} entries"
            ))
        }
        Body::AppendReply(AppendOutcome::Accepted { match_index, .. })
            if !synced_to(view, *match_index) =>
        {
            broken(format!("the log on disk up to index {}", match_index.0))
        }
        Body::InstallSnapshot { index, .. } if durable.snapshot.index < *index => {
            broken(format!("the snapshot at index {} on disk", index.0))
        }
        _ => Ok(()),
    }
}

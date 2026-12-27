//! What `step` does with a message: the table of Raft design 6.1 and the checks of 6.2.

use crate::error::{Error, StopReason};
use crate::message::{AppendOutcome, Body, Message, Round};
use crate::node::{Node, Role};
use crate::types::{Entry, LogIndex, MAX_COMMAND_BYTES, Payload, Term};

/// No real cluster gets this far, and below it no addition can overflow.
const HIGHEST: u64 = 1 << 62;

/// What became of a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stepped {
    Done,
    Ignored(Reason),
}

/// Why a message was ignored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    /// Not addressed to this node, sent by a non-member or by itself.
    Misaddressed,
    /// The message contradicts itself.
    Malformed,
    /// The message contradicts what this node knows.
    Impossible,
    /// A reply that belongs to an earlier term.
    EarlierTerm,
    /// A reply that this node, in its role, doesn't wait for.
    NotWaiting,
    /// A vote request while this node hears a leader, with the switch on.
    LeaderAlive,
}

fn too_high(value: u64) -> bool {
    value > HIGHEST
}

/// Only one of a position and its term is 0.
fn half_empty(index: LogIndex, term: Term) -> bool {
    (index.0 == 0) != (term.0 == 0)
}

/// Indexes continue from `prev_index` without gaps, terms don't go down and don't pass the
/// sender's term, and no command is too large.
fn bad_entries(prev_index: LogIndex, prev_term: Term, sender: Term, entries: &[Entry]) -> bool {
    let mut index = prev_index.0;
    let mut term = prev_term;
    entries.iter().any(|entry| {
        index = index.saturating_add(1);
        let too_large = match &entry.payload {
            Payload::Noop => false,
            Payload::Command(command) => {
                u64::try_from(command.len()).map_or(true, |len| len > MAX_COMMAND_BYTES)
            }
        };
        let bad = entry.index.0 != index
            || too_high(index)
            || entry.term.0 == 0
            || entry.term < term
            || entry.term > sender
            || too_large;
        term = entry.term;
        bad
    })
}

/// A message that contradicts itself.
fn malformed(message: &Message) -> bool {
    let term = message.term;
    // Before the first election a node's term is 0, and it may ask then.
    let may_be_first = matches!(
        message.body,
        Body::PreVote { .. } | Body::PreVoteReply { .. }
    );
    if (term.0 == 0 && !may_be_first) || too_high(term.0) {
        return true;
    }
    match &message.body {
        Body::VoteReply { .. } | Body::AppendReply(AppendOutcome::StaleTerm) => false,
        Body::PreVote {
            proposed_term,
            last_index,
            last_term,
        } => {
            term.next() != Some(*proposed_term)
                || too_high(proposed_term.0)
                || too_high(last_index.0)
                || half_empty(*last_index, *last_term)
                || *last_term > term
        }
        Body::PreVoteReply {
            proposed_term,
            granted,
        } => {
            proposed_term.0 == 0
                || too_high(proposed_term.0)
                || (*granted && term >= *proposed_term)
        }
        // A candidate has no entry of its own term yet.
        Body::RequestVote {
            last_index,
            last_term,
        } => too_high(last_index.0) || half_empty(*last_index, *last_term) || *last_term >= term,
        Body::AppendEntries {
            prev_index,
            prev_term,
            entries,
            commit,
            round,
        } => {
            too_high(prev_index.0)
                || too_high(commit.0)
                || bad_round(*round)
                || half_empty(*prev_index, *prev_term)
                || *prev_term > term
                || bad_entries(*prev_index, *prev_term, term, entries)
        }
        Body::InstallSnapshot {
            index,
            term_at_index,
            round,
        } => {
            index.0 == 0
                || too_high(index.0)
                || term_at_index.0 == 0
                || *term_at_index > term
                || bad_round(*round)
        }
        Body::AppendReply(AppendOutcome::Accepted { match_index, round }) => {
            too_high(match_index.0) || bad_round(*round)
        }
        Body::AppendReply(AppendOutcome::Rejected {
            conflict_term,
            conflict_index,
            round,
        }) => {
            too_high(conflict_term.0)
                || conflict_index.0 == 0
                || too_high(conflict_index.0)
                || bad_round(*round)
        }
    }
}

fn bad_round(round: Round) -> bool {
    round.0 == 0 || too_high(round.0)
}

impl Node {
    /// Handles one message from another node.
    ///
    /// # Errors
    /// `ReadyOutstanding` between `ready` and `advance`, or `Stopped`.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "Raft design 7.1: the core takes the message, and appending will keep its entries"
    )]
    pub fn step(&mut self, message: Message) -> Result<Stepped, Error> {
        self.accepts_input()?;
        // Row 1.
        let from = message.from;
        if message.to != self.config.id
            || from == self.config.id
            || !self.config.members.contains(&from)
        {
            return Ok(Stepped::Ignored(Reason::Misaddressed));
        }
        if malformed(&message) {
            return Ok(Stepped::Ignored(Reason::Malformed));
        }
        let newer = message.term > self.hard.term;
        match message.body {
            // Row 2.
            Body::PreVote {
                proposed_term,
                last_index,
                last_term,
            } => {
                self.answer_pre_vote(from, proposed_term, last_index, last_term);
                return Ok(Stepped::Done);
            }
            // Row 3.
            Body::PreVoteReply {
                proposed_term,
                granted,
            } if !newer => return self.count_pre_vote(from, proposed_term, granted),
            // Row 4, exception X3: a leader that is heard isn't deposed.
            Body::RequestVote { .. }
                if newer
                    && self.config.stability_checks
                    && (self.role == Role::Leader || self.hears_a_leader()) =>
            {
                return Ok(Stepped::Ignored(Reason::LeaderAlive));
            }
            _ => {}
        }
        // Row 5.
        if newer {
            self.take_term(message.term);
        }
        let stepped = if message.term < self.hard.term {
            self.earlier_term(&message)
        } else {
            self.same_term(&message)?
        };
        // Taking a higher term has done something, whatever became of the rest.
        Ok(match stepped {
            Stepped::Ignored(Reason::NotWaiting) if newer => Stepped::Done,
            other => other,
        })
    }

    /// Rows 6 to 8.
    fn earlier_term(&mut self, message: &Message) -> Stepped {
        match message.body {
            Body::AppendEntries { .. } | Body::InstallSnapshot { .. } => {
                self.send(message.from, Body::AppendReply(AppendOutcome::StaleTerm));
            }
            Body::RequestVote { .. } => {
                self.send(message.from, Body::VoteReply { granted: false });
            }
            Body::VoteReply { .. }
            | Body::AppendReply(_)
            | Body::PreVote { .. }
            | Body::PreVoteReply { .. } => {
                return Stepped::Ignored(Reason::EarlierTerm);
            }
        }
        Stepped::Done
    }

    /// Row 9.
    fn same_term(&mut self, message: &Message) -> Result<Stepped, Error> {
        let from = message.from;
        match message.body {
            Body::RequestVote {
                last_index,
                last_term,
            } => {
                let granted = self.vote_for(from, last_index, last_term);
                self.send(from, Body::VoteReply { granted });
            }
            Body::VoteReply { granted } => return self.count_vote(from, granted),
            Body::AppendEntries {
                prev_index,
                prev_term,
                ref entries,
                commit,
                round,
            } => {
                self.follow(from)?;
                self.append_from(from, prev_index, prev_term, entries, commit, round)?;
            }
            // Installing comes with snapshots. Until then the sender only leads.
            Body::InstallSnapshot { .. } => self.follow(from)?,
            Body::AppendReply(outcome) => return Ok(self.peer_answered(from, outcome)),
            Body::PreVote { .. } | Body::PreVoteReply { .. } => {
                return Ok(Stepped::Ignored(Reason::NotWaiting));
            }
        }
        Ok(Stepped::Done)
    }

    /// "Heard from a leader within `E` ticks" (Raft design 5).
    fn hears_a_leader(&self) -> bool {
        self.leader.is_some() && self.elapsed < self.config.election_ticks
    }

    /// Whether a log that ends like this is at least as up to date as ours.
    fn up_to_date(&self, last_index: LogIndex, last_term: Term) -> bool {
        (last_term, last_index) >= (self.log.last_term(), self.log.last_index())
    }

    /// Exception X1: always answered, whatever our own switch says, and nothing changes.
    fn answer_pre_vote(
        &mut self,
        from: crate::types::NodeId,
        proposed_term: Term,
        last_index: LogIndex,
        last_term: Term,
    ) {
        let granted = proposed_term > self.hard.term
            && self.up_to_date(last_index, last_term)
            && self.role != Role::Leader
            && !self.hears_a_leader();
        let reply = Body::PreVoteReply {
            proposed_term,
            granted,
        };
        self.send(from, reply);
    }

    /// Exception X2: a grant counts as a pre-vote and does nothing else.
    fn count_pre_vote(
        &mut self,
        from: crate::types::NodeId,
        proposed_term: Term,
        granted: bool,
    ) -> Result<Stepped, Error> {
        if self.role != Role::PreCandidate || self.hard.term.next() != Some(proposed_term) {
            return Ok(Stepped::Ignored(Reason::NotWaiting));
        }
        if granted {
            self.votes.insert(from);
            if self.votes.len() >= self.majority() {
                self.start_election()?;
            }
        }
        Ok(Stepped::Done)
    }

    /// Raft design 8.2. A leader has voted for itself, so it refuses.
    fn vote_for(
        &mut self,
        candidate: crate::types::NodeId,
        last_index: LogIndex,
        last_term: Term,
    ) -> bool {
        let repeated = self.hard.vote == Some(candidate);
        let free = self.hard.vote.is_none() && self.leader.is_none();
        let granted = (repeated || free) && self.up_to_date(last_index, last_term);
        if granted && !repeated {
            self.hard.vote = Some(candidate);
            if self.role == Role::PreCandidate {
                self.become_follower();
            }
            self.elapsed = 0;
        }
        granted
    }

    fn count_vote(&mut self, from: crate::types::NodeId, granted: bool) -> Result<Stepped, Error> {
        if self.role != Role::Candidate {
            return Ok(Stepped::Ignored(Reason::NotWaiting));
        }
        if granted {
            self.votes.insert(from);
            if self.votes.len() >= self.majority() {
                self.become_leader()?;
            }
        }
        Ok(Stepped::Done)
    }

    /// A message from the leader of our term. A second leader breaks safety (Raft design 6.3).
    fn follow(&mut self, sender: crate::types::NodeId) -> Result<(), Error> {
        let term = self.hard.term;
        if self.role == Role::Leader {
            return Err(self.stop(StopReason::LeaderHeardAnother {
                term,
                other: sender,
            }));
        }
        if let Some(leader) = self.leader
            && leader != sender
        {
            return Err(self.stop(StopReason::TwoLeaders {
                term,
                leader,
                other: sender,
            }));
        }
        if self.role == Role::Follower {
            self.elapsed = 0;
        } else {
            self.become_follower();
        }
        self.leader = Some(sender);
        Ok(())
    }

    /// Raft design 9.2. `prev_index` is checked first; then the entries are taken in
    /// order; then the commit index moves by 10.3. The answer is `covered`, the end of
    /// what the message reached.
    fn append_from(
        &mut self,
        leader: crate::types::NodeId,
        prev_index: LogIndex,
        prev_term: Term,
        entries: &[Entry],
        commit: LogIndex,
        round: Round,
    ) -> Result<(), Error> {
        let snapshot = self.log.snapshot().index;
        let start = if prev_index < snapshot {
            snapshot
        } else if prev_index > self.log.last_index() {
            // Our log is too short. Nothing is taken.
            self.reject(leader, prev_index, prev_term, round);
            return Ok(());
        } else if let Some(term) = self.log.term_at(prev_index)
            && term != prev_term
        {
            // Raft design 6.3 case 3: a prev_term that differs from a committed entry stops us.
            if prev_index <= self.commit {
                let error = self.stop(StopReason::CommittedConflict {
                    index: prev_index,
                    expected: term,
                    other: prev_term,
                });
                return Err(error);
            }
            // A real conflict at the starting point.
            self.reject(leader, prev_index, prev_term, round);
            return Ok(());
        } else {
            prev_index
        };
        // Point 2: go through the entries in order. They continue without gaps from
        // `prev_index` (Raft design 6.2), so once one is taken, the rest are, too.
        for (offset, entry) in entries.iter().enumerate() {
            if entry.index <= start {
                continue;
            }
            match self.log.term_at(entry.index) {
                Some(term) if term == entry.term => {}
                Some(term) => {
                    // Raft design 6.3 case 3: an entry that differs from a committed one stops us.
                    if entry.index <= self.commit {
                        let error = self.stop(StopReason::CommittedConflict {
                            index: entry.index,
                            expected: term,
                            other: entry.term,
                        });
                        return Err(error);
                    }
                    // A real conflict. This entry and everything after it are removed,
                    // and `persisted` lowers with them (Raft design 7.3).
                    let keep =
                        usize::try_from(entry.index.0.saturating_sub(snapshot.0.saturating_add(1)))
                            .unwrap_or_default();
                    self.log.entries.truncate(keep);
                    self.persisted = self
                        .persisted
                        .min(LogIndex(entry.index.0.saturating_sub(1)));
                    self.log
                        .entries
                        .extend(entries.iter().skip(offset).cloned());
                    break;
                }
                None => {
                    // Beyond our last index. Append this entry and the rest, in order.
                    self.log
                        .entries
                        .extend(entries.iter().skip(offset).cloned());
                    break;
                }
            }
        }
        // Point 3: what the message covers, at least the snapshot.
        let covered = LogIndex(prev_index.0.saturating_add(entries.len() as u64)).max(snapshot);
        // Point 4: the commit index never goes down (Raft design 10.3).
        self.commit = self.commit.max(commit.min(covered));
        // Point 5.
        self.send(
            leader,
            Body::AppendReply(AppendOutcome::Accepted {
                match_index: covered,
                round,
            }),
        );
        Ok(())
    }

    /// The message says something we cannot take: a hint that moves the leader's `next`
    /// (Raft design 9.3), clamped above the commit index.
    fn reject(
        &mut self,
        leader: crate::types::NodeId,
        prev_index: LogIndex,
        _prev_term: Term,
        round: Round,
    ) {
        let (conflict_term, first) = match self.log.term_at(prev_index) {
            Some(term) => (term, self.log.first_of(term)),
            _ => (Term(0), LogIndex(self.log.last_index().0.saturating_add(1))),
        };
        let hint = first.max(LogIndex(self.commit.0.saturating_add(1)));
        self.send(
            leader,
            Body::AppendReply(AppendOutcome::Rejected {
                conflict_term,
                conflict_index: hint,
                round,
            }),
        );
    }

    /// Raft design 9.4, after the checks of 6.2.
    fn peer_answered(&mut self, from: crate::types::NodeId, outcome: AppendOutcome) -> Stepped {
        if self.role != Role::Leader {
            return Stepped::Ignored(Reason::NotWaiting);
        }
        let (round, matched) = match outcome {
            // It answers a message from an earlier term of ours.
            AppendOutcome::StaleTerm => return Stepped::Ignored(Reason::EarlierTerm),
            AppendOutcome::Accepted { match_index, round } => (round, match_index),
            AppendOutcome::Rejected { round, .. } => (round, LogIndex(0)),
        };
        if round > self.round || matched > self.log.last_index() {
            return Stepped::Ignored(Reason::Impossible);
        }
        let Some(peer) = self.peers.get_mut(&from) else {
            return Stepped::Done;
        };
        peer.active = true;
        peer.confirmed = peer.confirmed.max(round);
        let pending_before = peer.pending;
        match outcome {
            AppendOutcome::Accepted { match_index, .. } => {
                peer.matched = peer.matched.max(match_index);
                peer.next = peer.next.max(LogIndex(peer.matched.0.saturating_add(1)));
            }
            AppendOutcome::Rejected {
                conflict_term,
                conflict_index,
                ..
            } => {
                // Raft design 9.3: a term we lack is skipped whole, a term we have
                // up to after our last entry of it.
                let target = match self.log.last_of(conflict_term) {
                    Some(last) if conflict_term != Term(0) => LogIndex(last.0.saturating_add(1)),
                    _ => conflict_index,
                };
                let floor = LogIndex(peer.matched.0.saturating_add(1));
                peer.next = peer.next.min(target).max(floor);
                // Raft design 9.3: the pending batch is cleared by a rejection.
                peer.pending = None;
                // 9.1: a drop to the snapshot position waits for the next broadcast,
                // which asks the caller for a snapshot transfer (6.4).
                if peer.next <= self.log.snapshot().index {
                    self.broadcast_due = true;
                }
            }
            AppendOutcome::StaleTerm => {}
        }
        // Raft design 9.1: a batch counts as answered when the peer has matched
        // its last entry, or when the peer answers a later round than the batch.
        if let Some((last_index, batch_round)) = pending_before
            && (peer.matched >= last_index || round > batch_round)
        {
            peer.pending = None;
        }
        self.commit_what_a_majority_stores();
        Stepped::Done
    }
}

#[cfg(test)]
mod tests;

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
    if term.0 == 0 || too_high(term.0) {
        return true;
    }
    match &message.body {
        Body::VoteReply { .. } | Body::AppendReply(AppendOutcome::StaleTerm) => false,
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
        // Row 5.
        let newer = message.term > self.hard.term;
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
            Body::VoteReply { .. } | Body::AppendReply(_) => {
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
                round,
                ..
            } => {
                self.follow(from)?;
                self.check_previous(from, prev_index, prev_term, round);
            }
            // Installing comes with snapshots. Until then the sender only leads.
            Body::InstallSnapshot { .. } => self.follow(from)?,
            Body::AppendReply(outcome) => return Ok(self.peer_answered(from, outcome)),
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
        let up_to_date = (last_term, last_index) >= (self.log.last_term(), self.log.last_index());
        let granted = (repeated || free) && up_to_date;
        if granted && !repeated {
            self.hard.vote = Some(candidate);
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

    /// Raft design 9.2, point 1. The entries are not taken yet, so the answer claims nothing
    /// above `prev_index`.
    fn check_previous(
        &mut self,
        leader: crate::types::NodeId,
        prev_index: LogIndex,
        prev_term: Term,
        round: Round,
    ) {
        let snapshot = self.log.snapshot().index;
        let outcome = match self.log.term_at(prev_index) {
            _ if prev_index < snapshot => AppendOutcome::Accepted {
                match_index: snapshot,
                round,
            },
            Some(term) if term == prev_term => AppendOutcome::Accepted {
                match_index: prev_index,
                round,
            },
            Some(term) => {
                let first = self.log.first_of(term);
                let above_commit = LogIndex(self.commit.0.saturating_add(1));
                AppendOutcome::Rejected {
                    conflict_term: term,
                    conflict_index: first.max(above_commit),
                    round,
                }
            }
            None => AppendOutcome::Rejected {
                conflict_term: Term(0),
                conflict_index: LogIndex(self.log.last_index().0.saturating_add(1)),
                round,
            },
        };
        self.send(leader, Body::AppendReply(outcome));
    }

    /// Raft design 9.4, step 1.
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
        if let Some(peer) = self.peers.get_mut(&from) {
            peer.active = true;
            peer.confirmed = peer.confirmed.max(round);
        }
        Stepped::Done
    }
}

#[cfg(test)]
mod tests;

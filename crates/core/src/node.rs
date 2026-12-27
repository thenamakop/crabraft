//! The node: election (Raft design 8.1), the `Ready` contract (7) and the commit rule (10.1).

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::{Rng, SeedableRng};

use crate::config::{Config, ConfigError};
use crate::error::{Error, StopReason};
use crate::message::{Body, Message, Round};
use crate::types::{
    Entry, HardState, Log, LogIndex, MAX_COMMAND_BYTES, NodeId, Payload, Restored, Term,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    /// Asking whether it would win an election.
    PreCandidate,
    Candidate,
    Leader,
}

/// What a leader knows about one peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    /// The next entry to send.
    pub next: LogIndex,
    /// The highest entry known to be stored there.
    pub matched: LogIndex,
    /// The highest round that the peer has answered.
    pub confirmed: Round,
    /// Whether it answered since the leader began or last checked for a majority.
    pub active: bool,
    /// The last index and round of an unanswered batch, if any.
    pub pending: Option<(LogIndex, Round)>,
}

/// A read-only view for traces and checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub id: NodeId,
    pub role: Role,
    pub term: Term,
    pub vote: Option<NodeId>,
    pub leader: Option<NodeId>,
    pub commit: LogIndex,
    pub applied: LogIndex,
    pub persisted: LogIndex,
    pub elapsed: u64,
    pub timeout: u64,
    /// The nodes whose votes a candidate, or a pre-candidate, has counted.
    pub votes: Vec<NodeId>,
    /// A leader's last broadcast, the ticks since it, and whether the next one is due.
    pub round: Round,
    pub beat: u64,
    pub broadcast_due: bool,
    /// Empty unless this node leads.
    pub peers: Vec<(NodeId, Progress)>,
}

/// The work that the caller must do before the next input (Raft design 7.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ready {
    /// Term and vote, if either changed.
    pub hard_state: Option<HardState>,
    /// All entries that are not yet stored.
    pub entries: Vec<Entry>,
    /// Entries to apply, without gaps.
    pub committed: Vec<Entry>,
    /// To send once the rest of this `Ready` is stored.
    pub messages: Vec<Message>,
}

/// What `advance` needs to remember about the `Ready` it finishes.
#[derive(Clone, Copy, Debug)]
struct Outstanding {
    hard_state: Option<HardState>,
    last_stored: Option<LogIndex>,
    last_applied: Option<LogIndex>,
}

/// One node of a cluster, without any I/O or clock.
#[derive(Debug)]
pub struct Node {
    pub(crate) config: Config,
    rng: ChaCha8Rng,
    pub(crate) hard: HardState,
    /// The term and vote that the last finished `Ready` covered.
    saved: HardState,
    pub(crate) log: Log,
    pub(crate) role: Role,
    pub(crate) leader: Option<NodeId>,
    pub(crate) commit: LogIndex,
    applied: LogIndex,
    pub(crate) persisted: LogIndex,
    pub(crate) elapsed: u64,
    timeout: u64,
    pub(crate) votes: BTreeSet<NodeId>,
    /// A leader's peers, its last round, the ticks since it, and whether the next is due.
    pub(crate) peers: BTreeMap<NodeId, Progress>,
    pub(crate) round: Round,
    beat: u64,
    pub(crate) broadcast_due: bool,
    /// Messages for the next `Ready`.
    outbox: Vec<Message>,
    outstanding: Option<Outstanding>,
    stopped: Option<StopReason>,
}

/// A number below `n`: the upper half of the 128-bit product of one random `u64` and `n`.
fn below(rng: &mut ChaCha8Rng, n: u64) -> u64 {
    let product = u128::from(rng.next_u64()).wrapping_mul(u128::from(n));
    u64::try_from(product >> 64).unwrap_or_default()
}

fn draw_timeout(rng: &mut ChaCha8Rng, election_ticks: u64) -> u64 {
    election_ticks.saturating_add(below(rng, election_ticks))
}

impl Node {
    /// A follower with the state that recovery found.
    ///
    /// # Errors
    /// If the configuration breaks one of its limits.
    pub fn new(config: Config, restored: Restored, seed: u64) -> Result<Self, ConfigError> {
        config.check()?;
        let mut key = [0; 32];
        for (to, from) in key.iter_mut().zip(seed.to_le_bytes()) {
            *to = from;
        }
        let mut rng = ChaCha8Rng::from_seed(key);
        let timeout = draw_timeout(&mut rng, config.election_ticks);
        let hard = HardState {
            term: restored.term,
            vote: restored.vote,
        };
        let log = Log {
            snapshot: restored.snapshot,
            entries: restored.entries,
        };
        Ok(Self {
            commit: log.snapshot.index,
            applied: log.snapshot.index,
            persisted: log.last_index(),
            config,
            rng,
            hard,
            saved: hard,
            log,
            role: Role::Follower,
            leader: None,
            elapsed: 0,
            timeout,
            votes: BTreeSet::new(),
            peers: BTreeMap::new(),
            round: Round(0),
            beat: 0,
            broadcast_due: false,
            outbox: Vec::new(),
            outstanding: None,
            stopped: None,
        })
    }

    /// One unit of time has passed.
    ///
    /// # Errors
    /// `ReadyOutstanding` between `ready` and `advance`, or `Stopped`.
    pub fn tick(&mut self) -> Result<(), Error> {
        self.accepts_input()?;
        if self.role == Role::Leader {
            self.beat = self.beat.saturating_add(1);
            if self.beat >= self.config.heartbeat_ticks {
                self.broadcast_due = true;
            }
            if self.config.stability_checks {
                self.check_quorum();
            }
        } else {
            self.elapsed = self.elapsed.saturating_add(1);
            if self.elapsed >= self.timeout {
                if self.config.stability_checks {
                    self.start_pre_vote()?;
                } else {
                    self.start_election()?;
                }
            }
        }
        Ok(())
    }

    /// Appends a command to the leader's log and returns where it is.
    ///
    /// # Errors
    /// `TooLarge`, `NotLeader`, `ReadyOutstanding` or `Stopped`.
    pub fn propose(&mut self, command: Vec<u8>) -> Result<(Term, LogIndex), Error> {
        self.accepts_input()?;
        if u64::try_from(command.len()).map_or(true, |len| len > MAX_COMMAND_BYTES) {
            return Err(Error::TooLarge);
        }
        if self.role != Role::Leader {
            return Err(Error::NotLeader {
                leader: self.leader,
            });
        }
        let index = self.append(Payload::Command(command))?;
        Ok((self.hard.term, index))
    }

    /// The next piece of work, if there is any.
    ///
    /// # Errors
    /// `ReadyOutstanding` if the last one isn't finished, or `Stopped`.
    pub fn ready(&mut self) -> Result<Option<Ready>, Error> {
        self.accepts_input()?;
        if self.role == Role::Leader {
            if self.broadcast_due {
                self.broadcast()?;
            } else {
                self.send_append_entries(false);
            }
        }
        let hard_state = (self.hard != self.saved).then_some(self.hard);
        let entries = self.log.after(self.persisted).to_vec();
        let committed: Vec<Entry> = self
            .log
            .after(self.applied)
            .iter()
            .take_while(|entry| entry.index <= self.commit)
            .cloned()
            .collect();
        if hard_state.is_none()
            && entries.is_empty()
            && committed.is_empty()
            && self.outbox.is_empty()
        {
            return Ok(None);
        }
        self.outstanding = Some(Outstanding {
            hard_state,
            last_stored: entries.last().map(|entry| entry.index),
            last_applied: committed.last().map(|entry| entry.index),
        });
        Ok(Some(Ready {
            hard_state,
            entries,
            committed,
            messages: core::mem::take(&mut self.outbox),
        }))
    }

    /// The caller has finished the last `Ready`. This can create new work.
    ///
    /// # Errors
    /// `Stopped`.
    pub fn advance(&mut self) -> Result<(), Error> {
        self.running()?;
        let Some(done) = self.outstanding.take() else {
            return Ok(());
        };
        self.saved = done.hard_state.unwrap_or(self.saved);
        self.persisted = done.last_stored.unwrap_or(self.persisted);
        self.applied = done.last_applied.unwrap_or(self.applied);
        // The own vote counts only now that it is synced.
        let own_vote = done.hard_state.and_then(|hard| hard.vote) == Some(self.config.id);
        if self.role == Role::Candidate && own_vote {
            self.votes.insert(self.config.id);
            if self.votes.len() >= self.majority() {
                self.become_leader()?;
            }
        }
        if self.role == Role::Leader {
            self.commit_what_a_majority_stores();
        }
        Ok(())
    }

    #[must_use]
    pub fn status(&self) -> Status {
        Status {
            id: self.config.id,
            role: self.role,
            term: self.hard.term,
            vote: self.hard.vote,
            leader: self.leader,
            commit: self.commit,
            applied: self.applied,
            persisted: self.persisted,
            elapsed: self.elapsed,
            timeout: self.timeout,
            votes: self.votes.iter().copied().collect(),
            round: self.round,
            beat: self.beat,
            broadcast_due: self.broadcast_due,
            peers: self.peers.iter().map(|(&id, &peer)| (id, peer)).collect(),
        }
    }

    #[must_use]
    pub fn log(&self) -> &Log {
        &self.log
    }

    fn running(&self) -> Result<(), Error> {
        self.stopped
            .map_or(Ok(()), |reason| Err(Error::Stopped(reason)))
    }

    pub(crate) fn accepts_input(&self) -> Result<(), Error> {
        self.running()?;
        if self.outstanding.is_some() {
            return Err(Error::ReadyOutstanding);
        }
        Ok(())
    }

    pub(crate) fn stop(&mut self, reason: StopReason) -> Error {
        self.stopped = Some(reason);
        Error::Stopped(reason)
    }

    pub(crate) fn majority(&self) -> usize {
        (self.config.members.len() / 2).saturating_add(1)
    }

    /// Raft design 8.4: every `E` ticks, whether a majority has answered since the last
    /// time. If not, this node follows in the same term and knows no leader.
    fn check_quorum(&mut self) {
        self.elapsed = self.elapsed.saturating_add(1);
        if self.elapsed < self.config.election_ticks {
            return;
        }
        let active = self.peers.values().filter(|peer| peer.active).count();
        if active.saturating_add(1) < self.majority() {
            self.leader = None;
            self.become_follower();
        } else {
            self.elapsed = 0;
            for peer in self.peers.values_mut() {
                peer.active = false;
            }
        }
    }

    /// Raft design 8.1, step 2: ask first, and leave term and vote as they are.
    fn start_pre_vote(&mut self) -> Result<(), Error> {
        let Some(proposed_term) = self.hard.term.next() else {
            return Err(self.stop(StopReason::Overflow));
        };
        self.role = Role::PreCandidate;
        self.leader = None;
        self.votes.clear();
        self.votes.insert(self.config.id);
        self.restart_timer();
        if self.votes.len() >= self.majority() {
            return self.start_election();
        }
        self.send_to_all(&Body::PreVote {
            proposed_term,
            last_index: self.log.last_index(),
            last_term: self.log.last_term(),
        });
        Ok(())
    }

    fn send_to_all(&mut self, body: &Body) {
        for peer in self.config.members.clone() {
            if peer != self.config.id {
                self.send(peer, body.clone());
            }
        }
    }

    pub(crate) fn start_election(&mut self) -> Result<(), Error> {
        let Some(term) = self.hard.term.next() else {
            return Err(self.stop(StopReason::Overflow));
        };
        self.hard = HardState {
            term,
            vote: Some(self.config.id),
        };
        self.role = Role::Candidate;
        self.leader = None;
        self.votes.clear();
        self.restart_timer();
        // Messages of an earlier term are as good as lost.
        self.outbox.clear();
        self.send_to_all(&Body::RequestVote {
            last_index: self.log.last_index(),
            last_term: self.log.last_term(),
        });
        Ok(())
    }

    fn restart_timer(&mut self) {
        self.elapsed = 0;
        self.timeout = draw_timeout(&mut self.rng, self.config.election_ticks);
    }

    /// Row 5 of the step table: a message of a later term.
    pub(crate) fn take_term(&mut self, term: Term) {
        self.hard = HardState { term, vote: None };
        self.leader = None;
        self.outbox.clear();
        if self.role != Role::Follower {
            self.become_follower();
        }
    }

    pub(crate) fn become_follower(&mut self) {
        self.role = Role::Follower;
        self.votes.clear();
        self.peers.clear();
        self.broadcast_due = false;
        self.restart_timer();
    }

    pub(crate) fn send(&mut self, to: NodeId, body: Body) {
        self.outbox.push(Message {
            from: self.config.id,
            to,
            term: self.hard.term,
            body,
        });
    }

    /// Starts a round: one `AppendEntries` to every peer. Entries go along from ticket 13 on.
    fn broadcast(&mut self) -> Result<(), Error> {
        let Some(round) = self.round.0.checked_add(1) else {
            return Err(self.stop(StopReason::Overflow));
        };
        self.round = Round(round);
        self.beat = 0;
        self.broadcast_due = false;
        self.send_append_entries(true);
        Ok(())
    }

    /// Send `AppendEntries` to each peer, following the sending rules of section 9.1.
    ///
    /// With `is_broadcast`, a due round reaches every peer: at the snapshot position if
    /// `next` is at or below the leader's snapshot index, else starting at `next`. It
    /// carries entries only when the peer has no unanswered batch. Without a broadcast,
    /// only a peer that lacks entries and has no unanswered batch gets one, so each peer
    /// has at most one unanswered batch. A batch counts as answered when the peer's
    /// `matched` reaches its last index or when the peer answers a later round; a lost
    /// batch is therefore re-sent by the next broadcast.
    ///
    /// Messages are collected first and sent afterwards, because `send` takes `&mut self`.
    fn send_append_entries(&mut self, is_broadcast: bool) {
        let snapshot = self.log.snapshot();
        let last = self.log.last_index();
        let mut messages = Vec::new();

        for (peer, progress) in &mut self.peers {
            let next = progress.next;

            // next at or below the snapshot index: the leader no longer has the entry
            // before next, so only broadcasts reach this peer, at the snapshot position.
            if next <= snapshot.index {
                if !is_broadcast {
                    continue;
                }
                messages.push((
                    *peer,
                    Body::AppendEntries {
                        prev_index: snapshot.index,
                        prev_term: snapshot.term,
                        entries: Vec::new(),
                        commit: self.commit,
                        round: self.round,
                    },
                ));
                continue;
            }

            // No broadcast is due: the peer must lack entries and have no unanswered batch.
            if !is_broadcast && (progress.pending.is_some() || next > last) {
                continue;
            }

            let prev_index = LogIndex(next.0.saturating_sub(1));
            // The log has no gaps, so every index before `next` has a term.
            let prev_term = self.log.term_at(prev_index).unwrap_or_default();

            let mut entries = Vec::new();
            if progress.pending.is_none() {
                let max_entries =
                    usize::try_from(self.config.max_batch_entries).unwrap_or(usize::MAX);
                let mut bytes = 0u64;
                for entry in self.log.after(prev_index) {
                    if entries.len() >= max_entries {
                        break;
                    }
                    let size = entry.counted_bytes();
                    if bytes.saturating_add(size) > self.config.max_batch_bytes {
                        break;
                    }
                    bytes = bytes.saturating_add(size);
                    entries.push(entry.clone());
                }
            }

            if let Some(last_entry) = entries.last() {
                progress.pending = Some((last_entry.index, self.round));
            }

            messages.push((
                *peer,
                Body::AppendEntries {
                    prev_index,
                    prev_term,
                    entries,
                    commit: self.commit,
                    round: self.round,
                },
            ));
        }

        for (peer, body) in messages {
            self.send(peer, body);
        }
    }

    fn append(&mut self, payload: Payload) -> Result<LogIndex, Error> {
        let Some(index) = self.log.last_index().next() else {
            return Err(self.stop(StopReason::Overflow));
        };
        self.log.entries.push(Entry {
            index,
            term: self.hard.term,
            payload,
        });
        Ok(index)
    }

    pub(crate) fn become_leader(&mut self) -> Result<(), Error> {
        let next = self.append(Payload::Noop)?;
        self.role = Role::Leader;
        self.leader = Some(self.config.id);
        self.elapsed = 0;
        self.votes.clear();
        self.round = Round(0);
        self.beat = 0;
        self.broadcast_due = true;
        let progress = Progress {
            next,
            matched: LogIndex(0),
            confirmed: Round(0),
            active: false,
            pending: None,
        };
        let peers = self
            .config
            .members
            .iter()
            .filter(|&&id| id != self.config.id);
        self.peers = peers.map(|&peer| (peer, progress)).collect();
        Ok(())
    }

    /// Counts the nodes that store an entry, and commits it only if it is from this term.
    pub(crate) fn commit_what_a_majority_stores(&mut self) {
        let mut stored: Vec<LogIndex> = self.peers.values().map(|peer| peer.matched).collect();
        stored.push(self.persisted);
        stored.sort_unstable_by(|a, b| b.cmp(a));
        let Some(&index) = stored.get(self.majority().saturating_sub(1)) else {
            return;
        };
        if index > self.commit && self.log.term_at(index) == Some(self.hard.term) {
            self.commit = index;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use alloc::vec;

    use super::*;
    use crate::types::{ENTRY_OVERHEAD, MAX_COMMAND_BYTES, SnapshotMeta};

    pub(crate) fn config(count: u64) -> Config {
        Config {
            id: NodeId(1),
            members: (1..=count).map(NodeId).collect(),
            election_ticks: 10,
            heartbeat_ticks: 1,
            stability_checks: false,
            max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
            max_batch_entries: 1024,
        }
    }

    pub(crate) fn node(count: u64, restored: Restored) -> Node {
        Node::new(config(count), restored, 1).unwrap()
    }

    pub(crate) fn tick_until_candidate(node: &mut Node) {
        while node.role != Role::Candidate {
            node.tick().unwrap();
        }
    }

    /// Finishes the next `Ready` and returns it.
    pub(crate) fn finish(node: &mut Node) -> Ready {
        let ready = node.ready().unwrap().unwrap();
        node.advance().unwrap();
        ready
    }

    #[test]
    fn the_vote_counts_only_from_advance() {
        let mut node = node(1, Restored::default());
        tick_until_candidate(&mut node);
        assert_eq!(node.status().votes, vec![]);
        node.ready().unwrap().unwrap();
        assert_eq!(
            (node.status().role, node.status().votes),
            (Role::Candidate, vec![])
        );
        node.advance().unwrap();
        assert_eq!(node.status().role, Role::Leader);
    }

    #[test]
    fn the_noop_is_committed_by_the_next_advance() {
        let mut node = node(1, Restored::default());
        tick_until_candidate(&mut node);
        finish(&mut node);
        let noop = Entry {
            index: LogIndex(1),
            term: Term(1),
            payload: Payload::Noop,
        };
        assert_eq!(node.status().commit, LogIndex(0));
        let ready = node.ready().unwrap().unwrap();
        assert_eq!(
            (ready.entries, ready.committed),
            (vec![noop.clone()], vec![])
        );
        assert_eq!(node.status().commit, LogIndex(0));
        node.advance().unwrap();
        assert_eq!(node.status().commit, LogIndex(1));
        assert_eq!(finish(&mut node).committed, vec![noop]);
        assert_eq!(node.status().applied, LogIndex(1));
        assert_eq!(node.ready(), Ok(None));
    }

    #[test]
    fn a_leader_does_not_commit_an_entry_of_an_older_term() {
        let old = Entry {
            index: LogIndex(1),
            term: Term(1),
            payload: Payload::Noop,
        };
        let restored = Restored {
            term: Term(1),
            entries: vec![old],
            ..Restored::default()
        };
        let mut node = node(1, restored);
        tick_until_candidate(&mut node);
        finish(&mut node);
        // Entry 1 is stored, the no-op of term 2 isn't yet.
        assert_eq!(
            (node.status().role, node.status().commit),
            (Role::Leader, LogIndex(0))
        );
        finish(&mut node);
        assert_eq!(node.status().commit, LogIndex(2));
    }

    #[test]
    fn an_input_between_ready_and_advance_changes_nothing() {
        let mut node = node(1, Restored::default());
        tick_until_candidate(&mut node);
        node.ready().unwrap().unwrap();
        let before = (node.status(), node.log().clone());
        assert_eq!(node.tick(), Err(Error::ReadyOutstanding));
        assert_eq!(node.ready(), Err(Error::ReadyOutstanding));
        assert_eq!((node.status(), node.log().clone()), before);
        node.advance().unwrap();
        assert_eq!(node.status().role, Role::Leader);
    }

    #[test]
    fn one_vote_of_three_is_no_majority() {
        let mut node = node(3, Restored::default());
        tick_until_candidate(&mut node);
        finish(&mut node);
        assert_eq!(
            (node.status().role, node.status().votes),
            (Role::Candidate, vec![NodeId(1)])
        );
    }

    #[test]
    fn a_term_that_cannot_grow_stops_the_core_for_good() {
        let restored = Restored {
            term: Term(u64::MAX),
            ..Restored::default()
        };
        let mut node = node(1, restored);
        let stopped = Error::Stopped(StopReason::Overflow);
        let first = (0..20).find_map(|_| node.tick().err());
        assert_eq!(first, Some(stopped.clone()));
        assert_eq!(node.tick(), Err(stopped.clone()));
        assert_eq!(node.ready(), Err(stopped.clone()));
        assert_eq!(node.advance(), Err(stopped));
    }

    #[test]
    fn a_snapshot_position_is_where_commit_and_applied_begin() {
        let snapshot = SnapshotMeta {
            index: LogIndex(5),
            term: Term(2),
        };
        let node = node(
            1,
            Restored {
                term: Term(2),
                snapshot,
                ..Restored::default()
            },
        );
        let status = node.status();
        assert_eq!(
            (status.commit, status.applied, status.persisted),
            (LogIndex(5), LogIndex(5), LogIndex(5))
        );
        assert_eq!(node.log().term_at(LogIndex(5)), Some(Term(2)));
        assert_eq!(node.log().term_at(LogIndex(6)), None);
    }

    #[test]
    fn timeouts_cover_e_to_twice_e_minus_1_and_repeat_with_the_seed() {
        let timeout = |seed| {
            Node::new(config(1), Restored::default(), seed)
                .unwrap()
                .timeout
        };
        let seen: BTreeSet<u64> = (0..1000).map(timeout).collect();
        assert_eq!(seen, (10..20).collect());
        assert_eq!(timeout(7), timeout(7));
    }
}

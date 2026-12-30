//! The order of work around the Raft core: write, sync, send, apply, answer, advance
//! (Raft design 7.3, Sim 3.1).

// The server runs this crate, so it never panics on purpose.
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::todo,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used
    )
)]
#![cfg_attr(test, allow(clippy::disallowed_macros))]

use std::collections::{BTreeMap, VecDeque};

use crabraft_core::{
    Config, ConfigError, Error, HardState, LogIndex, Message, NodeId, Ready, Reason, Role, Status,
    Stepped, StopReason, Term,
};
use crabraft_kv::TestMachine;
pub use crabraft_storage::create;
use crabraft_storage::{Files, Identity, Log, LogSettings, OpenError, StorageFailed};

/// Chosen by the caller and given back with the answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RequestId(pub u64);

/// What waits in the queue of a node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input {
    Message(Message),
    Propose {
        request: RequestId,
        command: Vec<u8>,
    },
}

/// What a client is told about its write (Raft design 11.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Applied,
    /// The write may or may not take effect.
    Unknown,
    NotLeader {
        leader: Option<NodeId>,
    },
    TooLarge,
}

/// Where a node's messages and answers go.
pub trait Exit {
    fn send(&mut self, message: Message);
    fn answer(&mut self, request: RequestId, answer: Answer);
}

/// What the core answered to the input that was fed to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fed {
    Done,
    Ignored(Reason),
    NotLeader { leader: Option<NodeId> },
    TooLarge,
    Stopped(StopReason),
}

/// Why the node has ended.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Ended {
    #[error(transparent)]
    Storage(#[from] StorageFailed),
    #[error(transparent)]
    Core(#[from] StopReason),
    /// The core refused a call that the loop makes only when it has to succeed.
    #[error("a rule inside the core is broken: {0}")]
    Broken(Error),
}

/// The one step of work that `step` did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    Feed(Fed),
    /// One record was written and synced. A large `Ready` takes several of these, and `first`
    /// marks the one that begins them.
    Store {
        first: bool,
    },
    Send,
    Apply,
    Answer,
    Advance,
    Idle,
    Ended(Ended),
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StartError {
    #[error(transparent)]
    Open(#[from] OpenError),
    #[error(transparent)]
    Config(#[from] ConfigError),
}

/// A node that did not start, and its files.
#[derive(Debug, thiserror::Error)]
#[error("the node did not start: {error}")]
pub struct StartFailed<F: std::fmt::Debug> {
    pub error: StartError,
    pub files: F,
}

/// The next part of the `Ready` that is in work.
#[derive(Clone, Copy, Debug)]
enum Stage {
    /// The position in `entries` of the first one that isn't stored yet.
    Store(usize),
    Send,
    /// The position in `committed` of the entry to apply.
    Apply(usize),
    Answer,
    Advance,
}

/// Where the round of the loop is (Sim 3.1).
#[derive(Clone, Copy, Debug)]
enum Turn {
    /// How many of the inputs that waited at the start of the round are still to be fed.
    Inputs(usize),
    Tick,
    /// Every `Ready`, until the core has none left.
    Readys,
}

#[derive(Debug)]
pub struct Node<F> {
    log: Log<F>,
    core: crabraft_core::Node,
    machine: TestMachine,
    tick_due: bool,
    queue: VecDeque<Input>,
    turn: Turn,
    /// The writes that wait, under the place that `propose` gave them.
    waiting: BTreeMap<(LogIndex, Term), RequestId>,
    work: Option<(Ready, Stage)>,
    ended: Option<Ended>,
}

impl<F: Files + std::fmt::Debug> Node<F> {
    /// Recovers from the files and starts the core.
    ///
    /// # Errors
    /// If the node doesn't start: recovery refuses or fails, or the configuration is invalid.
    pub fn start(
        files: F,
        identity: &Identity,
        settings: LogSettings,
        config: Config,
        seed: u64,
    ) -> Result<Self, StartFailed<F>> {
        let (log, restored) = match Log::open(files, identity, settings) {
            Ok(opened) => opened,
            Err((error, files)) => {
                let error = error.into();
                return Err(StartFailed { error, files });
            }
        };
        let machine = TestMachine::new(restored.snapshot.index);
        match crabraft_core::Node::new(config, restored, seed) {
            Ok(core) => Ok(Self {
                log,
                core,
                machine,
                tick_due: false,
                queue: VecDeque::new(),
                turn: Turn::Readys,
                waiting: BTreeMap::new(),
                work: None,
                ended: None,
            }),
            Err(error) => Err(StartFailed {
                error: error.into(),
                files: log.into_files(),
            }),
        }
    }

    #[must_use]
    pub fn into_files(self) -> F {
        self.log.into_files()
    }

    /// Remembers that a tick is due. Two missed ticks count as one.
    pub fn tick(&mut self) {
        self.tick_due = true;
    }

    /// Puts an input into the queue. A later `step` feeds it to the core.
    pub fn enqueue(&mut self, input: Input) {
        self.queue.push_back(input);
    }

    /// Does one step of work and says which. A `Ready` in work is finished first. Then comes
    /// the next part of the round: the inputs that waited when it began, the due tick, and
    /// every `Ready` that follows.
    pub fn step(&mut self, exit: &mut impl Exit) -> Step {
        if let Some(reason) = &self.ended {
            return Step::Ended(reason.clone());
        }
        if let Some((ready, stage)) = self.work.take() {
            return self.work_on(ready, stage, exit);
        }
        loop {
            match self.turn {
                Turn::Inputs(0) => self.turn = Turn::Tick,
                Turn::Inputs(left) => match self.queue.pop_front() {
                    Some(input) => {
                        self.turn = Turn::Inputs(left.saturating_sub(1));
                        return self.feed_input(input, exit);
                    }
                    None => self.turn = Turn::Tick,
                },
                Turn::Tick => {
                    self.turn = Turn::Readys;
                    if self.tick_due {
                        return self.feed_tick(exit);
                    }
                }
                Turn::Readys => match self.core.ready() {
                    Ok(Some(ready)) => {
                        let writes = ready.hard_state.is_some() || !ready.entries.is_empty();
                        let first = if writes { Stage::Store(0) } else { Stage::Send };
                        return self.work_on(ready, first, exit);
                    }
                    Ok(None) if self.queue.is_empty() && !self.tick_due => return Step::Idle,
                    Ok(None) => self.turn = Turn::Inputs(self.queue.len()),
                    Err(error) => return self.end(ended(error)),
                },
            }
        }
    }

    /// How many inputs wait to be fed.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    /// The files of the log, to read.
    #[must_use]
    pub fn files(&self) -> &F {
        self.log.files()
    }

    /// The files of the log, where a simulator counts the messages and answers.
    pub fn files_mut(&mut self) -> &mut F {
        self.log.files_mut()
    }

    /// What the start couldn't delete. None of it stops the node.
    #[must_use]
    pub fn reported(&self) -> &[StorageFailed] {
        self.log.reported()
    }

    #[must_use]
    pub fn status(&self) -> Status {
        self.core.status()
    }

    #[must_use]
    pub fn log(&self) -> &crabraft_core::Log {
        self.core.log()
    }

    #[must_use]
    pub fn state(&self) -> &TestMachine {
        &self.machine
    }

    fn feed_input(&mut self, input: Input, exit: &mut impl Exit) -> Step {
        let fed = match input {
            Input::Message(message) => match self.core.step(message) {
                Ok(Stepped::Done) => Fed::Done,
                Ok(Stepped::Ignored(reason)) => Fed::Ignored(reason),
                Err(error) => return self.stopped_by(error),
            },
            Input::Propose { request, command } => match self.core.propose(command) {
                Ok((term, index)) => {
                    self.waiting.insert((index, term), request);
                    Fed::Done
                }
                // These need no Ready, so the answer leaves at once.
                Err(Error::NotLeader { leader }) => {
                    exit.answer(request, Answer::NotLeader { leader });
                    Fed::NotLeader { leader }
                }
                Err(Error::TooLarge) => {
                    exit.answer(request, Answer::TooLarge);
                    Fed::TooLarge
                }
                Err(error) => return self.stopped_by(error),
            },
        };
        self.answer_unknown_if_not_leading(exit);
        Step::Feed(fed)
    }

    fn feed_tick(&mut self, exit: &mut impl Exit) -> Step {
        self.tick_due = false;
        if let Err(error) = self.core.tick() {
            return self.stopped_by(error);
        }
        self.answer_unknown_if_not_leading(exit);
        Step::Feed(Fed::Done)
    }

    /// The answer of the core to an input that was fed to it.
    fn stopped_by(&mut self, error: Error) -> Step {
        match error {
            Error::Stopped(reason) => {
                self.ended = Some(reason.into());
                Step::Feed(Fed::Stopped(reason))
            }
            // The core took no input, so there is no feed to report.
            other => self.end(Ended::Broken(other)),
        }
    }

    /// A node that no longer leads can't say what became of the writes that wait.
    fn answer_unknown_if_not_leading(&mut self, exit: &mut impl Exit) {
        if !self.waiting.is_empty() && self.core.status().role != Role::Leader {
            for request in std::mem::take(&mut self.waiting).into_values() {
                exit.answer(request, Answer::Unknown);
            }
        }
    }

    fn work_on(&mut self, mut ready: Ready, stage: Stage, exit: &mut impl Exit) -> Step {
        let (step, next) = match stage {
            Stage::Store(position) => match self.store(&ready, position) {
                Ok(stored) => {
                    let first = position == 0;
                    let next = if stored < ready.entries.len() {
                        Stage::Store(stored)
                    } else {
                        Stage::Send
                    };
                    (Step::Store { first }, next)
                }
                // No retry: after a failed write or sync nothing is sent or applied.
                Err(error) => return self.end(error.into()),
            },
            Stage::Send => {
                for message in ready.messages.drain(..) {
                    exit.send(message);
                }
                (Step::Send, Stage::Apply(0))
            }
            Stage::Apply(position) => {
                let Some(entry) = ready.committed.get(position) else {
                    return self.work_on(ready, Stage::Answer, exit);
                };
                self.machine.apply(entry);
                (Step::Apply, Stage::Apply(position.saturating_add(1)))
            }
            Stage::Answer => {
                for entry in &ready.committed {
                    // The write proposed at this index under this entry's term gets the state
                    // machine's answer.
                    if let Some(request) = self.waiting.remove(&(entry.index, entry.term)) {
                        exit.answer(request, Answer::Applied);
                    }
                    // A write proposed at this index under another term was replaced by a
                    // later leader: its outcome is unknown (Raft 11.4).
                    let replaced: Vec<_> = self
                        .waiting
                        .keys()
                        .copied()
                        .filter(|(index, term)| *index == entry.index && *term != entry.term)
                        .collect();
                    for key in replaced {
                        if let Some(request) = self.waiting.remove(&key) {
                            exit.answer(request, Answer::Unknown);
                        }
                    }
                }
                (Step::Answer, Stage::Advance)
            }
            Stage::Advance => {
                if let Err(error) = self.core.advance() {
                    return self.end(ended(error));
                }
                self.answer_unknown_if_not_leading(exit);
                return Step::Advance;
            }
        };
        self.work = Some((ready, next));
        step
    }

    /// Writes one record and syncs it, from the entry at `position` on. Gives the position of
    /// the first entry that is still to be stored.
    fn store(&mut self, ready: &Ready, position: usize) -> Result<usize, StorageFailed> {
        let status = self.core.status();
        let unchanged = HardState {
            term: status.term,
            vote: status.vote,
        };
        let hard_state = ready.hard_state.unwrap_or(unchanged);
        let rest = ready.entries.get(position..).unwrap_or_default();
        let taken = self.log.store(hard_state, rest)?;
        Ok(position.saturating_add(taken))
    }

    fn end(&mut self, reason: Ended) -> Step {
        self.ended = Some(reason.clone());
        Step::Ended(reason)
    }
}

/// The loop calls the core only between an `advance` and the next `ready`, and it answers
/// `propose`'s own errors where it calls it. Any other error than a stop is a broken rule
/// inside the core (Raft design 7.1).
fn ended(error: Error) -> Ended {
    match error {
        Error::Stopped(reason) => Ended::Core(reason),
        other => Ended::Broken(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crabraft_core::{ENTRY_OVERHEAD, MAX_COMMAND_BYTES};
    use crabraft_storage::disk::{Disk, holding};

    /// Counts what leaves the node.
    #[derive(Default)]
    struct Sink(u32);

    impl Exit for Sink {
        fn send(&mut self, _: Message) {
            self.0 += 1;
        }

        fn answer(&mut self, _: RequestId, _: Answer) {
            self.0 += 1;
        }
    }

    /// Keeps the answers, by request.
    #[derive(Default)]
    struct Answers {
        requests: BTreeMap<RequestId, Answer>,
    }

    impl Exit for Answers {
        fn send(&mut self, _: Message) {}

        fn answer(&mut self, request: RequestId, answer: Answer) {
            self.requests.insert(request, answer);
        }
    }

    /// A node with a new log on a disk of its own.
    fn start_new(config: Config) -> Node<Disk> {
        let identity = Identity {
            cluster: 1,
            node: config.id,
            members: config.members.clone(),
        };
        let disk = holding(&identity, &[]).unwrap();
        let settings = LogSettings::new(u64::MAX, 1 << 20).unwrap();
        Node::start(disk, &identity, settings, config, 7).unwrap()
    }

    fn started() -> Node<Disk> {
        let config = Config {
            id: NodeId(1),
            members: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_ticks: 10,
            heartbeat_ticks: 1,
            stability_checks: false,
            max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
            max_batch_entries: 1024,
        };
        start_new(config)
    }

    /// A node whose core has a `Ready` that the loop does not know about.
    fn broken() -> Node<Disk> {
        let mut node = started();
        for _ in 0..20 {
            node.core.tick().unwrap();
        }
        assert!(node.core.ready().unwrap().is_some());
        node
    }

    fn expect_broken(mut node: Node<Disk>) {
        let end = Step::Ended(Ended::Broken(Error::ReadyOutstanding));
        let mut sink = Sink::default();
        assert_eq!(node.step(&mut sink), end);
        assert_eq!(node.step(&mut sink), end);
        assert_eq!(sink.0, 0);
    }

    /// A node of a one-node cluster.
    fn lone() -> Node<Disk> {
        let config = Config {
            id: NodeId(1),
            members: vec![NodeId(1)],
            election_ticks: 10,
            heartbeat_ticks: 1,
            stability_checks: false,
            max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
            max_batch_entries: 1024,
        };
        start_new(config)
    }

    #[test]
    fn a_broken_ready_ends_the_node() {
        expect_broken(broken());
    }

    #[test]
    fn a_broken_feed_ends_the_node_without_a_feed_step() {
        let heartbeat = Message {
            from: NodeId(2),
            to: NodeId(1),
            term: Term(1),
            body: crabraft_core::Body::VoteReply { granted: false },
        };
        let proposal = Input::Propose {
            request: RequestId(1),
            command: vec![1],
        };
        for input in [Input::Message(heartbeat), proposal] {
            let mut node = broken();
            node.enqueue(input);
            node.turn = Turn::Inputs(1);
            expect_broken(node);
        }
        let mut node = broken();
        node.tick();
        node.turn = Turn::Tick;
        expect_broken(node);
    }

    #[test]
    fn the_waiting_inputs_and_the_records_can_be_read() {
        let log_bytes = |node: &Node<Disk>| {
            let segment = node.files().read("segment-0000000000000001.wal");
            segment.unwrap().len()
        };
        let mut node = started();
        // A new log: the header and the created record.
        assert_eq!((node.queued(), log_bytes(&node)), (0, 252));
        node.enqueue(Input::Propose {
            request: RequestId(1),
            command: vec![1],
        });
        node.enqueue(Input::Propose {
            request: RequestId(2),
            command: vec![2],
        });
        assert_eq!(node.queued(), 2);
        // Long enough for an election, whose vote is a record.
        for _ in 0..20 {
            node.tick();
            while node.step(&mut Sink::default()) != Step::Idle {}
        }
        assert!(log_bytes(&node) > 252);
    }

    #[test]
    fn an_empty_queue_goes_on_to_the_tick() {
        let mut node = started();
        node.tick();
        node.turn = Turn::Inputs(1);
        assert_eq!(node.step(&mut Sink::default()), Step::Feed(Fed::Done));
    }

    /// Another entry applied at the index of a waiting write: the client is told *unknown*
    /// (Raft 11.4).
    #[test]
    fn another_entry_applied_at_the_index_tells_the_client_unknown() {
        let mut node = lone();
        let mut answers = Answers::default();
        // The lone node elects itself and commits its Noop.
        for _ in 0..20 {
            node.tick();
            while node.step(&mut answers) != Step::Idle {}
        }
        assert_eq!(node.status().role, Role::Leader);
        node.enqueue(Input::Propose {
            request: RequestId(1),
            command: vec![9],
        });
        loop {
            if matches!(node.step(&mut answers), Step::Feed(Fed::Done)) {
                break;
            }
        }
        // The write waits under the place `propose` gave it.
        let (index, _) = node.waiting.keys().next().copied().unwrap();
        // A write at the same index under a later term, as a replaced entry would be:
        // when the earlier entry applies, this client is told the outcome is unknown.
        node.waiting.insert((index, Term(9)), RequestId(2));
        while node.step(&mut answers) != Step::Idle {}
        let got = answers.requests;
        assert_eq!(got.get(&RequestId(1)), Some(&Answer::Applied));
        assert_eq!(got.get(&RequestId(2)), Some(&Answer::Unknown));
    }
}

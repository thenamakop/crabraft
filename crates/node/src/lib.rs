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
use crabraft_storage::{Body, MemLog, Process, Record, StorageError};

/// The log of a node that was never started.
#[must_use]
pub fn create() -> MemLog {
    MemLog::default()
}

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
    Storage(#[from] StorageError),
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
    Store,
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
    Storage(#[from] StorageError),
    #[error(transparent)]
    Config(#[from] ConfigError),
}

/// A node that did not start, and its log.
#[derive(Debug, thiserror::Error)]
#[error("the node did not start: {error}")]
pub struct StartFailed {
    pub error: StartError,
    pub log: MemLog,
}

/// The next part of the `Ready` that is in work.
#[derive(Clone, Copy, Debug)]
enum Stage {
    Store,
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
pub struct Node {
    log: MemLog,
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

impl Node {
    /// Recovers from the log and starts the core.
    ///
    /// # Errors
    /// If the log can't be synced or the configuration is invalid.
    pub fn start(mut log: MemLog, config: Config, seed: u64) -> Result<Self, StartFailed> {
        // A killed process can leave a written record that isn't synced. The core must not
        // rely on it before it is.
        if let Err(error) = log.sync() {
            return Err(StartFailed {
                error: error.into(),
                log,
            });
        }
        let restored = crabraft_storage::replay(log.records());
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
                log,
            }),
        }
    }

    #[must_use]
    pub fn into_log(self) -> MemLog {
        self.log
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
                        let first = if writes { Stage::Store } else { Stage::Send };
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

    /// The log as it is on disk, to read.
    #[must_use]
    pub fn disk(&self) -> &MemLog {
        &self.log
    }

    /// The operations of this start, where a simulator counts the messages and answers.
    pub fn process(&mut self) -> &mut Process {
        self.log.process()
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
            Stage::Store => match self.store(&ready) {
                Ok(()) => (Step::Store, Stage::Send),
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

    /// Writes one record and syncs it.
    fn store(&mut self, ready: &Ready) -> Result<(), StorageError> {
        let status = self.core.status();
        let unchanged = HardState {
            term: status.term,
            vote: status.vote,
        };
        let hard_state = ready.hard_state.unwrap_or(unchanged);
        let body = Body::Entries(ready.entries.clone());
        self.log.write(Record { hard_state, body })?;
        self.log.sync()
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

    fn started() -> Node {
        let config = Config {
            id: NodeId(1),
            members: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_ticks: 10,
            heartbeat_ticks: 1,
            stability_checks: false,
            max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
            max_batch_entries: 1024,
        };
        Node::start(create(), config, 7).unwrap()
    }

    /// A node whose core has a `Ready` that the loop does not know about.
    fn broken() -> Node {
        let mut node = started();
        for _ in 0..20 {
            node.core.tick().unwrap();
        }
        assert!(node.core.ready().unwrap().is_some());
        node
    }

    fn expect_broken(mut node: Node) {
        let end = Step::Ended(Ended::Broken(Error::ReadyOutstanding));
        let mut sink = Sink::default();
        assert_eq!(node.step(&mut sink), end);
        assert_eq!(node.step(&mut sink), end);
        assert_eq!(sink.0, 0);
    }

    /// A node of a one-node cluster.
    fn lone() -> Node {
        let config = Config {
            id: NodeId(1),
            members: vec![NodeId(1)],
            election_ticks: 10,
            heartbeat_ticks: 1,
            stability_checks: false,
            max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
            max_batch_entries: 1024,
        };
        Node::start(create(), config, 7).unwrap()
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
        let mut node = started();
        assert_eq!((node.queued(), node.disk().records().count()), (0, 0));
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
        assert!(node.disk().records().count() > 0);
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

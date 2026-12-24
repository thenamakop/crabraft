//! The order of work around the Raft core: write, sync, send, apply, answer, advance
//! (Raft design 7.3, Sim 3.1).

use std::collections::{BTreeMap, VecDeque};

use crabraft_core::{
    Config, ConfigError, Error, HardState, LogIndex, Message, NodeId, Ready, Reason, Role, Status,
    Stepped, StopReason, Term,
};
use crabraft_kv::TestMachine;
use crabraft_storage::{Body, MemLog, Record, StorageError};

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
                Turn::Inputs(left) => {
                    self.turn = Turn::Inputs(left - 1);
                    return self.feed_input(exit);
                }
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
                    Err(error) => return self.end(stop_reason(&error).into()),
                },
            }
        }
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

    fn feed_input(&mut self, exit: &mut impl Exit) -> Step {
        let input = self.queue.pop_front();
        let fed = match input.expect("the round counted the inputs that wait") {
            Input::Message(message) => match self.core.step(message) {
                Ok(Stepped::Done) => Fed::Done,
                Ok(Stepped::Ignored(reason)) => Fed::Ignored(reason),
                Err(error) => return self.stopped_by(&error),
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
                Err(error) => return self.stopped_by(&error),
            },
        };
        self.answer_unknown_if_not_leading(exit);
        Step::Feed(fed)
    }

    fn feed_tick(&mut self, exit: &mut impl Exit) -> Step {
        self.tick_due = false;
        if let Err(error) = self.core.tick() {
            return self.stopped_by(&error);
        }
        self.answer_unknown_if_not_leading(exit);
        Step::Feed(Fed::Done)
    }

    fn stopped_by(&mut self, error: &Error) -> Step {
        let reason = stop_reason(error);
        self.ended = Some(reason.into());
        Step::Feed(Fed::Stopped(reason))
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
                (Step::Apply, Stage::Apply(position + 1))
            }
            Stage::Answer => {
                for entry in &ready.committed {
                    if let Some(request) = self.waiting.remove(&(entry.index, entry.term)) {
                        exit.answer(request, Answer::Applied);
                    }
                }
                (Step::Answer, Stage::Advance)
            }
            Stage::Advance => {
                if let Err(error) = self.core.advance() {
                    return self.end(stop_reason(&error).into());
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

/// The loop feeds the core only between an `advance` and the next `ready`, and `propose`'s
/// other errors are answered where it is called. So the core has stopped.
fn stop_reason(error: &Error) -> StopReason {
    match error {
        Error::Stopped(reason) => *reason,
        other => unreachable!("{other} from a call that can only report a stop"),
    }
}

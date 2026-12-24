//! The order of work around the Raft core: write, sync, send, apply, answer, advance
//! (Raft design 7.3, Sim 3.1).

use crabraft_core::{Config, ConfigError, Error, HardState, Ready, Status, StopReason};
use crabraft_kv::TestMachine;
use crabraft_storage::{Body, MemLog, Record, StorageError};

/// The log of a node that was never started.
#[must_use]
pub fn create() -> MemLog {
    MemLog::default()
}

/// What the core answered to the input that was fed to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fed {
    Done,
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

#[derive(Debug)]
pub struct Node {
    log: MemLog,
    core: crabraft_core::Node,
    machine: TestMachine,
    tick_due: bool,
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

    /// Does one step of work and says which. A `Ready` in work is finished first.
    pub fn step(&mut self) -> Step {
        if let Some(reason) = &self.ended {
            return Step::Ended(reason.clone());
        }
        match self.work.take() {
            Some((ready, stage)) => self.work_on(ready, stage),
            None if self.tick_due => self.feed_tick(),
            None => self.take_ready(),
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

    fn feed_tick(&mut self) -> Step {
        self.tick_due = false;
        match self.core.tick() {
            Ok(()) => Step::Feed(Fed::Done),
            Err(error) => {
                let reason = stop_reason(&error);
                self.ended = Some(reason.into());
                Step::Feed(Fed::Stopped(reason))
            }
        }
    }

    fn take_ready(&mut self) -> Step {
        match self.core.ready() {
            Ok(None) => Step::Idle,
            Ok(Some(ready)) => {
                let writes = ready.hard_state.is_some() || !ready.entries.is_empty();
                let first = if writes { Stage::Store } else { Stage::Send };
                self.work_on(ready, first)
            }
            Err(error) => self.end(stop_reason(&error).into()),
        }
    }

    fn work_on(&mut self, ready: Ready, stage: Stage) -> Step {
        let (step, next) = match stage {
            Stage::Store => match self.store(&ready) {
                Ok(()) => (Step::Store, Stage::Send),
                // No retry: after a failed write or sync nothing is sent or applied.
                Err(error) => return self.end(error.into()),
            },
            Stage::Send => (Step::Send, Stage::Apply(0)),
            Stage::Apply(position) => {
                let Some(entry) = ready.committed.get(position) else {
                    return self.work_on(ready, Stage::Answer);
                };
                self.machine.apply(entry);
                (Step::Apply, Stage::Apply(position + 1))
            }
            Stage::Answer => (Step::Answer, Stage::Advance),
            Stage::Advance => {
                return match self.core.advance() {
                    Ok(()) => Step::Advance,
                    Err(error) => self.end(stop_reason(&error).into()),
                };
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

/// The loop feeds the core only between an `advance` and the next `ready`, so the one error
/// that can come back is that the core has stopped.
fn stop_reason(error: &Error) -> StopReason {
    match error {
        Error::Stopped(reason) => *reason,
        Error::ReadyOutstanding => unreachable!("an input while a Ready is in work"),
    }
}

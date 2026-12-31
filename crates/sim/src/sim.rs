//! The loop of the simulator: events in the order of virtual time, and the nodes they reach
//! (Sim 4.1, 4.2).

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crabraft_core::{
    Config, ENTRY_OVERHEAD, MAX_COMMAND_BYTES, Message, NodeId, Payload, Reason, Restored, Role,
    Status, Term,
};
use crabraft_node::{
    Answer, Ended, Exit, Fed, Input, Node, RequestId, StartError, StartFailed, Step,
};
use crabraft_storage::disk::{Disk, holding};
use crabraft_storage::{
    After, Body as Written, Cause, Crashed, Failed, Files, Identity, LogSettings, OpenError,
    Operation, Planned, Process, Record as Stored,
};

use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::Rng;

use crate::Outcome;
use crate::checks::{Checked, Checker, Property, Row, Violation};
use crate::counts::{self, Counts};
use crate::faults::{self, Faults, Link};
use crate::network::{Fate, Internal, Network};
use crate::record::Record;
use crate::rng::{below, core_seed, entry_stream};
use crate::schedule::{self, EndKind, Entry, Fault, Invalid, Second};
use crate::settings::{Refused, Settings, TICK};
use crate::trace::{self, Part, StartResult, Summary, Trace, Way};
use crate::view::{Shared, View};
use crate::watched::{Durable, WatchedDisk};

type SimNode = Node<WatchedDisk>;
type Started = Result<SimNode, StartFailed<WatchedDisk>>;

/// Reaching this number of queue events fails a run. Ten times the most that was seen in one.
pub const MAX_EVENTS: u64 = 111_050;
/// So does this number of events in the trace: one queue event can cause any number of steps.
/// Ten times the most that was seen in one run.
pub const MAX_TRACE_EVENTS: u64 = 312_270;

/// Which maximum of events a run reached.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Limit {
    #[error("queue events")]
    Queue,
    #[error("trace events")]
    Trace,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Failure {
    #[error(transparent)]
    Refused(#[from] Refused),
    #[error(transparent)]
    Internal(#[from] Internal),
    #[error(transparent)]
    Schedule(#[from] Invalid),
    #[error("the run reached the maximum of {1} {0}")]
    MaxEvents(Limit, u64),
    #[error("no common leader within {limit} units of the healed period")]
    NoLeader { limit: u64 },
    #[error(
        "the last command was not applied on every node within {limit} units of the healed period"
    )]
    NoProgress { limit: u64 },
    #[error("node {node} got a message that is {reason:?}")]
    BadMessage { node: u64, reason: Reason },
    #[error("node {node} ended: {reason}")]
    Ended { node: u64, reason: Ended },
    #[error("node {node} did not start: {error}")]
    Start { node: u64, error: String },
    /// A node used the disk, sent or answered after an injected error, or didn't end.
    #[error("node {node} went on after the error at operation {operation}, {after:?}")]
    WentOn {
        node: u64,
        operation: u64,
        after: After,
    },
    #[error("panic: {0}")]
    Panic(String),
    /// A check found a broken property.
    #[error("{violation}")]
    Violation {
        violation: Box<Violation>,
        time: u64,
        /// The start of the node.
        start: u64,
    },
}

/// A failure that a test puts into a run, to see that it is reported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Plant {
    Panic,
    /// One is added to the largest `u64`.
    Overflow,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sent {
    pub at: u64,
    pub message: Message,
    /// `None` if the message was cut, lost or held.
    pub arrival: Option<u64>,
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    /// The number of the message, whether this is another copy, and the message.
    Arrive(u64, bool, Message),
    Tick {
        node: NodeId,
        start: u64,
        /// The entry whose tick period this tick was scheduled with.
        rate: Option<u64>,
    },
    SyncOver {
        node: NodeId,
        start: u64,
    },
    /// The entry at this place of the schedule begins.
    EntryBegins(usize),
    /// The entry with this number ends.
    EntryEnds(u64),
    /// The node that an entry of the schedule has ended starts again.
    Restart {
        node: NodeId,
        entry: u64,
        /// The operation of the recovery at which the second end of the entry comes, and
        /// what happens at it.
        second: Option<(u64, Downfall)>,
    },
    /// A run gives one command to the node that leads.
    Command,
}

/// What an end of a process does when it comes.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Downfall {
    kind: EndKind,
    /// How much of the operation at the end is done (`part_of`).
    part: u64,
    /// The stream of the entry behind the two parts: the choices of its power failures, in
    /// the order of its ends.
    choices: Box<ChaCha8Rng>,
    /// The units up to the restart. `None` for a script, which starts its nodes itself.
    restart_after: Option<u64>,
    /// The second end that waits for the next recovery, and its part.
    second: Option<(Second, u64)>,
    /// This is the second end of its entry.
    is_second: bool,
}

impl Downfall {
    /// The second end, as what happens at it, and the operation of the recovery.
    fn second_end(self) -> Option<(u64, Self)> {
        let (second, part) = self.second?;
        let end = Self {
            kind: second.kind,
            part,
            second: None,
            is_second: true,
            ..self
        };
        Some((second.k, end))
    }
}

/// Tells the process at which operation it ends.
fn plan(process: &mut Process, k: u64, tag: u64, downfall: &Downfall) {
    let planned = Planned {
        tag,
        part: downfall.part,
    };
    match downfall.kind {
        EndKind::StorageError => process.plan_error(k, planned),
        EndKind::Killed | EndKind::PowerFailure => process.plan(k, planned),
    }
}

/// Whether a node went on after an injected error (Sim 8.5). Only its own end for it is
/// right, seen by the step that says so, and with nothing done behind the error.
fn went_on(node: NodeId, failed: &Failed, step: Option<&Step>) -> Option<Failure> {
    let ended = matches!(step, Some(Step::Ended(Ended::Storage(_))));
    (!ended || failed.after != After::default()).then_some(Failure::WentOn {
        node: node.0,
        operation: failed.operation,
        after: failed.after,
    })
}

/// Whether a start ended for the injected error: the recovery says that storage failed, and
/// it did nothing behind the error. Any other start that met one is judged by `went_on`.
fn ended_for_it(outcome: &Started, failed: &Failed) -> bool {
    let storage_failed = matches!(
        outcome,
        Err(stopped) if matches!(stopped.error, StartError::Open(OpenError::Failed(_)))
    );
    storage_failed && failed.after == After::default()
}

/// A message, or a copy of one, that a hold keeps back.
#[derive(Debug)]
struct Held {
    number: u64,
    message: Message,
    copy: bool,
    /// Only holds of *all* keep it back. An extra copy waits for every hold of its link.
    by_all: bool,
    /// From the release to the arrival.
    delay: u64,
}

#[derive(Debug)]
struct Slot {
    /// `None` while the node is down.
    node: Option<Box<SimNode>>,
    /// The disk of a node that is down.
    disk: Option<WatchedDisk>,
    /// A sync is running: messages and a due tick wait.
    busy: bool,
    /// Grows with every start. Events of an earlier start are ignored.
    start: u64,
    /// What waits in the node's queue, so that the trace can say what was fed.
    inbox: VecDeque<Input>,
    /// The storage error of this start is in the trace.
    told: bool,
    /// `Some` while the `Ready` in work raises the term, and `true` if it has parts left to
    /// store.
    raising: Option<bool>,
}

/// Keeps what leaves a node during one step.
#[derive(Default)]
struct Outbox {
    messages: Vec<Message>,
    answers: Vec<(RequestId, Answer)>,
}

impl Exit for Outbox {
    fn send(&mut self, message: Message) {
        self.messages.push(message);
    }

    fn answer(&mut self, request: RequestId, answer: Answer) {
        self.answers.push((request, answer));
    }
}

type Filter = Box<dyn Fn(&Message) -> bool>;

/// A cluster in virtual time.
pub struct Sim {
    pub max_events: u64,
    pub max_trace_events: u64,
    /// For a test: the units of the healed period within which the demand of the phase must
    /// be met. Without it, *L* counts.
    pub healed_limit: Option<u64>,
    /// *L*, from the beginning of the healed period on.
    limit: Option<u64>,
    /// The units that the demand of the healed period took, and the limit they count against.
    progress: Option<(u64, u64)>,
    seed: u64,
    settings: Settings,
    now: u64,
    handled: u64,
    next_number: u64,
    /// Waiting events, by time and then by the number they were created with.
    events: BTreeMap<(u64, u64), Event>,
    nodes: BTreeMap<NodeId, Slot>,
    network: Network,
    drops: Vec<Filter>,
    sent: Vec<Sent>,
    trace: Trace,
    planted: Option<(u64, Plant)>,
    checker: Checker,
    checked_at_end: Vec<Property>,
    schedule: Vec<Entry>,
    faults: Faults,
    /// In the order in which they were held.
    held: Vec<Held>,
    /// By the number of the entry, or of the crash of a script.
    downfalls: BTreeMap<u64, Downfall>,
    /// The number of the entry or crash that ended each node last, and whether it was its
    /// second end.
    ended_by: BTreeMap<NodeId, (u64, bool)>,
    /// A node that went on after an error and ended for another reason. It fails the run
    /// behind the checks of the event.
    verdict: Option<Failure>,
    /// The crashes and the requests of a script so far.
    script_crashes: u64,
    script_requests: u64,
    /// The number of the next command a run gives.
    commands: u64,
    /// The links that a script has cut, and those whose messages it keeps back.
    script_cuts: BTreeSet<Link>,
    script_holds: BTreeSet<Link>,
}

impl Sim {
    /// Creates the nodes and starts them. There are no faults: the schedule is empty.
    ///
    /// # Errors
    /// Refused settings, or a node that does not start.
    pub fn new(seed: u64, settings: Settings) -> Result<Self, Failure> {
        Self::with_core_seeds(seed, settings, |id| core_seed(seed, id))
    }

    /// Like `new`, with other seeds for the cores.
    ///
    /// # Errors
    /// Refused settings, or a node that does not start.
    pub fn with_core_seeds(
        seed: u64,
        settings: Settings,
        core_seeds: impl Fn(NodeId) -> u64,
    ) -> Result<Self, Failure> {
        Self::build(seed, settings, Vec::new(), core_seeds, Vec::new())
    }

    /// Like `new`, with the faults of a schedule.
    ///
    /// # Errors
    /// Refused settings, a schedule that isn't valid, or a node that does not start.
    pub fn with_schedule(
        seed: u64,
        settings: Settings,
        schedule: Vec<Entry>,
    ) -> Result<Self, Failure> {
        Self::build(
            seed,
            settings,
            schedule,
            |id| core_seed(seed, id),
            Vec::new(),
        )
    }

    fn build(
        seed: u64,
        settings: Settings,
        schedule: Vec<Entry>,
        core_seeds: impl Fn(NodeId) -> u64,
        records: Vec<Vec<Stored>>,
    ) -> Result<Self, Failure> {
        settings.check()?;
        schedule::check(&schedule, settings.nodes)?;
        let mut sim = Self {
            max_events: MAX_EVENTS,
            max_trace_events: MAX_TRACE_EVENTS,
            healed_limit: None,
            limit: None,
            progress: None,
            seed,
            now: 0,
            handled: 0,
            next_number: 0,
            events: BTreeMap::new(),
            nodes: BTreeMap::new(),
            network: Network::new(seed, settings.calm_delay),
            drops: Vec::new(),
            sent: Vec::new(),
            trace: Trace::default(),
            planted: None,
            checker: Checker::new((1..=settings.nodes).map(NodeId).collect()),
            checked_at_end: Vec::new(),
            schedule,
            faults: Faults::default(),
            held: Vec::new(),
            downfalls: BTreeMap::new(),
            ended_by: BTreeMap::new(),
            verdict: None,
            script_crashes: 0,
            script_requests: 0,
            commands: 0,
            script_cuts: BTreeSet::new(),
            script_holds: BTreeSet::new(),
            settings,
        };
        let begin = trace::Event::Begin {
            seed,
            settings: Box::new(sim.settings.clone()),
            schedule: sim.schedule.clone(),
        };
        sim.write(begin);
        let ids = (1..=sim.settings.nodes).map(NodeId);
        let mut records = records.into_iter();
        for (id, first_tick) in ids.zip(sim.settings.first_ticks.clone()) {
            // The create command is a process of its own, and no fault reaches it.
            let identity = sim.identity(id);
            let disk = holding(&identity, &records.next().unwrap_or_default())
                .expect("a new disk takes any node and its records");
            let slot = Slot {
                node: None,
                disk: Some(WatchedDisk::new(disk, identity)),
                busy: false,
                start: 0,
                inbox: VecDeque::new(),
                told: false,
                raising: None,
            };
            sim.nodes.insert(id, slot);
            sim.start_node(id, core_seeds(id), (first_tick, None), None)?;
        }
        sim.write(trace::Event::Part { part: Part::Faulty });
        for place in 0..sim.schedule.len() {
            sim.push(sim.schedule[place].at, Event::EntryBegins(place));
        }
        Ok(sim)
    }

    #[must_use]
    pub fn now(&self) -> u64 {
        self.now
    }

    /// The status of a node that is up.
    #[must_use]
    pub fn status(&self, node: NodeId) -> Option<Status> {
        Some(self.nodes.get(&node)?.node.as_ref()?.status())
    }

    /// The leader of the highest term among the nodes that are up.
    #[must_use]
    pub fn leader(&self) -> Option<NodeId> {
        self.nodes
            .keys()
            .filter_map(|&id| self.status(id))
            .filter(|status| status.role == Role::Leader)
            .max_by_key(|status| status.term)
            .map(|status| status.id)
    }

    #[must_use]
    pub fn sent(&self) -> &[Sent] {
        &self.sent
    }

    /// The queue events the run has handled so far.
    #[must_use]
    pub fn queue_events(&self) -> u64 {
        self.handled
    }

    /// Every event so far.
    #[must_use]
    pub fn trace(&self) -> &Trace {
        &self.trace
    }

    #[must_use]
    pub fn seed(&self) -> u64 {
        self.seed
    }

    #[must_use]
    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    /// The faults that are planned.
    #[must_use]
    pub fn schedule(&self) -> &[Entry] {
        &self.schedule
    }

    /// What the checks saw of a node last.
    #[must_use]
    pub fn view(&self, node: NodeId) -> Option<&View> {
        self.checker.view(node)
    }

    /// The record of the run.
    #[must_use]
    pub fn record(&self) -> &Record {
        self.checker.record()
    }

    /// What a start of this node would find now, also what is written and not synced.
    #[must_use]
    pub fn found(&self, node: NodeId) -> Option<Restored> {
        self.watched(node)?.found().ok()
    }

    /// What a power failure would certainly leave of this node.
    #[must_use]
    pub fn durable(&self, node: NodeId) -> Option<Restored> {
        self.watched(node)?.durable().ok()
    }

    /// The disk of a node, also while the node is down.
    #[must_use]
    pub fn disk(&self, node: NodeId) -> Option<&Disk> {
        Some(self.watched(node)?.disk())
    }

    fn watched(&self, node: NodeId) -> Option<&WatchedDisk> {
        let slot = self.nodes.get(&node)?;
        slot.disk
            .as_ref()
            .or_else(|| Some(slot.node.as_ref()?.files()))
    }

    fn identity(&self, node: NodeId) -> Identity {
        Identity {
            cluster: 1,
            node,
            members: (1..=self.settings.nodes).map(NodeId).collect(),
        }
    }

    /// Starts a node that is down. The seed of its core comes from the crash that ended it
    /// last. Its first tick comes one period later. Says which checks ran at the start.
    ///
    /// # Errors
    /// The node is not down, does not start, or a check fails.
    pub fn start_again(&mut self, node: NodeId) -> Result<Vec<Property>, Failure> {
        let ran = self.start_node(node, self.seed_after(node), self.period(node), None)?;
        self.work(node)?;
        Ok(ran)
    }

    /// Schedules the commands of a run: one every 5,000 units, up to the end of the faulty
    /// period. Only runs from a seed take this; scripts do not.
    pub fn seed_commands(&mut self) {
        let until = self.settings.faulty_ticks * TICK;
        for at in (5_000..=until).step_by(5_000) {
            self.push(at, Event::Command);
        }
    }

    /// *L* of this run in units (Sim 8.3). `None` before the healed period.
    #[must_use]
    pub fn limit(&self) -> Option<u64> {
        self.limit
    }

    /// How many units of the healed period the demand took, and the limit of this run.
    /// `None` until it is met.
    #[must_use]
    pub fn progress(&self) -> Option<(u64, u64)> {
        self.progress
    }

    /// What really happened so far (Sim 8.4): the counts of the trace and those of the record.
    #[must_use]
    pub fn counts(&self) -> Counts {
        let mut counts = counts::counts(&self.trace);
        counts.extend(self.checker.counts());
        for disk in self.nodes.keys().filter_map(|&id| self.watched(id)) {
            for (name, count) in disk.tally().counts() {
                *counts.entry(name).or_default() += count;
            }
        }
        counts
    }

    /// The checks that ran at the end of the run.
    #[must_use]
    pub fn checked_at_end(&self) -> &[Property] {
        &self.checked_at_end
    }

    /// Makes the run fail while it handles its event number `at`, counted from 1.
    pub fn plant(&mut self, at: u64, plant: Plant) {
        self.planted = Some((at, plant));
    }

    /// The whole run: the faulty period, the healed period and the end (Sim 8.1).
    ///
    /// # Errors
    /// Why the run failed.
    pub fn play(&mut self) -> Result<Outcome, Failure> {
        let outcome = self.parts();
        self.finish(outcome.is_ok());
        outcome
    }

    fn parts(&mut self) -> Result<Outcome, Failure> {
        let healed = self.settings.faulty_ticks * TICK;
        let leader_elected = self.run_until(healed, |sim| sim.leader().is_some())?;
        self.run_until(healed, |_| false)?;
        self.now = healed;
        self.begin_healed()?;
        let formula = self.progress_limit();
        self.limit = Some(formula);
        self.demand_progress(healed, self.healed_limit.unwrap_or(formula))?;
        self.write(trace::Event::Part { part: Part::End });
        self.check_all()?;
        Ok(Outcome { leader_elected })
    }

    /// The demand of the healed period (Sim 8.3): a last command is applied on every node
    /// within the limit. A leader of another id or term than the one that got it gets a new
    /// one. Without a leader the run waits.
    fn demand_progress(&mut self, healed: u64, limit: u64) -> Result<(), Failure> {
        // The leader and term that got the last command, and the number of its request.
        let mut given: Option<((NodeId, Term), u64)> = None;
        let led = Cell::new(false);
        loop {
            let asked = given.map(|(leader, _)| leader);
            let other = |leader: (NodeId, Term)| asked != Some(leader);
            if let Some(leader) = self.leader_and_term().filter(|&leader| other(leader)) {
                given = Some((leader, self.give_command(leader.0)?));
            }
            let asked = given.map(|(leader, _)| leader);
            let applied =
                |sim: &Self| given.is_some_and(|(_, request)| sim.applied_everywhere(request));
            // Only moments after the beginning count, so a limit of 0 always fails.
            let done = |sim: &Self| {
                if sim.now <= healed {
                    return false;
                }
                if !led.get() && sim.common_leader() {
                    led.set(true);
                }
                applied(sim)
                    || sim
                        .leader_and_term()
                        .is_some_and(|leader| asked != Some(leader))
            };
            if !self.run_until(healed + limit, done)? {
                return Err(if led.get() {
                    Failure::NoProgress { limit }
                } else {
                    Failure::NoLeader { limit }
                });
            }
            if applied(self) {
                self.progress = Some((self.now - healed, limit));
                return Ok(());
            }
        }
    }

    fn leader_and_term(&self) -> Option<(NodeId, Term)> {
        let status = self.status(self.leader()?)?;
        Some((status.id, status.term))
    }

    /// Whether the state machine of every node has applied the command of this request.
    fn applied_everywhere(&self, request: u64) -> bool {
        let command = request.to_le_bytes();
        self.nodes.values().all(|slot| {
            slot.node.as_deref().is_some_and(|node| {
                let applied = node.state().applied();
                node.log().entries().iter().rev().any(|entry| {
                    entry.index <= applied
                        && matches!(&entry.payload, Payload::Command(one) if one[..] == command)
                })
            })
        })
    }

    /// Gives a node the next command of the run, which is the number of its request as eight
    /// bytes. Gives back that number.
    fn give_command(&mut self, leader: NodeId) -> Result<u64, Failure> {
        let request = RequestId(self.commands);
        self.commands += 1;
        let command = request.0.to_le_bytes().to_vec();
        if self.give(leader, Input::Propose { request, command }) {
            self.held_back(leader);
            self.work(leader)?;
        }
        Ok(request.0)
    }

    /// *L* of Sim 8.3 in units, from the logs as they are now. *X*, the time of a snapshot
    /// transfer, is 0 before Phase 8.
    fn progress_limit(&self) -> u64 {
        let settings = &self.settings;
        // *R*: one round trip with its two syncs.
        let round_trip = (2 * settings.calm_delay + 2 * settings.sync_time).div_ceil(TICK) + 1;
        let nodes = || self.nodes.values().filter_map(|slot| slot.node.as_deref());
        let entries = nodes().flat_map(|node| node.log().entries());
        let terms: BTreeSet<Term> = entries.map(|entry| entry.term).collect();
        let last = nodes().map(|node| node.log().last_index().0).max();
        let applied = nodes().map(|node| node.state().applied().0).min();
        let behind = last.unwrap_or(0).saturating_sub(applied.unwrap_or(0));
        let batches = behind.div_ceil(settings.max_batch_entries);
        let ticks = 20 * settings.election_ticks
            + settings.nodes * settings.client_wait_ticks
            + 2 * (settings.heartbeat_ticks + round_trip)
            + round_trip * (terms.len() as u64 + batches + 3);
        ticks * TICK
    }

    /// One node leads, and all others follow it in the same term.
    fn common_leader(&self) -> bool {
        let leader = self.leader().and_then(|id| self.status(id));
        leader.is_some_and(|leader| {
            self.nodes.keys().all(|&id| {
                self.status(id).is_some_and(|node| {
                    let follows = node.role == Role::Follower && node.leader == Some(leader.id);
                    node.id == leader.id || (follows && node.term == leader.term)
                })
            })
        })
    }

    /// The healed period begins: every entry ends, and what a fault has changed is normal
    /// again (Sim 8.3).
    fn begin_healed(&mut self) -> Result<(), Failure> {
        self.write(trace::Event::Part { part: Part::Healed });
        self.script_cuts.clear();
        self.script_holds.clear();
        let mut over: BTreeSet<u64> = self.faults.end_all().into_iter().collect();
        for node in self
            .nodes
            .values_mut()
            .filter_map(|slot| slot.node.as_mut())
        {
            for crash in node.files_mut().process().drop_plans() {
                let downfall = self.downfalls.remove(&crash);
                // A crash of a script is no entry of the schedule.
                if downfall.is_some_and(|downfall| downfall.restart_after.is_some()) {
                    over.insert(crash);
                }
            }
        }
        // What waits comes after one normal period or sync at the latest.
        let tick = self.now + TICK;
        let sync = self.now + self.settings.sync_time;
        for ((at, number), event) in std::mem::take(&mut self.events) {
            let (at, event) = match event {
                Event::EntryBegins(_) | Event::EntryEnds(_) => continue,
                Event::Restart { entry, .. } => {
                    over.insert(entry);
                    continue;
                }
                Event::Tick { node, start, .. } if at > tick => {
                    let rate = None;
                    (tick, Event::Tick { node, start, rate })
                }
                Event::SyncOver { .. } if at > sync => (sync, event),
                event => (at, event),
            };
            self.events.insert((at, number), event);
        }
        for entry in over {
            self.write(trace::Event::EntryEnds { entry });
        }
        self.release_held();
        // Paused nodes work, then the nodes that are down start.
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        ids.iter().try_for_each(|&id| self.work(id))?;
        for id in ids {
            if self.status(id).is_none() {
                self.start_again(id)?;
            }
        }
        Ok(())
    }

    /// Writes the last event of the run.
    fn finish(&mut self, passed: bool) {
        let events = self.trace.events().len() as u64;
        self.write(trace::Event::End { passed, events });
    }

    fn write(&mut self, event: trace::Event) {
        self.trace.push(self.now, event);
    }

    /// Loses the next message that matches. It keeps its place on the link, so that no other
    /// message gets another fate.
    pub fn drop_next(&mut self, matches: impl Fn(&Message) -> bool + 'static) {
        self.drops.push(Box::new(matches));
    }

    /// Ends the process of a node at its `k`-th operation from now on, 0 is at once. A node
    /// that is down is not touched. Crashes of a script are numbered from 0 in the order of
    /// the calls, and the number chooses the stream for what chance decides.
    pub fn crash(&mut self, node: NodeId, power: bool, k: u64) {
        let number = self.script_crashes;
        self.script_crashes += 1;
        let kind = if power {
            EndKind::PowerFailure
        } else {
            EndKind::Killed
        };
        self.plan_fault(node, number, k, kind, None, None);
    }

    /// Gives a node a command of a client, as a script does, and lets it work. A node that
    /// is down loses it.
    ///
    /// # Errors
    /// Why the run failed.
    pub fn propose(&mut self, node: NodeId, command: Vec<u8>) -> Result<RequestId, Failure> {
        let request = RequestId(self.script_requests);
        self.script_requests += 1;
        if self.give(node, Input::Propose { request, command }) {
            self.held_back(node);
            self.work(node)?;
        }
        Ok(request)
    }

    /// Starts from logs that hold these records, one list for each node in the order of the
    /// ids. For scripts.
    ///
    /// # Errors
    /// Refused settings, or a node that does not start.
    pub fn with_records(
        seed: u64,
        settings: Settings,
        records: Vec<Vec<Stored>>,
    ) -> Result<Self, Failure> {
        Self::build(
            seed,
            settings,
            Vec::new(),
            |id| core_seed(seed, id),
            records,
        )
    }

    /// From now on no message travels from `from` to `to`. A script's own cut.
    pub fn cut(&mut self, from: NodeId, to: NodeId) {
        self.script_cuts.insert((from, to));
    }

    /// Ends every cut of the script.
    pub fn heal(&mut self) {
        self.script_cuts.clear();
    }

    /// Keeps back what `from` sends to `to` from now on, until `release`.
    pub fn hold(&mut self, from: NodeId, to: NodeId) {
        self.script_holds.insert((from, to));
    }

    /// Sends on what the script's hold of this link has kept back.
    pub fn release(&mut self, from: NodeId, to: NodeId) {
        self.script_holds.remove(&(from, to));
        self.release_held();
    }

    /// Puts a message into the network, as a script does. No node has sent it, so it is
    /// not checked.
    ///
    /// # Errors
    /// Why the run failed.
    pub fn inject(&mut self, message: Message) -> Result<(), Failure> {
        self.send(message)
    }

    /// Puts an input into the queue of a node that is up. Says whether it is up.
    fn give(&mut self, id: NodeId, input: Input) -> bool {
        let slot = self.nodes.get_mut(&id);
        let queued = slot.and_then(|slot| {
            slot.node.as_mut()?.enqueue(input.clone());
            slot.inbox.push_back(input);
            Some(())
        });
        queued.is_some()
    }

    fn plan_fault(
        &mut self,
        id: NodeId,
        number: u64,
        k: u64,
        kind: EndKind,
        restart_after: Option<u64>,
        second: Option<Second>,
    ) {
        let (_, _, mut choices) = entry_stream(self.seed, number);
        let part = choices.next_u64();
        // Drawn with or without a second end, so that the choices never move.
        let second_part = choices.next_u64();
        let downfall = Downfall {
            kind,
            part,
            choices: Box::new(choices),
            restart_after,
            second: second.map(|second| (second, second_part)),
            is_second: false,
        };
        self.downfalls.insert(number, downfall.clone());
        let Some((node, _)) = self.up(id, None) else {
            return;
        };
        if k == 0 {
            self.end_process(id, number, None);
        } else {
            plan(node.files_mut().process(), k, number, &downfall);
        }
    }

    /// The process of a node that is up ends, because of the entry or crash `number`.
    fn end_process(&mut self, id: NodeId, number: u64, operation: Option<(u64, Operation)>) {
        if !self.downfalls.contains_key(&number) {
            return;
        }
        let running = self.nodes.get_mut(&id).and_then(|slot| slot.node.take());
        let Some(mut running) = running else {
            return;
        };
        // An end for another reason than an error: a node that had one has gone on.
        let failed = self.of_an_entry(running.files_mut().process().failed());
        let failed = failed.filter(|failed| failed.tag != number);
        if let Some(verdict) = failed.and_then(|failed| went_on(id, &failed, None)) {
            self.verdict.get_or_insert(verdict);
        }
        let writing = running.files().writing();
        let writing = writing.filter(|writing| !writing.synced);
        self.checker
            .ended(id, writing.map(|writing| &writing.record));
        self.end_disk(id, number, operation, running.into_files());
    }

    /// What becomes of the disk of a process that ends, and when its node starts again.
    fn end_disk(
        &mut self,
        id: NodeId,
        number: u64,
        operation: Option<(u64, Operation)>,
        mut disk: WatchedDisk,
    ) {
        let Some(slot) = self.nodes.get_mut(&id) else {
            return;
        };
        let Some(mut downfall) = self.downfalls.remove(&number) else {
            slot.disk = Some(disk);
            return;
        };
        match downfall.kind {
            EndKind::PowerFailure => {
                disk.power_failure(&mut |n| below(&mut downfall.choices, n));
            }
            EndKind::Killed | EndKind::StorageError => disk.disk_mut().kill(),
        }
        disk.ended();
        let files = left_on(disk.disk());
        let crashed = downfall.kind != EndKind::StorageError;
        if crashed && slot.raising == Some(true) {
            disk.ended_between_parts();
        }
        slot.disk = Some(disk);
        slot.busy = false;
        slot.raising = None;
        slot.inbox.clear();
        let start = slot.start;
        if crashed {
            self.write(trace::Event::Crash {
                node: id,
                start,
                entry: number,
                operation,
                power: downfall.kind == EndKind::PowerFailure,
                second: downfall.is_second,
                files,
            });
        }
        self.ended_by.insert(id, (number, downfall.is_second));
        if let Some(after) = downfall.restart_after {
            self.mark(number);
            let restart = Event::Restart {
                node: id,
                entry: number,
                second: downfall.second_end(),
            };
            self.push(self.now + after, restart);
        }
    }

    /// The error of this process, if an entry of the schedule asked for it.
    fn of_an_entry(&self, failed: Option<Failed>) -> Option<Failed> {
        failed.filter(|failed| {
            let downfall = self.downfalls.get(&failed.tag);
            downfall.is_some_and(|downfall| downfall.kind == EndKind::StorageError)
        })
    }

    /// Writes the storage error of this start, once.
    fn tell(&mut self, id: NodeId, failed: Failed) {
        let Some(slot) = self.nodes.get_mut(&id) else {
            return;
        };
        if std::mem::replace(&mut slot.told, true) {
            return;
        }
        let start = slot.start;
        let downfall = self.downfalls.get(&failed.tag);
        let second = downfall.is_some_and(|downfall| downfall.is_second);
        self.write(trace::Event::StorageError {
            node: id,
            start,
            entry: failed.tag,
            second,
            operation: (failed.operation, failed.kind),
        });
        self.mark(failed.tag);
    }

    /// The seed of the core at the next start: that of the end that ended the node last.
    fn seed_after(&self, node: NodeId) -> u64 {
        let (ended_by, second) = self.ended_by.get(&node).copied().unwrap_or_default();
        let (first, after_the_second, _) = entry_stream(self.seed, ended_by);
        if second { after_the_second } else { first }
    }

    /// Starts the node whose disk lies in its slot. Its first tick comes `delay` units later,
    /// scheduled with the period of the entry `rate`. `second` is the second end of an entry:
    /// its number, the operation of the recovery, and what happens at it. If the recovery
    /// ends the node, it stays down and no check of a start runs.
    fn start_node(
        &mut self,
        id: NodeId,
        core_seed: u64,
        (delay, rate): (u64, Option<u64>),
        second: Option<(u64, u64, Downfall)>,
    ) -> Result<Vec<Property>, Failure> {
        let refused = |error: String| Failure::Start { node: id.0, error };
        let config = self.config(id);
        let settings = &self.settings;
        let settings = LogSettings::new(settings.segment_bytes, settings.record_bytes)
            .map_err(|error| refused(error.to_string()))?;
        let identity = self.identity(id);
        let slot = self
            .nodes
            .get_mut(&id)
            .ok_or_else(|| refused("there is no such node".to_owned()))?;
        let mut disk = slot
            .disk
            .take()
            .ok_or_else(|| refused("it is not down".to_owned()))?;
        disk.begin_start();
        // Before the attempt: a start that fails has a number too.
        slot.start += 1;
        slot.told = false;
        slot.raising = None;
        let start = slot.start;
        if let Some((entry, k, downfall)) = second {
            plan(disk.process(), k, entry, &downfall);
            self.downfalls.insert(entry, downfall);
        }
        let mut outcome = Node::start(disk, &identity, settings, config, core_seed);
        let disk = match &mut outcome {
            Ok(node) => node.files_mut(),
            Err(failed) => &mut failed.files,
        };
        disk.end_start();
        let mut synced = disk.take_synced();
        let Some(outcome) = self.disturbed_start(id, start, outcome, &synced)? else {
            return Ok(Vec::new());
        };
        let mut node = match outcome {
            Ok(node) => node,
            Err(stopped) => {
                if let StartError::Open(OpenError::Refused(refusal)) = &stopped.error {
                    let result = StartResult::Refused(number_of(refusal.reason.code()));
                    self.write(trace::Event::Start {
                        node: id,
                        start,
                        result,
                    });
                }
                if let Some(slot) = self.nodes.get_mut(&id) {
                    slot.disk = Some(stopped.files);
                }
                self.judge_start(id, start, &synced)?;
                return Err(refused(stopped.error.to_string()));
            }
        };
        // A second end that the recovery had too few operations for is dropped.
        for entry in node.files_mut().process().drop_plans() {
            self.downfalls.remove(&entry);
        }
        synced.push(node.files().durable());
        let result = StartResult::Started(summary(&node));
        let event = self.trace.events().len() as u64;
        self.write(trace::Event::Start {
            node: id,
            start,
            result,
        });
        let checked = self.checker.synced(id, &synced, Row::Start, event);
        self.judged(checked, start)?;
        let durable = durable_of(node.files().durable());
        let view = View::of(&node, durable, None);
        if let Some(slot) = self.nodes.get_mut(&id) {
            slot.node = Some(Box::new(node));
        }
        let checked = self.checker.started(view, event);
        let ran = self.judged(checked, start)?;
        let tick = Event::Tick {
            node: id,
            start,
            rate,
        };
        self.push(self.now + delay, tick);
        Ok(ran)
    }

    fn config(&self, id: NodeId) -> Config {
        let nodes = (1..).map(NodeId).zip(&self.settings.switch);
        let switch = nodes.into_iter().any(|(node, &on)| on && node == id);
        Config {
            id,
            members: (1..=self.settings.nodes).map(NodeId).collect(),
            election_ticks: self.settings.election_ticks,
            heartbeat_ticks: self.settings.heartbeat_ticks,
            stability_checks: switch,
            max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
            max_batch_entries: self.settings.max_batch_entries,
        }
    }

    /// What a crash or an injected error inside `Node::start` does, looked at before the
    /// result is used (Sim 8.5). `None` if it has ended the node.
    fn disturbed_start(
        &mut self,
        id: NodeId,
        start: u64,
        mut outcome: Started,
        synced: &[Durable],
    ) -> Result<Option<Started>, Failure> {
        let disk = match &mut outcome {
            Ok(node) => node.files_mut(),
            Err(stopped) => &mut stopped.files,
        };
        let crashed = disk.process().crashed();
        let failed = disk.process().failed();
        // A crash wins, whatever the start has returned: a deletion at which the process ends
        // is only reported, and `Ok` comes from a process that is dead.
        if let Some(crashed) = crashed {
            self.judge_start(id, start, synced)?;
            let files = match outcome {
                Ok(node) => node.into_files(),
                Err(stopped) => stopped.files,
            };
            let operation = Some((crashed.operation, crashed.kind));
            self.end_disk(id, crashed.tag, operation, files);
            return Ok(None);
        }
        let Some(failed) = self.of_an_entry(failed) else {
            return Ok(Some(outcome));
        };
        match outcome {
            Err(stopped) if ended_for_it(&outcome, &failed) => {
                self.judge_start(id, start, synced)?;
                self.tell(id, failed);
                self.write(trace::Event::Start {
                    node: id,
                    start,
                    result: StartResult::StorageError,
                });
                self.end_disk(id, failed.tag, None, stopped.files);
                Ok(None)
            }
            // A deletion of a file that isn't needed: the node may go on (rule K2), and the
            // entry is over.
            Ok(mut node) if failed.kind == Operation::Delete && a_deletion_was_reported(&node) => {
                node.files_mut().process().take_failed();
                self.tell(id, failed);
                // The node goes on, so a later error of this start is written too.
                if let Some(slot) = self.nodes.get_mut(&id) {
                    slot.told = false;
                }
                self.downfalls.remove(&failed.tag);
                Ok(Some(Ok(node)))
            }
            outcome => went_on(id, &failed, None).map_or(Ok(Some(outcome)), Err),
        }
    }

    /// What was synced before a start ended, and what waited since the node ended last.
    fn judge_start(&mut self, id: NodeId, start: u64, synced: &[Durable]) -> Result<(), Failure> {
        let event = self.trace.events().len() as u64;
        let checked = self.checker.synced(id, synced, Row::Start, event);
        self.judged(checked, start).map(drop)
    }

    /// The units to the next tick of a node, and the entry that chose them if they aren't
    /// the normal ones.
    fn period(&self, id: NodeId) -> (u64, Option<u64>) {
        match self.faults.tick_period(id) {
            Some((entry, period)) => (period, (period != TICK).then_some(entry)),
            None => (TICK, None),
        }
    }

    /// A broken property ends the run.
    fn judged(&self, checked: Checked, start: u64) -> Result<Vec<Property>, Failure> {
        checked.map_err(|violation| Failure::Violation {
            violation,
            time: self.now,
            start,
        })
    }

    /// Everything once more against the record, at the end of a run.
    fn check_all(&mut self) -> Result<(), Failure> {
        // `durable(n)` once more for every node, from the disk as it is now.
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            let Some(disk) = self.watched(id) else {
                continue;
            };
            match disk.durable() {
                Ok(durable) => {
                    // A node that is up has seen every sync, so a full reading finds what was
                    // carried from one to the next (Sim 7.5).
                    if self.status(id).is_some()
                        && let Some(view) = self.checker.view(id)
                    {
                        let carried = "what was carried differs from a full reading";
                        assert_eq!(*view.durable, durable, "{carried}, node {}", id.0);
                    }
                    self.checker.recalculated(id, durable.into());
                }
                Err(refusal) => {
                    let event = self.trace.events().len() as u64;
                    let checked = self.checker.synced(id, &[Err(refusal)], Row::End, event);
                    // The row of the end has no start of a node.
                    self.judged(checked, 0)?;
                }
            }
        }
        let event = self.trace.events().len() as u64;
        // The row of the end has no start of a node.
        self.checked_at_end = self.judged(self.checker.at_end(event), 0)?;
        // A node that is still up after an error has gone on, if nothing said so before.
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            let node = self.up(id, None);
            let failed = node.and_then(|(node, _)| node.files_mut().process().failed());
            let failed = self.of_an_entry(failed);
            if let Some(verdict) = failed.and_then(|failed| went_on(id, &failed, None)) {
                self.verdict.get_or_insert(verdict);
            }
        }
        self.verdict.take().map_or(Ok(()), Err)
    }

    /// Handles events up to the time `deadline`, until `done` holds. Says whether it did.
    ///
    /// # Errors
    /// Why the run failed.
    pub fn run_until(
        &mut self,
        deadline: u64,
        done: impl Fn(&Self) -> bool,
    ) -> Result<bool, Failure> {
        while let Some(next) = self.events.first_entry() {
            let (at, _) = *next.key();
            if at > deadline {
                break;
            }
            let event = next.remove();
            self.now = at;
            self.handled += 1;
            if self.handled >= self.max_events {
                return Err(Failure::MaxEvents(Limit::Queue, self.max_events));
            }
            self.go_off();
            self.handle(event)?;
            if let Some(verdict) = self.verdict.take() {
                return Err(verdict);
            }
            if done(self) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Fails on purpose, if a test has asked for it at this event.
    fn go_off(&self) {
        match self.planted {
            Some((at, Plant::Panic)) if at == self.handled => panic!("planted panic"),
            Some((at, Plant::Overflow)) if at == self.handled => {
                // The build must check this, whatever it optimizes.
                std::hint::black_box(std::hint::black_box(u64::MAX) + 1);
            }
            _ => {}
        }
    }

    fn push(&mut self, at: u64, event: Event) {
        self.events.insert((at, self.next_number), event);
        self.next_number += 1;
    }

    /// The node and its slot, if it is up in this start.
    fn up(&mut self, id: NodeId, start: Option<u64>) -> Option<(&mut SimNode, &mut bool)> {
        let slot = self.nodes.get_mut(&id)?;
        if start.is_some_and(|start| start != slot.start) {
            return None;
        }
        Some((slot.node.as_deref_mut()?, &mut slot.busy))
    }

    fn handle(&mut self, event: Event) -> Result<(), Failure> {
        match event {
            Event::Arrive(number, copy, message) => {
                let id = message.to;
                // A node that is down loses the message. One that has restarted gets it.
                let queued = self.give(id, Input::Message(message));
                self.write(trace::Event::Arrive {
                    number,
                    copy,
                    queued,
                });
                if queued {
                    self.held_back(id);
                }
                self.work(id)
            }
            Event::Tick {
                node: id,
                start,
                rate,
            } => {
                let Some((node, _)) = self.up(id, Some(start)) else {
                    return Ok(());
                };
                node.tick();
                if let Some(entry) = rate {
                    self.mark(entry);
                }
                self.held_back(id);
                let (delay, rate) = self.period(id);
                let next = Event::Tick {
                    node: id,
                    start,
                    rate,
                };
                self.push(self.now + delay, next);
                self.work(id)
            }
            Event::SyncOver { node: id, start } => {
                let Some((_, busy)) = self.up(id, Some(start)) else {
                    return Ok(());
                };
                *busy = false;
                self.held_back(id);
                self.work(id)
            }
            Event::EntryBegins(place) => {
                self.entry_begins(place);
                Ok(())
            }
            Event::EntryEnds(number) => self.entry_ends(number),
            Event::Restart {
                node,
                entry,
                second,
            } => {
                // A script may have started it already.
                if self.status(node).is_some() {
                    return Ok(());
                }
                // An entry with a second end is over only behind the recovery that it left
                // alone.
                let disturbed = second.is_some();
                if !disturbed {
                    self.write(trace::Event::EntryEnds { entry });
                }
                let waits = second.map(|(k, downfall)| (entry, k, downfall));
                self.start_node(node, self.seed_after(node), self.period(node), waits)?;
                if disturbed && self.status(node).is_some() {
                    self.write(trace::Event::EntryEnds { entry });
                }
                self.work(node)
            }
            // Without a leader nothing happens and no number is used.
            Event::Command => match self.leader() {
                Some(leader) => self.give_command(leader).map(drop),
                None => Ok(()),
            },
        }
    }

    fn entry_begins(&mut self, place: usize) {
        let entry = &self.schedule[place];
        let (number, duration) = (entry.number, entry.fault.duration());
        let (node, active) = faults::resolve(&entry.fault, self.leader());
        let end = match entry.fault {
            Fault::Crash {
                power,
                k,
                restart_after,
                second,
                ..
            } => {
                let kind = if power {
                    EndKind::PowerFailure
                } else {
                    EndKind::Killed
                };
                Some((kind, k, restart_after, second))
            }
            Fault::StorageError {
                k,
                restart_after,
                second,
                ..
            } => Some((EndKind::StorageError, k, restart_after, second)),
            _ => None,
        };
        self.write(trace::Event::EntryBegins {
            entry: number,
            node,
        });
        if let Some((active, duration)) = active.zip(duration) {
            self.faults.begin(number, active);
            self.push(self.now + duration, Event::EntryEnds(number));
        }
        if let Some((node, (kind, k, restart_after, second))) = node.zip(end) {
            self.plan_fault(node, number, k, kind, Some(restart_after), second);
        }
    }

    fn entry_ends(&mut self, number: u64) -> Result<(), Failure> {
        self.faults.end(number);
        self.write(trace::Event::EntryEnds { entry: number });
        self.release_held();
        // A node whose pause has ended has waiting work. The others have nothing to do.
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        ids.into_iter().try_for_each(|id| self.work(id))
    }

    /// Sends on what no hold keeps back any more, in the order in which it was held.
    fn release_held(&mut self) {
        for held in std::mem::take(&mut self.held) {
            let link = (held.message.from, held.message.to);
            let waits = self.faults.hold(link, true).is_some()
                || self.script_holds.contains(&link)
                || (!held.by_all && self.faults.hold(link, false).is_some());
            if waits {
                self.held.push(held);
            } else {
                let arrive = Event::Arrive(held.number, held.copy, held.message);
                self.push(self.now + held.delay, arrive);
            }
        }
    }

    /// Writes the first effect of an entry, once.
    fn mark(&mut self, entry: u64) {
        if self.faults.first_effect(entry) {
            self.write(trace::Event::FirstEffect { entry });
        }
    }

    /// Something has reached a node. If a pause holds it, it waits.
    fn held_back(&mut self, id: NodeId) {
        if let Some(entry) = self.faults.paused(id) {
            self.mark(entry);
        }
    }

    /// Steps a node until it has nothing to do or starts a sync.
    fn work(&mut self, id: NodeId) -> Result<(), Failure> {
        loop {
            let events = self.trace.events().len() as u64;
            let limit = self.max_trace_events;
            let paused = self.faults.paused(id).is_some();
            let Some((node, busy)) = self.up(id, None) else {
                return Ok(());
            };
            if *busy || paused {
                return Ok(());
            }
            if events >= limit {
                return Err(Failure::MaxEvents(Limit::Trace, limit));
            }
            let mut outbox = Outbox::default();
            let waiting = node.queued();
            let step = node.step(&mut outbox);
            let fed_input = node.queued() < waiting;
            let synced = node.files_mut().take_synced();
            // What leaves is counted in the order of leaving. After a crash nothing leaves.
            let process = node.files_mut().process();
            outbox
                .messages
                .retain(|_| process.operate(Operation::Message).done());
            outbox
                .answers
                .retain(|_| process.operate(Operation::Answer).done());
            let crashed = process.crashed();
            let failed = process.failed();
            if let Some(crashed) = crashed {
                return self.crashed_step(id, outbox, crashed, (&synced, failed));
            }
            // A `Ready` that takes several records waits for one sync.
            *busy = step == Step::Store { first: true };
            let failed = self.of_an_entry(failed);
            let slot = self.nodes.get_mut(&id).expect("it was just stepped");
            let start = slot.start;
            let input = fed_input.then(|| slot.inbox.pop_front()).flatten();
            let node = slot.node.as_deref().expect("it was just stepped");
            let before = self.checker.view(id).map(|view| view.durable.term);
            let raising = raising(node, &step, before, slot.raising);
            let event = step_event(node, id, start, &step, input);
            // Only a sync changes what is durable.
            let durable = match (synced.last(), self.checker.view(id)) {
                (Some(Ok(synced)), _) => synced.clone().into(),
                // A refusal is a violation, below. The view keeps what was durable before.
                (_, Some(before)) => before.durable.clone(),
                (_, None) => durable_of(node.files().durable()),
            };
            let view = View::of(node, durable, self.checker.view(id));
            slot.raising = raising;
            // Judged behind the checks of the step, so that they name a record that isn't
            // durable first. A node that stores goes on to at most the parts of one `Ready`.
            let verdict = failed.and_then(|failed| went_on(id, &failed, Some(&step)));
            let ended = matches!(step, Step::Ended(_)) && verdict.is_none();
            let ended = failed.filter(|_| ended);
            if let Some(failed) = failed {
                self.tell(id, failed);
            }
            if let Some(event) = event {
                self.write(event);
            }
            for (request, answer) in outbox.answers {
                self.answered(id, request, answer);
            }
            let number = (self.trace.events().len() as u64).saturating_sub(1);
            let checked = self.checker.synced(id, &synced, Row::Store, number);
            self.judged(checked, start)?;
            let checked = self.check_step(view, &step, number);
            self.judged(checked, start)?;
            // The checks come first, so that they name a broken property before this.
            if let Step::Feed(Fed::Ignored(reason @ (Reason::Malformed | Reason::Impossible))) =
                step
            {
                return Err(Failure::BadMessage { node: id.0, reason });
            }
            for message in outbox.messages {
                self.leave(start, message)?;
            }
            if let Some(verdict) = verdict
                && !matches!(step, Step::Store { .. })
            {
                return Err(verdict);
            }
            if let Some(failed) = ended {
                self.end_process(id, failed.tag, None);
                return Ok(());
            }
            match step {
                Step::Store { first: true } => {
                    let normal = self.settings.sync_time;
                    let slow_disk = self.faults.sync_time(id);
                    let time = slow_disk.map_or(normal, |(_, time)| time);
                    if let Some((entry, _)) = slow_disk.filter(|&(_, time)| time != normal) {
                        self.mark(entry);
                    }
                    self.push(self.now + time, Event::SyncOver { node: id, start });
                }
                Step::Idle => return Ok(()),
                Step::Ended(reason) => return Err(Failure::Ended { node: id.0, reason }),
                _ => {}
            }
        }
    }

    fn answered(&mut self, node: NodeId, request: RequestId, answer: Answer) {
        self.write(trace::Event::Answer {
            node,
            // Before sessions there is no client.
            client: 0,
            request,
            answer,
        });
    }

    /// The checks of the row of this step (Sim 9.2).
    fn check_step(&mut self, view: View, step: &Step, event: u64) -> Checked {
        match step {
            Step::Feed(_) => self.checker.fed(view, event),
            Step::Store { .. } => self.checker.stored(view, event),
            Step::Advance => self.checker.advanced(view, event),
            Step::Apply => self.checker.apply(view, event),
            _ => {
                self.checker.observed(view);
                Ok(Vec::new())
            }
        }
    }

    /// A message leaves a node: it is checked, and then it enters the network.
    fn leave(&mut self, start: u64, message: Message) -> Result<(), Failure> {
        let number = self.trace.events().len() as u64;
        let checked = self.checker.before_send(&message, number);
        self.judged(checked, start)?;
        self.send(message)
    }

    /// The step in which a process ended: what left before the crash counts, and nothing
    /// else of the step does (Sim 7.4).
    fn crashed_step(
        &mut self,
        id: NodeId,
        outbox: Outbox,
        crashed: Crashed,
        (synced, failed): (&[Durable], Option<Failed>),
    ) -> Result<(), Failure> {
        if let Some(failed) = self.of_an_entry(failed) {
            self.tell(id, failed);
        }
        // What was synced before the crash in this step.
        let event = self.trace.events().len() as u64;
        let checked = self.checker.synced(id, synced, Row::Store, event);
        let start = self.nodes.get(&id).map_or(0, |slot| slot.start);
        self.judged(checked, start)?;
        for message in outbox.messages {
            self.leave(start, message)?;
        }
        for (request, answer) in outbox.answers {
            self.answered(id, request, answer);
        }
        self.end_process(id, crashed.tag, Some((crashed.operation, crashed.kind)));
        Ok(())
    }

    /// The way of a message (Sim 5.1): cut, then its fate, then a hold.
    fn send(&mut self, message: Message) -> Result<(), Failure> {
        let link = (message.from, message.to);
        let (weather_entry, weather) = self.faults.weather(link).unzip();
        // It takes its place on the link, also if it is cut.
        let fate = self.network.send(link.0, link.1, self.now, weather)?;
        let number = self.sent.len() as u64;
        // The entries that have an effect on this message.
        let mut effects = self.faults.cutting(link);
        let (mut way, mut arrival, mut copy_arrival) = (Way::Cut, None, None);
        if effects.is_empty() && !self.script_cuts.contains(&link) {
            let dropped = self.drops.iter().position(|matches| matches(&message));
            if let Some(filter) = dropped {
                drop(self.drops.remove(filter));
                way = Way::Lost;
            } else if fate.lost {
                way = Way::Lost;
                effects.extend(weather_entry);
            } else if let hold = self.faults.hold(link, true)
                && (hold.is_some() || self.script_holds.contains(&link))
            {
                way = Way::Held;
                effects.extend(hold);
                self.hold_back(number, &message, fate);
                effects.extend(weather_entry.filter(|_| fate.copy.is_some()));
            } else {
                way = Way::OnItsWay;
                arrival = Some(self.now + fate.delay);
                copy_arrival = fate.copy.map(|delay| self.now + delay);
                let times = [(arrival, false), (copy_arrival, true)];
                for (at, copy) in times.into_iter().filter_map(|(at, copy)| Some((at?, copy))) {
                    self.push(at, Event::Arrive(number, copy, message.clone()));
                }
                let changed = fate.copy.is_some() || fate.delay > self.settings.calm_delay;
                effects.extend(weather_entry.filter(|_| changed));
                if let Some(hold) = self.faults.hold(link, false) {
                    effects.push(hold);
                    self.held.push(Held {
                        number,
                        message: message.clone(),
                        copy: true,
                        by_all: false,
                        delay: self.network.calm(fate.draws.held_delay),
                    });
                }
            }
        }
        self.write(trace::Event::Send {
            number,
            message: message.clone(),
            way,
            arrival,
            copy_arrival,
        });
        for entry in effects {
            self.mark(entry);
        }
        self.sent.push(Sent {
            at: self.now,
            message,
            arrival,
        });
        Ok(())
    }

    /// A hold of *all* keeps the message back, and its second copy if it is doubled. Both
    /// travel in calm weather once they are released.
    fn hold_back(&mut self, number: u64, message: &Message, fate: Fate) {
        let copy = fate.copy.map(|_| (true, fate.draws.copy_delay));
        for (copy, draw) in [Some((false, fate.draws.held_delay)), copy]
            .into_iter()
            .flatten()
        {
            self.held.push(Held {
                number,
                message: message.clone(),
                copy,
                by_all: true,
                delay: self.network.calm(draw),
            });
        }
    }
}

/// `Some` if the `Ready` whose step this was raises the term, and `true` if it has parts left
/// to store. `before` is what was durable until now, `so_far` what its first part gave.
fn raising(
    node: &SimNode,
    step: &Step,
    before: Option<Term>,
    so_far: Option<bool>,
) -> Option<bool> {
    let Step::Store { first } = *step else {
        return None;
    };
    let writing = node.files().writing()?;
    let term = writing.record.hard_state.term;
    let raises = if first {
        before.is_some_and(|before| term > before)
    } else {
        so_far.is_some()
    };
    let last = match &writing.record.body {
        Written::Entries(entries) => entries.last(),
        Written::Snapshot { .. } => None,
    };
    raises.then(|| last.is_some_and(|last| node.log().last_index() > last.index))
}

/// The files that the end of a process has left, for the trace.
fn left_on(disk: &Disk) -> Vec<trace::Left> {
    let listed = disk.list().unwrap_or_default().into_iter();
    listed
        .map(|file| {
            let content = disk.read(&file.name).unwrap_or_default();
            trace::left(file.name, &content)
        })
        .collect()
}

/// Whether the start could not delete a file that it doesn't need.
fn a_deletion_was_reported(node: &SimNode) -> bool {
    let deletion = |cause: &Cause| matches!(cause, Cause::Operation(Operation::Delete, _));
    node.reported().iter().any(|failed| deletion(&failed.cause))
}

/// The number of a refusal in the trace, from its code such as `F8`.
fn number_of(code: &str) -> u8 {
    code.trim_start_matches('F').parse().unwrap_or(0)
}

/// What recovery finds on a disk whose node ran until now.
fn durable_of(durable: Durable) -> Shared<Restored> {
    durable
        .expect("recovery refuses what the node wrote")
        .into()
}

fn summary(node: &SimNode) -> Summary {
    let status = node.status();
    Summary {
        role: status.role,
        term: status.term,
        vote: status.vote,
        commit: status.commit,
        applied: status.applied,
        persisted: status.persisted,
        last: node.log().last_index(),
    }
}

/// What the trace says about one step. `None` for the steps whose messages or answers are
/// the events.
fn step_event(
    node: &SimNode,
    id: NodeId,
    start: u64,
    step: &Step,
    input: Option<Input>,
) -> Option<trace::Event> {
    let event = match step {
        Step::Feed(result) => trace::Event::Feed {
            node: id,
            input,
            result: *result,
            summary: summary(node),
        },
        Step::Store { .. } => {
            let written = node.files().writing()?;
            trace::Event::Store {
                node: id,
                segment: written.segment,
                sequence: written.number,
                record: written.record.clone(),
            }
        }
        Step::Apply => {
            let index = node.state().applied();
            trace::Event::Apply {
                node: id,
                index,
                term: node.log().term_at(index)?,
                checksum: node.state().checksum(),
            }
        }
        Step::Advance => trace::Event::Advance {
            node: id,
            summary: summary(node),
        },
        Step::Ended(reason) => trace::Event::Ended {
            node: id,
            start,
            exit_code: match reason {
                Ended::Storage(_) => 21,
                Ended::Core(_) | Ended::Broken(_) => 22,
            },
        },
        Step::Send | Step::Answer | Step::Idle => return None,
    };
    Some(event)
}

#[cfg(test)]
mod tests {
    use crabraft_core::{Body, HardState, LogIndex, Round, Term};
    use crabraft_storage::{Body as Stored, Files, Planned, Record, format};

    use super::*;
    use crate::record::Origin;
    use crate::rng::PLACES;
    use crate::sweep::{Env, sweep_with};

    fn cluster(nodes: u64) -> Sim {
        Sim::new(7, Settings::script(nodes)).unwrap()
    }

    fn vote_request() -> Message {
        Message {
            from: NodeId(2),
            to: NodeId(1),
            term: Term(5),
            body: Body::RequestVote {
                last_index: LogIndex(0),
                last_term: Term(0),
            },
        }
    }

    const NODE: NodeId = NodeId(1);
    const TICK_OF_NODE: Event = Event::Tick {
        node: NODE,
        start: 1,
        rate: None,
    };
    const SYNC_OVER: Event = Event::SyncOver {
        node: NODE,
        start: 1,
    };

    #[test]
    fn events_at_one_time_come_in_the_order_of_their_numbers() {
        let mut sim = cluster(1);
        sim.events.clear();
        let tick = |node| Event::Tick {
            node: NodeId(node),
            start: 1,
            rate: None,
        };
        for node in [3, 1, 2] {
            sim.push(500, tick(node));
        }
        sim.push(400, SYNC_OVER);
        let order: Vec<Event> = std::iter::from_fn(|| sim.events.pop_first())
            .map(|(_, event)| event)
            .collect();
        assert_eq!(order, [SYNC_OVER, tick(3), tick(1), tick(2)]);
    }

    #[test]
    fn a_store_makes_the_node_busy_for_the_sync_time() {
        let mut sim = cluster(3);
        sim.events.clear();
        sim.handle(Event::Arrive(0, false, vote_request())).unwrap();
        assert_eq!(sim.sent(), [], "nothing leaves before the sync is over");
        let waiting: Vec<_> = sim
            .events
            .iter()
            .map(|(key, event)| (key.0, event))
            .collect();
        assert_eq!(waiting, [(250, &SYNC_OVER)]);
        sim.handle(SYNC_OVER).unwrap();
        assert_eq!(sim.sent().len(), 1);
    }

    #[test]
    fn a_busy_node_keeps_messages_and_one_tick() {
        let mut sim = cluster(3);
        sim.handle(Event::Arrive(0, false, vote_request())).unwrap();
        let second = Message {
            term: Term(6),
            ..vote_request()
        };
        sim.handle(Event::Arrive(1, false, second)).unwrap();
        sim.handle(TICK_OF_NODE).unwrap();
        sim.handle(TICK_OF_NODE).unwrap();
        let status = sim.status(NODE).unwrap();
        assert_eq!((status.term, status.elapsed), (Term(5), 0));
        sim.handle(SYNC_OVER).unwrap();
        let status = sim.status(NODE).unwrap();
        assert_eq!((status.term, status.elapsed), (Term(6), 1));
    }

    #[test]
    fn a_node_that_is_down_loses_messages_and_ticks() {
        let mut sim = cluster(3);
        assert!(sim.status(NODE).is_some(), "it is up first");
        sim.crash(NODE, false, 0);
        let waiting = sim.events.len();
        sim.handle(Event::Arrive(0, false, vote_request())).unwrap();
        sim.handle(TICK_OF_NODE).unwrap();
        assert_eq!(sim.status(NODE), None);
        assert_eq!(sim.sent(), []);
        assert_eq!(sim.events.len(), waiting, "its ticks have ended");
    }

    #[test]
    fn a_maximum_of_ten_events_fails_the_run() {
        let mut sim = cluster(3);
        sim.max_events = 10;
        let result = sim.run_until(u64::MAX, |_| false);
        assert_eq!(result, Err(Failure::MaxEvents(Limit::Queue, 10)));
        assert_eq!(sim.handled, 10, "the tenth event is one too many");
    }

    #[test]
    fn a_trace_limit_stops_the_steps_of_one_event() {
        let mut sim = cluster(3);
        sim.events.clear();
        sim.push(0, Event::Arrive(0, false, vote_request()));
        // Room for the arrival and for one step, but not for the second.
        let limit = sim.trace().events().len() as u64 + 2;
        sim.max_trace_events = limit;
        let result = sim.run_until(u64::MAX, |_| false);
        assert_eq!(result, Err(Failure::MaxEvents(Limit::Trace, limit)));
        assert_eq!(
            sim.handled, 1,
            "one queue event, so the other limit is far away"
        );
        assert_eq!(sim.trace().events().len() as u64, limit);
    }

    #[test]
    fn the_last_place_is_full_then_the_run_fails() {
        let mut sim = cluster(3);
        sim.network.places.insert((NODE, NodeId(2)), (0, PLACES));
        sim.handle(Event::Arrive(0, false, vote_request())).unwrap();
        let full = Internal::PlacesFull {
            from: 1,
            to: 2,
            time: 0,
        };
        assert_eq!(sim.handle(SYNC_OVER), Err(Failure::Internal(full)));
    }

    fn name(event: &trace::Event) -> String {
        let text = format!("{event:?}");
        text.split([' ', '(']).next().unwrap_or_default().to_owned()
    }

    #[test]
    fn the_events_of_a_vote_are_these() {
        let mut sim = cluster(3);
        sim.handle(Event::Arrive(0, false, vote_request())).unwrap();
        sim.handle(SYNC_OVER).unwrap();
        let events = sim.trace().events();
        let names: Vec<String> = events.iter().map(|traced| name(&traced.event)).collect();
        let expected = [
            "Begin", "Start", "Start", "Start", "Part", "Arrive", "Feed", "Store", "Send",
            "Advance",
        ];
        assert_eq!(names, expected);
        let trace::Event::Feed { input, summary, .. } = &events[6].event else {
            panic!("{:?}", events[6]);
        };
        assert_eq!(*input, Some(Input::Message(vote_request())));
        assert_eq!(summary.term, Term(5));
        let trace::Event::Store {
            segment, sequence, ..
        } = events[7].event
        else {
            panic!("{:?}", events[7]);
        };
        // Behind the header and the created record.
        assert_eq!((segment, sequence), (1, 3));
    }

    #[test]
    fn a_broken_feed_writes_event_15_and_no_event_6() {
        let mut sim = cluster(3);
        let node = sim.up(NODE, None).unwrap().0;
        let step = Step::Ended(Ended::Broken(crabraft_core::Error::ReadyOutstanding));
        let input = Some(Input::Message(vote_request()));
        let ended = trace::Event::Ended {
            node: NODE,
            start: 1,
            exit_code: 22,
        };
        assert_eq!(step_event(node, NODE, 1, &step, input), Some(ended));
    }

    /// A calm cluster after its election: the leader, another node and the leader's term.
    fn led() -> (Sim, NodeId, NodeId, Term) {
        let mut sim = cluster(3);
        sim.run_until(40 * TICK, |_| false).unwrap();
        let leader = sim.leader().unwrap();
        let other = [NodeId(1), NodeId(2)][usize::from(leader == NodeId(1))];
        let term = sim.status(leader).unwrap().term;
        (sim, leader, other, term)
    }

    fn broken(result: Result<(), Failure>) -> Property {
        match result {
            Err(Failure::Violation { violation, .. }) => violation.property,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_second_leader_in_the_record_is_found_at_the_end() {
        let (mut sim, _, other, term) = led();
        let origin = Origin {
            node: other,
            event: 0,
        };
        sim.checker.record_mut().leaders.insert(term, origin);
        assert_eq!(broken(sim.check_all()), Property::ElectionSafety);
    }

    /// The core stops, and a property is broken by the same input.
    #[test]
    fn the_report_names_the_property_before_the_stop() {
        let (mut sim, leader, other, term) = led();
        let origin = Origin {
            node: other,
            event: 0,
        };
        sim.checker.record_mut().leaders.insert(term, origin);
        let append = Message {
            from: other,
            to: leader,
            term,
            body: Body::AppendEntries {
                prev_index: LogIndex(0),
                prev_term: Term(0),
                entries: Vec::new(),
                commit: LogIndex(0),
                round: Round(1),
            },
        };
        let result = sim.handle(Event::Arrive(0, false, append));
        assert_eq!(broken(result), Property::ElectionSafety);
    }

    #[test]
    fn an_error_of_the_disk_that_nobody_injected_fails_the_run() {
        let mut sim = cluster(3);
        sim.crash(NODE, false, 0);
        sim.start_again(NODE).unwrap();
        let (node, _) = sim.up(NODE, None).unwrap();
        // The next operation on a file fails, and no entry of the schedule asked for it.
        let planned = Planned { tag: 0, part: 0 };
        node.files_mut().process().plan_error(1, planned);
        let failure = sim.run_until(40 * TICK, |_| false).unwrap_err();
        assert!(
            matches!(
                failure,
                Failure::Ended {
                    node: 1,
                    reason: Ended::Storage(_)
                }
            ),
            "{failure}"
        );
    }

    /// Not the number of the first crash of a script.
    const ENTRY: u64 = 100;

    /// An end that a test plans by hand, with nothing of its operation done.
    fn end(kind: EndKind, is_second: bool) -> Downfall {
        Downfall {
            kind,
            part: 0,
            choices: Box::new(entry_stream(7, ENTRY).2),
            restart_after: None,
            second: None,
            is_second,
        }
    }

    /// A leader whose disk has failed once, for an entry of the schedule, and which used a
    /// file again. A node that does this has gone on (Sim 8.5).
    fn gone_on() -> (Sim, NodeId) {
        let (mut sim, leader, _, _) = led();
        sim.downfalls
            .insert(ENTRY, end(EndKind::StorageError, false));
        let (node, _) = sim.up(leader, None).unwrap();
        let process = node.files_mut().process();
        let planned = Planned {
            tag: ENTRY,
            part: 0,
        };
        process.plan_error(1, planned);
        for operation in [Operation::Write, Operation::Sync] {
            let _ = process.operate(operation);
        }
        (sim, leader)
    }

    fn assert_gone_on(result: &Result<(), Failure>, leader: NodeId) {
        assert!(
            matches!(result, Err(Failure::WentOn { node, .. }) if *node == leader.0),
            "{result:?}"
        );
    }

    /// Self-test 2: the verdict comes behind the first step that doesn't store, when the node
    /// ends for another reason, or at the end of the run.
    #[test]
    fn a_node_that_goes_on_after_an_error_fails_the_run() {
        let (mut sim, leader) = gone_on();
        let ran = sim.run_until(sim.now + 10 * TICK, |_| false).map(drop);
        assert_gone_on(&ran, leader);
    }

    #[test]
    fn a_node_that_went_on_and_then_crashed_fails_the_run() {
        let (mut sim, leader) = gone_on();
        sim.crash(leader, false, 0);
        let ran = sim.run_until(sim.now + 10 * TICK, |_| false).map(drop);
        assert_gone_on(&ran, leader);
    }

    #[test]
    fn a_node_that_went_on_is_found_at_the_end_of_a_run() {
        let (mut sim, leader) = gone_on();
        assert_gone_on(&sim.check_all(), leader);
    }

    /// A node that is down, with a file on its disk that a start deletes.
    fn down_with_an_unused_file() -> (Sim, NodeId) {
        let (mut sim, leader, _, _) = led();
        sim.crash(leader, false, 0);
        let slot = sim.nodes.get_mut(&leader).unwrap();
        let disk = slot.disk.as_mut().unwrap().disk_mut();
        let name = "snapshot-0000000000000001.snap";
        disk.create(name).unwrap();
        disk.sync(name).unwrap();
        disk.sync_folder().unwrap();
        (sim, leader)
    }

    /// Starts the node with an end of this kind at operation `k` of its recovery. Gives the
    /// event of the trace that says at which operation it came, if it came.
    fn start_with_an_end(sim: &mut Sim, node: NodeId, kind: EndKind, k: u64) -> Option<Operation> {
        let from = sim.trace().events().len();
        let seed = sim.seed_after(node);
        let waits = Some((ENTRY, k, end(kind, true)));
        sim.start_node(node, seed, sim.period(node), waits).unwrap();
        let mut events = sim.trace().events()[from..].iter();
        events.find_map(|traced| match traced.event {
            trace::Event::StorageError { operation, .. } => Some(operation.1),
            trace::Event::Crash { operation, .. } => Some(operation?.1),
            _ => None,
        })
    }

    /// Rule K2: a node goes on when it can't delete a file that it doesn't need. A process
    /// that ends at that deletion is dead, although its start returns a node.
    #[test]
    fn a_failed_deletion_does_not_end_the_node() {
        for kind in [EndKind::StorageError, EndKind::Killed] {
            let deletion = (1..30).find_map(|k| {
                let (mut sim, node) = down_with_an_unused_file();
                let operation = start_with_an_end(&mut sim, node, kind, k);
                (operation == Some(Operation::Delete)).then_some((sim, node))
            });
            let (mut sim, node) = deletion.expect("a start deletes the file");
            let up = sim.status(node).is_some();
            assert_eq!(up, kind == EndKind::StorageError, "{kind:?}");
            assert!(sim.downfalls.is_empty(), "the entry is over");
            if up {
                // A later error of the same start is in the trace too.
                let from = sim.trace().events().len();
                sim.downfalls
                    .insert(ENTRY + 1, end(EndKind::StorageError, false));
                let (running, _) = sim.up(node, None).unwrap();
                let planned = Planned {
                    tag: ENTRY + 1,
                    part: 0,
                };
                running.files_mut().process().plan_error(1, planned);
                sim.run_until(sim.now + 40 * TICK, |_| false).unwrap();
                let told = sim.trace().events()[from..]
                    .iter()
                    .filter(|traced| matches!(traced.event, trace::Event::StorageError { .. }))
                    .count();
                assert_eq!(told, 1, "the second error of the start");
            }
            sim.run_until(sim.now + 10 * TICK, |_| false).unwrap();
            sim.check_all().unwrap();
        }
    }

    #[test]
    fn a_changed_byte_is_found_when_the_process_ends_and_told_at_its_next_start() {
        for second in [None, Some(EndKind::Killed), Some(EndKind::StorageError)] {
            let (mut sim, leader, _, _) = led();
            let (node, _) = sim.up(leader, None).unwrap();
            let name = "segment-0000000000000001.wal";
            let before = node.files().disk().read(name).unwrap();
            change_a_byte(node.files_mut().disk_mut());
            sim.crash(leader, false, 0);
            // The byte is as before, so the start itself finds nothing.
            let slot = sim.nodes.get_mut(&leader).unwrap();
            let disk = slot.disk.as_mut().unwrap().disk_mut();
            disk.write(name, 0, &before).unwrap();
            disk.sync(name).unwrap();
            let result = match second {
                None => sim.start_again(leader).map(drop),
                Some(kind) => {
                    let seed = sim.seed_after(leader);
                    let waits = Some((ENTRY, 2, end(kind, true)));
                    let period = sim.period(leader);
                    sim.start_node(leader, seed, period, waits).map(drop)
                }
            };
            assert_eq!(broken(result), Property::Recoverable, "{second:?}");
        }
    }

    /// With a segment for each record, one step makes several syncs. A crash later in that
    /// step doesn't take back what they made durable, and it is judged in that step.
    #[test]
    fn a_result_of_a_crashed_step_is_judged() {
        let mut settings = Settings::script(3);
        settings.segment_bytes = 1;
        let mut sim = Sim::new(7, settings).unwrap();
        sim.run_until(40 * TICK, |_| false).unwrap();
        let leader = sim.leader().unwrap();
        let (node, _) = sim.up(leader, None).unwrap();
        change_a_byte(node.files_mut().disk_mut());
        // The write of the link, behind the syncs of the new segment and of the folder.
        sim.crash(leader, false, 5);
        let proposed = sim.propose(leader, vec![1]).map(drop);
        let ran = proposed.and_then(|()| sim.run_until(sim.now + 10 * TICK, |_| false).map(drop));
        assert_eq!(broken(ran), Property::Recoverable);
        let (node, _) = sim.up(leader, None).expect("its end is not over yet");
        let crashed = node.files_mut().process().crashed().expect("it crashed");
        assert_eq!(crashed.kind, Operation::Write);
    }

    #[test]
    fn a_second_vote_that_is_only_on_disk_is_found_at_the_end() {
        let (mut sim, _, _, term) = led();
        let voter = (1..=3)
            .map(NodeId)
            .find(|&id| Some(id) != sim.leader() && sim.record().vote(id, term).is_some())
            .unwrap();
        sim.crash(voter, false, 0);
        // A second vote behind the first is a contradiction, which recovery refuses. So the
        // node gets another disk: the same entries, and only the run knows the first vote.
        let entries = sim.found(voter).unwrap().entries;
        let hard_state = HardState {
            term,
            vote: Some(voter),
        };
        let body = Stored::Entries(entries);
        let identity = sim.identity(voter);
        let disk = holding(&identity, &[Record { hard_state, body }]).unwrap();
        let slot = sim.nodes.get_mut(&voter).unwrap();
        slot.disk = Some(WatchedDisk::new(disk, identity));
        assert_eq!(broken(sim.check_all()), Property::OneVotePerTerm);
    }

    /// Sim 7.5: at every crash the whole log is read. A sync that was done and never
    /// returned shows there, before a start repairs the log.
    #[test]
    fn a_crash_reads_the_whole_log() {
        let (mut sim, leader, _, _) = led();
        sim.crash(leader, false, 0);
        let slot = sim.nodes.get_mut(&leader).unwrap();
        assert_eq!(slot.disk.as_mut().unwrap().take_synced().len(), 1);
    }

    #[test]
    #[should_panic(expected = "differs from a full reading")]
    fn a_durable_state_that_was_carried_wrong_is_found_at_the_end() {
        let (mut sim, leader, _, _) = led();
        sim.checker.recalculated(leader, Restored::default().into());
        let _ = sim.check_all();
    }

    /// Changes a byte of the first record behind the new log, which later records follow. In
    /// the last record it would be a torn tail, which a start cuts off.
    fn change_a_byte(disk: &mut Disk) {
        let name = "segment-0000000000000001.wal";
        let bytes = disk.read(name).unwrap();
        // A byte of the term of the record.
        let at = 252 + 34;
        let first = format::frame_of(&bytes[252..], 252, 1, None).unwrap();
        assert!(
            252 + first.len < bytes.len() as u64,
            "it is the last record"
        );
        disk.write(name, at as u64, &[bytes[at] ^ 2]).unwrap();
        disk.sync(name).unwrap();
    }

    #[test]
    fn a_refusal_while_the_node_runs_is_a_violation() {
        let (mut sim, leader, _, _) = led();
        let (node, _) = sim.up(leader, None).unwrap();
        change_a_byte(node.files_mut().disk_mut());
        let proposed = sim.propose(leader, vec![1]).map(drop);
        let ran = proposed.and_then(|()| sim.run_until(sim.now + 10 * TICK, |_| false).map(drop));
        assert_eq!(broken(ran), Property::Recoverable);
    }

    /// The rule has two halves: a node that ends for the error has gone on too, if it did
    /// anything between the error and its end (Sim 8.5).
    #[test]
    fn a_node_that_ends_late_after_an_error_has_gone_on() {
        let (mut sim, leader) = gone_on();
        let (node, _) = sim.up(leader, None).unwrap();
        let mut failed = node.files_mut().process().failed().unwrap();
        let step = Step::Ended(Ended::Storage(storage_error()));
        failed.after = After::default();
        assert!(went_on(leader, &failed, Some(&step)).is_none());
        for after in after_each_alone() {
            failed.after = after;
            let verdict = went_on(leader, &failed, Some(&step));
            assert!(verdict.is_some(), "{after:?}");
        }
    }

    /// The same two halves for a start, which has no steps.
    #[test]
    fn a_start_that_did_something_after_an_error_has_not_ended_for_it() {
        let (mut sim, leader) = gone_on();
        let (node, _) = sim.up(leader, None).unwrap();
        let mut failed = node.files_mut().process().failed().unwrap();
        let identity = sim.identity(leader);
        let disk = holding(&identity, &[]).unwrap();
        let outcome: Started = Err(StartFailed {
            error: StartError::Open(OpenError::Failed(storage_error())),
            files: WatchedDisk::new(disk, identity),
        });
        failed.after = After::default();
        assert!(ended_for_it(&outcome, &failed));
        for after in after_each_alone() {
            failed.after = after;
            assert!(!ended_for_it(&outcome, &failed), "{after:?}");
        }
    }

    fn storage_error() -> crabraft_storage::StorageFailed {
        crabraft_storage::StorageFailed {
            file: String::new(),
            cause: crabraft_storage::Cause::DoesNotFit,
        }
    }

    /// Each of the three things that a node can do after an error, alone.
    fn after_each_alone() -> [After; 3] {
        [0, 1, 2].map(|number| After {
            files: number == 0,
            messages: number == 1,
            answers: number == 2,
        })
    }

    /// The last look at every disk is the only one that sees damage after the last sync.
    #[test]
    fn a_changed_byte_is_found_at_the_end_of_a_run() {
        for up in [true, false] {
            let (mut sim, leader, _, _) = led();
            if !up {
                sim.crash(leader, false, 0);
            }
            let disk = if up {
                sim.up(leader, None).unwrap().0.files_mut().disk_mut()
            } else {
                let slot = sim.nodes.get_mut(&leader).unwrap();
                slot.disk.as_mut().unwrap().disk_mut()
            };
            change_a_byte(disk);
            assert_eq!(broken(sim.check_all()), Property::Recoverable, "up: {up}");
        }
    }

    /// Self-test 3.
    #[test]
    fn a_changed_byte_in_a_synced_segment_fails_the_run() {
        let (mut sim, leader, _, _) = led();
        sim.crash(leader, false, 0);
        let slot = sim.nodes.get_mut(&leader).unwrap();
        change_a_byte(slot.disk.as_mut().unwrap().disk_mut());
        let failure = sim.start_again(leader).unwrap_err();
        assert!(
            matches!(&failure, Failure::Start { error, .. } if error.contains("can't start")),
            "{failure}"
        );
        let last = sim.trace().events().last().map(|traced| &traced.event);
        let refused = StartResult::Refused(8);
        assert!(
            matches!(last, Some(trace::Event::Start { result, .. }) if *result == refused),
            "{last:?}"
        );
    }

    #[test]
    fn too_many_messages_at_one_time_fail_the_sweep() {
        let report = sweep_with(0, 1, &Env::default(), &[], |seed, slot| {
            let sim = slot.insert(Sim::new(seed, Settings::script(3))?);
            sim.network.places.insert((NODE, NodeId(2)), (0, PLACES));
            sim.handle(Event::Arrive(0, false, vote_request()))?;
            sim.handle(SYNC_OVER)?;
            Ok(Outcome {
                leader_elected: false,
            })
        });
        assert!(
            matches!(
                report.failures[..],
                [(0, Failure::Internal(Internal::PlacesFull { .. }))]
            ),
            "{:?}",
            report.failures
        );
        assert!(!report.passed());
    }

    #[test]
    fn refused_settings_fail_the_run() {
        let mut settings = Settings::script(3);
        settings.election_ticks = 2;
        let refused = Sim::new(7, settings).map(|_| ()).unwrap_err();
        assert!(matches!(refused, Failure::Refused(_)), "{refused}");
    }

    /// What waits for a node ends with its process, also in the simulator's own list. Else
    /// the trace would name an old message as the one that was fed.
    #[test]
    fn a_crash_forgets_what_waited_for_the_node() {
        let mut sim = cluster(3);
        let asks = |term| Message {
            term: Term(term),
            ..vote_request()
        };
        // The first one makes the node busy, the second one waits.
        sim.handle(Event::Arrive(0, false, asks(5))).unwrap();
        sim.handle(Event::Arrive(1, false, asks(6))).unwrap();
        sim.crash(NODE, false, 0);
        sim.start_again(NODE).unwrap();
        sim.handle(Event::Arrive(2, false, asks(7))).unwrap();
        let fed = sim
            .trace()
            .events()
            .iter()
            .rev()
            .find_map(|t| match &t.event {
                trace::Event::Feed { input, .. } => Some(input.clone()),
                _ => None,
            });
        assert_eq!(fed, Some(Some(Input::Message(asks(7)))));
    }
}

//! The loop of the simulator: events in the order of virtual time, and the nodes they reach
//! (Sim 4.1, 4.2).

use std::collections::{BTreeMap, VecDeque};

use crabraft_core::{Config, ENTRY_OVERHEAD, MAX_COMMAND_BYTES, Message, NodeId, Role, Status};
use crabraft_node::{Answer, Ended, Exit, Input, Node, RequestId, Step, create};
use crabraft_storage::{MemLog, replay};

use crate::Outcome;
use crate::checks::{Checked, Checker, Property, Violation};
use crate::network::{Internal, Network};
use crate::record::Record;
use crate::rng::core_seed;
use crate::schedule::{self, Entry, Invalid};
use crate::settings::{Refused, Settings, TICK};
use crate::trace::{self, StartResult, Summary, Trace, Way};
use crate::view::View;

/// Reaching this number of queue events fails a run. Ten times the most that was seen in one.
pub const MAX_EVENTS: u64 = 77_970;
/// So does this number of events in the trace: one queue event can cause any number of steps.
/// Ten times the most that was seen in one run.
pub const MAX_TRACE_EVENTS: u64 = 203_810;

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
    #[error("node {node} ended: {reason}")]
    Ended { node: u64, reason: Ended },
    #[error("node {node} did not start: {error}")]
    Start { node: u64, error: String },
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
    /// `None` if the message was dropped.
    pub arrival: Option<u64>,
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    /// The number of the message, and the message.
    Arrive(u64, Message),
    Tick {
        node: NodeId,
        start: u64,
    },
    SyncOver {
        node: NodeId,
        start: u64,
    },
}

#[derive(Debug)]
struct Slot {
    /// `None` while the node is down.
    node: Option<Box<Node>>,
    /// The disk of a node that is down.
    log: Option<MemLog>,
    /// A sync is running: messages and a due tick wait.
    busy: bool,
    /// Grows with every start. Events of an earlier start are ignored.
    start: u64,
    /// What waits in the node's queue, so that the trace can say what was fed.
    inbox: VecDeque<Input>,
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
        Self::build(seed, settings, Vec::new(), core_seeds)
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
        Self::build(seed, settings, schedule, |id| core_seed(seed, id))
    }

    fn build(
        seed: u64,
        settings: Settings,
        schedule: Vec<Entry>,
        core_seeds: impl Fn(NodeId) -> u64,
    ) -> Result<Self, Failure> {
        settings.check()?;
        schedule::check(&schedule, settings.nodes)?;
        let mut sim = Self {
            max_events: MAX_EVENTS,
            max_trace_events: MAX_TRACE_EVENTS,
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
            settings,
        };
        let begin = trace::Event::Begin {
            seed,
            settings: Box::new(sim.settings.clone()),
            schedule: sim.schedule.clone(),
        };
        sim.write(begin);
        let ids = (1..=sim.settings.nodes).map(NodeId);
        for (id, first_tick) in ids.zip(sim.settings.first_ticks.clone()) {
            let slot = Slot {
                node: None,
                log: Some(create()),
                busy: false,
                start: 0,
                inbox: VecDeque::new(),
            };
            sim.nodes.insert(id, slot);
            sim.start_node(id, core_seeds(id), first_tick)?;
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

    /// The disk of a node, also while the node is down.
    #[must_use]
    pub fn disk(&self, node: NodeId) -> Option<&MemLog> {
        let slot = self.nodes.get(&node)?;
        slot.log
            .as_ref()
            .or_else(|| Some(slot.node.as_ref()?.disk()))
    }

    /// Starts a node that is down, with this seed for its core. Its first tick comes one
    /// period later. Says which checks ran at the start.
    ///
    /// # Errors
    /// The node is not down, does not start, or a check fails.
    pub fn start_again(&mut self, node: NodeId, core_seed: u64) -> Result<Vec<Property>, Failure> {
        let ran = self.start_node(node, core_seed, TICK)?;
        self.work(node)?;
        Ok(ran)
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

    /// The whole run: every event up to the end of the faulty period.
    ///
    /// # Errors
    /// Why the run failed.
    pub fn play(&mut self) -> Result<Outcome, Failure> {
        let end = self.settings.faulty_ticks * TICK;
        let outcome =
            self.run_until(end, |sim| sim.leader().is_some())
                .and_then(|leader_elected| {
                    self.run_until(end, |_| false)?;
                    self.check_all()?;
                    Ok(Outcome { leader_elected })
                });
        self.finish(outcome.is_ok());
        outcome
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

    /// Ends a node between two steps.
    pub fn take_down(&mut self, node: NodeId) {
        if let Some(slot) = self.nodes.get_mut(&node)
            && let Some(running) = slot.node.take()
        {
            slot.log = Some(running.into_log());
            slot.busy = false;
            slot.inbox.clear();
        }
    }

    /// Starts the node whose disk lies in its slot. Its first tick comes `delay` units later.
    fn start_node(
        &mut self,
        id: NodeId,
        core_seed: u64,
        delay: u64,
    ) -> Result<Vec<Property>, Failure> {
        let refused = |error: String| Failure::Start { node: id.0, error };
        // The switch and the batch limits have no effect yet.
        let config = Config {
            id,
            members: (1..=self.settings.nodes).map(NodeId).collect(),
            election_ticks: self.settings.election_ticks,
            heartbeat_ticks: self.settings.heartbeat_ticks,
            stability_checks: false,
            max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
            max_batch_entries: 1024,
        };
        let slot = self
            .nodes
            .get_mut(&id)
            .ok_or_else(|| refused("there is no such node".to_owned()))?;
        let log = slot
            .log
            .take()
            .ok_or_else(|| refused("it is not down".to_owned()))?;
        let node = match Node::start(log, config, core_seed) {
            Ok(node) => node,
            Err(failed) => {
                slot.log = Some(failed.log);
                return Err(refused(failed.error.to_string()));
            }
        };
        let result = StartResult::Started(summary(&node));
        // The start has synced the whole disk.
        let view = View::of(&node, replay(node.disk().synced()));
        slot.start += 1;
        slot.node = Some(Box::new(node));
        let start = slot.start;
        let event = self.trace.events().len() as u64;
        self.write(trace::Event::Start {
            node: id,
            start,
            result,
        });
        let checked = self.checker.started(view, event);
        let ran = self.judged(checked, start)?;
        self.push(self.now + delay, Event::Tick { node: id, start });
        Ok(ran)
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
        let event = self.trace.events().len() as u64;
        // The row of the end has no start of a node.
        self.checked_at_end = self.judged(self.checker.at_end(event), 0)?;
        Ok(())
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
    fn up(&mut self, id: NodeId, start: Option<u64>) -> Option<(&mut Node, &mut bool)> {
        let slot = self.nodes.get_mut(&id)?;
        if start.is_some_and(|start| start != slot.start) {
            return None;
        }
        Some((slot.node.as_deref_mut()?, &mut slot.busy))
    }

    fn handle(&mut self, event: Event) -> Result<(), Failure> {
        match event {
            Event::Arrive(number, message) => {
                let id = message.to;
                let slot = self.nodes.get_mut(&id);
                // A node that is down loses the message. One that has restarted gets it.
                let queued = slot.and_then(|slot| {
                    let node = slot.node.as_mut()?;
                    let input = Input::Message(message);
                    node.enqueue(input.clone());
                    slot.inbox.push_back(input);
                    Some(())
                });
                self.write(trace::Event::Arrive {
                    number,
                    copy: false,
                    queued: queued.is_some(),
                });
                self.work(id)
            }
            Event::Tick { node: id, start } => {
                let Some((node, _)) = self.up(id, Some(start)) else {
                    return Ok(());
                };
                node.tick();
                self.push(self.now + TICK, Event::Tick { node: id, start });
                self.work(id)
            }
            Event::SyncOver { node: id, start } => {
                let Some((_, busy)) = self.up(id, Some(start)) else {
                    return Ok(());
                };
                *busy = false;
                self.work(id)
            }
        }
    }

    /// Steps a node until it has nothing to do or starts a sync.
    fn work(&mut self, id: NodeId) -> Result<(), Failure> {
        loop {
            let events = self.trace.events().len() as u64;
            let limit = self.max_trace_events;
            let Some((node, busy)) = self.up(id, None) else {
                return Ok(());
            };
            if *busy {
                return Ok(());
            }
            if events >= limit {
                return Err(Failure::MaxEvents(Limit::Trace, limit));
            }
            let mut outbox = Outbox::default();
            let waiting = node.queued();
            let step = node.step(&mut outbox);
            let fed_input = node.queued() < waiting;
            // One `Store` for each `Ready`, until a `Ready` is split into several records.
            let stored = step == Step::Store;
            *busy = stored;
            let slot = self.nodes.get_mut(&id).expect("it was just stepped");
            let start = slot.start;
            let input = fed_input.then(|| slot.inbox.pop_front()).flatten();
            let node = slot.node.as_deref().expect("it was just stepped");
            let event = step_event(node, id, start, &step, input);
            // Only a sync changes what is durable.
            let durable = match (&step, self.checker.view(id)) {
                (Step::Store, _) | (_, None) => replay(node.disk().synced()),
                (_, Some(before)) => before.durable.clone(),
            };
            let view = View::of(node, durable);
            if let Some(event) = event {
                self.write(event);
            }
            for (request, answer) in outbox.answers {
                self.write(trace::Event::Answer {
                    node: id,
                    // Before sessions there is no client.
                    client: 0,
                    request,
                    answer,
                });
            }
            let number = (self.trace.events().len() as u64).saturating_sub(1);
            let checked = match step {
                Step::Feed(_) => self.checker.fed(view, number),
                Step::Store => self.checker.stored(view, number),
                Step::Advance => self.checker.advanced(view, number),
                _ => {
                    self.checker.observed(view);
                    Ok(Vec::new())
                }
            };
            self.judged(checked, start)?;
            for message in outbox.messages {
                // Before it enters the network.
                let number = self.trace.events().len() as u64;
                let checked = self.checker.before_send(&message, number);
                self.judged(checked, start)?;
                self.send(message)?;
            }
            match step {
                Step::Store => {
                    let over = self.now + self.settings.sync_time;
                    self.push(over, Event::SyncOver { node: id, start });
                }
                Step::Idle => return Ok(()),
                Step::Ended(reason) => return Err(Failure::Ended { node: id.0, reason }),
                _ => {}
            }
        }
    }

    fn send(&mut self, message: Message) -> Result<(), Failure> {
        let fate = self.network.send(message.from, message.to, self.now)?;
        let number = self.sent.len() as u64;
        let dropped = self.drops.iter().position(|matches| matches(&message));
        let arrival = if let Some(filter) = dropped {
            drop(self.drops.remove(filter));
            None
        } else {
            self.push(fate.arrival, Event::Arrive(number, message.clone()));
            Some(fate.arrival)
        };
        self.write(trace::Event::Send {
            number,
            message: message.clone(),
            way: if arrival.is_some() {
                Way::OnItsWay
            } else {
                Way::Lost
            },
            arrival,
            copy_arrival: None,
        });
        self.sent.push(Sent {
            at: self.now,
            message,
            arrival,
        });
        Ok(())
    }
}

fn summary(node: &Node) -> Summary {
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
    node: &Node,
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
        Step::Store => trace::Event::Store {
            node: id,
            // There are no segments yet.
            segment: 0,
            sequence: node.disk().records().count() as u64,
            record: node.disk().records().last()?.clone(),
        },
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
    use crabraft_core::{Body, LogIndex, Term};

    use super::*;
    use crate::rng::PLACES;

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
        sim.handle(Event::Arrive(0, vote_request())).unwrap();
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
        sim.handle(Event::Arrive(0, vote_request())).unwrap();
        let second = Message {
            term: Term(6),
            ..vote_request()
        };
        sim.handle(Event::Arrive(1, second)).unwrap();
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
        sim.take_down(NODE);
        let waiting = sim.events.len();
        sim.handle(Event::Arrive(0, vote_request())).unwrap();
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
        sim.push(0, Event::Arrive(0, vote_request()));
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
        sim.handle(Event::Arrive(0, vote_request())).unwrap();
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
        sim.handle(Event::Arrive(0, vote_request())).unwrap();
        sim.handle(SYNC_OVER).unwrap();
        let events = sim.trace().events();
        let names: Vec<String> = events.iter().map(|traced| name(&traced.event)).collect();
        let expected = [
            "Begin", "Start", "Start", "Start", "Arrive", "Feed", "Store", "Send", "Advance",
        ];
        assert_eq!(names, expected);
        let trace::Event::Feed { input, summary, .. } = &events[5].event else {
            panic!("{:?}", events[5]);
        };
        assert_eq!(*input, Some(Input::Message(vote_request())));
        assert_eq!(summary.term, Term(5));
        let trace::Event::Store { sequence, .. } = events[6].event else {
            panic!("{:?}", events[6]);
        };
        assert_eq!(sequence, 1);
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

    #[test]
    fn refused_settings_fail_the_run() {
        let mut settings = Settings::script(3);
        settings.election_ticks = 2;
        let refused = Sim::new(7, settings).map(|_| ()).unwrap_err();
        assert!(matches!(refused, Failure::Refused(_)), "{refused}");
    }
}

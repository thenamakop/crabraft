//! The loop of the simulator: events in the order of virtual time, and the nodes they reach
//! (Sim 4.1, 4.2).

use std::collections::BTreeMap;

use crabraft_core::{Config, ENTRY_OVERHEAD, MAX_COMMAND_BYTES, Message, NodeId, Role, Status};
use crabraft_node::{Answer, Ended, Exit, Input, Node, RequestId, Step, create};

use crate::network::{Internal, Network};
use crate::rng::core_seed;
use crate::settings::{Refused, Settings, TICK};

/// Reaching this number of events fails a run.
pub const MAX_EVENTS: u64 = 1_000_000;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Failure {
    #[error(transparent)]
    Refused(#[from] Refused),
    #[error(transparent)]
    Internal(#[from] Internal),
    #[error("the run reached the maximum of {0} events")]
    MaxEvents(u64),
    #[error("node {node} ended: {reason}")]
    Ended { node: u64, reason: Ended },
    #[error("node {node} did not start: {error}")]
    Start { node: u64, error: String },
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
    Arrive(Message),
    Tick { node: NodeId, start: u64 },
    SyncOver { node: NodeId, start: u64 },
}

#[derive(Debug)]
struct Slot {
    /// `None` while the node is down.
    node: Option<Box<Node>>,
    /// A sync is running: messages and a due tick wait.
    busy: bool,
    /// Grows with every start. Events of an earlier start are ignored.
    start: u64,
}

/// Keeps what leaves a node during one step.
#[derive(Default)]
struct Outbox(Vec<Message>);

impl Exit for Outbox {
    fn send(&mut self, message: Message) {
        self.0.push(message);
    }

    fn answer(&mut self, _: RequestId, _: Answer) {
        // Nothing is proposed yet, so there is no one to tell.
    }
}

type Filter = Box<dyn Fn(&Message) -> bool>;

/// A cluster in virtual time.
pub struct Sim {
    pub max_events: u64,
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
}

impl Sim {
    /// Creates the nodes and starts them, without faults.
    ///
    /// # Errors
    /// Refused settings, or a node that does not start.
    pub fn new(seed: u64, settings: Settings) -> Result<Self, Failure> {
        settings.check()?;
        let mut sim = Self {
            max_events: MAX_EVENTS,
            now: 0,
            handled: 0,
            next_number: 0,
            events: BTreeMap::new(),
            nodes: BTreeMap::new(),
            network: Network::new(seed, settings.calm_delay),
            drops: Vec::new(),
            sent: Vec::new(),
            settings,
        };
        let members: Vec<NodeId> = (1..=sim.settings.nodes).map(NodeId).collect();
        for (&id, &first_tick) in members.iter().zip(&sim.settings.first_ticks.clone()) {
            // The switch and the batch limits have no effect yet.
            let config = Config {
                id,
                members: members.clone(),
                election_ticks: sim.settings.election_ticks,
                heartbeat_ticks: sim.settings.heartbeat_ticks,
                stability_checks: false,
                max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
                max_batch_entries: 1024,
            };
            let node = Node::start(create(), config, core_seed(seed, id)).map_err(|failed| {
                Failure::Start {
                    node: id.0,
                    error: failed.error.to_string(),
                }
            })?;
            let slot = Slot {
                node: Some(Box::new(node)),
                busy: false,
                start: 1,
            };
            sim.nodes.insert(id, slot);
            sim.push(first_tick, Event::Tick { node: id, start: 1 });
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

    /// Loses the next message that matches. It keeps its place on the link, so that no other
    /// message gets another fate.
    pub fn drop_next(&mut self, matches: impl Fn(&Message) -> bool + 'static) {
        self.drops.push(Box::new(matches));
    }

    /// Ends a node between two steps.
    pub fn take_down(&mut self, node: NodeId) {
        if let Some(slot) = self.nodes.get_mut(&node) {
            (slot.node, slot.busy) = (None, false);
        }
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
                return Err(Failure::MaxEvents(self.max_events));
            }
            self.handle(event)?;
            if done(self) {
                return Ok(true);
            }
        }
        Ok(false)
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
            Event::Arrive(message) => {
                let id = message.to;
                // A node that is down loses the message. One that has restarted gets it.
                let Some((node, _)) = self.up(id, None) else {
                    return Ok(());
                };
                node.enqueue(Input::Message(message));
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
            let Some((node, busy)) = self.up(id, None) else {
                return Ok(());
            };
            if *busy {
                return Ok(());
            }
            let mut outbox = Outbox::default();
            let step = node.step(&mut outbox);
            // One `Store` for each `Ready`, until a `Ready` is split into several records.
            let stored = step == Step::Store;
            *busy = stored;
            for message in outbox.0 {
                self.send(message)?;
            }
            match step {
                Step::Store => {
                    let start = self.nodes[&id].start;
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
        let dropped = self.drops.iter().position(|matches| matches(&message));
        let arrival = if let Some(filter) = dropped {
            drop(self.drops.remove(filter));
            None
        } else {
            self.push(fate.arrival, Event::Arrive(message.clone()));
            Some(fate.arrival)
        };
        self.sent.push(Sent {
            at: self.now,
            message,
            arrival,
        });
        Ok(())
    }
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
        sim.handle(Event::Arrive(vote_request())).unwrap();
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
        sim.handle(Event::Arrive(vote_request())).unwrap();
        let second = Message {
            term: Term(6),
            ..vote_request()
        };
        sim.handle(Event::Arrive(second)).unwrap();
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
        sim.handle(Event::Arrive(vote_request())).unwrap();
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
        assert_eq!(result, Err(Failure::MaxEvents(10)));
        assert_eq!(sim.handled, 10, "the tenth event is one too many");
    }

    #[test]
    fn the_last_place_is_full_then_the_run_fails() {
        let mut sim = cluster(3);
        sim.network.places.insert((NODE, NodeId(2)), (0, PLACES));
        sim.handle(Event::Arrive(vote_request())).unwrap();
        let full = Internal::PlacesFull {
            from: 1,
            to: 2,
            time: 0,
        };
        assert_eq!(sim.handle(SYNC_OVER), Err(Failure::Internal(full)));
    }

    #[test]
    fn refused_settings_fail_the_run() {
        let mut settings = Settings::script(3);
        settings.election_ticks = 2;
        let refused = Sim::new(7, settings).map(|_| ()).unwrap_err();
        assert!(matches!(refused, Failure::Refused(_)), "{refused}");
    }
}

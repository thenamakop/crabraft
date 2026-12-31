//! Storage errors, the second end of an entry and a split `Ready`, played by script (Sim 6.2,
//! 8.5). Every run has three nodes and the settings of a script.

use crabraft_core::{Config, ENTRY_OVERHEAD, MAX_COMMAND_BYTES, NodeId, Restored};
use crabraft_sim::Sim;
use crabraft_sim::rng::{below, entry_stream};
use crabraft_sim::schedule::{EndKind, Entry, Fault, Second, Target};
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::{Event, StartResult};
use crabraft_storage::Operation;

const SEED: u64 = 7;
/// By then a calm run has a leader and sends a heartbeat every tick.
const T: u64 = 30 * TICK;

fn sim(entries: Vec<Entry>) -> Sim {
    Sim::with_schedule(SEED, Settings::script(3), entries).unwrap()
}

fn run(entries: Vec<Entry>, until: u64) -> Sim {
    let mut sim = sim(entries);
    sim.run_until(until, |_| false).unwrap();
    sim
}

fn follower() -> NodeId {
    let leader = run(Vec::new(), T).leader().unwrap();
    (1..=3).map(NodeId).find(|&node| node != leader).unwrap()
}

/// The first node of a calm run that stores something, and when.
fn first_store() -> (NodeId, u64) {
    let calm = run(Vec::new(), T);
    let mut events = calm.trace().events().iter();
    events
        .find_map(|traced| match traced.event {
            Event::Store { node, .. } => Some((node, traced.time)),
            _ => None,
        })
        .unwrap()
}

/// A number of an entry whose failing operation is not done: nothing of it.
fn not_done() -> u64 {
    (0..1000)
        .find(|&number| below(&mut entry_stream(SEED, number).2, 2) == 0)
        .unwrap()
}

fn storage_error(number: u64, at: u64, node: NodeId, k: u64, second: Option<Second>) -> Entry {
    let fault = Fault::StorageError {
        target: Target::Node(node),
        k,
        restart_after: 2 * TICK,
        second,
    };
    Entry { number, at, fault }
}

/// A process that is killed at `T` and at once, with a second end in the recovery.
fn killed_twice(number: u64, node: NodeId, kind: EndKind, k: u64) -> Entry {
    let fault = Fault::Crash {
        target: Target::Node(node),
        power: false,
        k: 0,
        restart_after: 2 * TICK,
        second: Some(Second { kind, k }),
    };
    Entry {
        number,
        at: T,
        fault,
    }
}

/// The storage errors: the node, its start, whether a second end, and the operation.
fn errors(sim: &Sim) -> Vec<(NodeId, u64, bool, Operation)> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match traced.event {
            Event::StorageError {
                node,
                start,
                second,
                operation: (_, operation),
                ..
            } => Some((node, start, second, operation)),
            _ => None,
        })
        .collect()
}

/// For each crash, whether it is a second end.
fn crashes(sim: &Sim) -> Vec<bool> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match traced.event {
            Event::Crash { second, .. } => Some(second),
            _ => None,
        })
        .collect()
}

fn exits(sim: &Sim) -> Vec<(NodeId, u8)> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match traced.event {
            Event::Ended {
                node, exit_code, ..
            } => Some((node, exit_code)),
            _ => None,
        })
        .collect()
}

/// The starts of a node from `T` on, each as whether it could begin.
fn restarts(sim: &Sim, node: NodeId) -> Vec<bool> {
    let events = sim.trace().events().iter();
    events
        .filter(|traced| traced.time >= T)
        .filter_map(|traced| match traced.event {
            Event::Start {
                node: one, result, ..
            } if one == node => Some(matches!(result, StartResult::Started(_))),
            _ => None,
        })
        .collect()
}

/// When the entries of the run were over.
fn ends(sim: &Sim) -> Vec<u64> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match traced.event {
            Event::EntryEnds { .. } => Some(traced.time),
            _ => None,
        })
        .collect()
}

fn sends_from(sim: &Sim, node: NodeId) -> usize {
    let events = sim.trace().events().iter();
    events
        .filter(
            |traced| matches!(&traced.event, Event::Send { message, .. } if message.from == node),
        )
        .count()
}

/// A follower that was down gets the entries that it missed in one message, and so in one
/// `Ready`, which takes several records.
#[test]
fn a_split_ready_is_stored_before_it_is_sent() {
    let mut settings = Settings::script(3);
    // Room for one of the commands below.
    settings.record_bytes = 200;
    let mut sim = Sim::new(SEED, settings).unwrap();
    sim.run_until(T, |_| false).unwrap();
    let leader = sim.leader().unwrap();
    let node = (1..=3).map(NodeId).find(|&node| node != leader).unwrap();
    sim.crash(node, false, 0);
    // One at a time, so that the leader stores each command by itself.
    for byte in 0..6 {
        sim.propose(leader, vec![byte; 150]).unwrap();
        sim.run_until(sim.now() + 2 * TICK, |_| false).unwrap();
    }
    let last = sim.status(leader).unwrap().applied;
    assert_eq!(sim.counts()["split Readys"], 0);
    sim.start_again(node).unwrap();
    let caught_up = |sim: &Sim| sim.status(node).unwrap().applied >= last;
    assert!(
        sim.run_until(T + 100 * TICK, caught_up).unwrap(),
        "it waits"
    );
    assert!(sim.counts()["split Readys"] > 0);
}

/// The first store of a run is a candidate's term and vote: a write and a sync. The sync
/// fails, so no request for a vote may leave (C1).
#[test]
fn a_failed_sync_ends_the_node_before_it_asks_for_votes() {
    let (node, store) = first_store();
    let mut sim = sim(vec![storage_error(not_done(), 0, node, 2, None)]);
    sim.run_until(store + TICK, |_| false).unwrap();
    assert_eq!(errors(&sim), [(node, 1, false, Operation::Sync)]);
    assert_eq!(exits(&sim), [(node, 21)]);
    assert_eq!(sim.status(node), None);
    assert_eq!(sends_from(&sim, node), 0);
    assert_eq!(crashes(&sim), [] as [bool; 0], "no power fails");
    assert_eq!(sim.counts()["storage error at a sync of a file"], 1);
    sim.run_until(store + 3 * TICK, |_| false).unwrap();
    assert!(sim.status(node).is_some());
    assert_eq!(ends(&sim), [store + 2 * TICK]);
}

/// The record that the failed sync left unsynced is still read by the start, which writes it
/// again. Without that, its sync would not make it durable (Stored state).
#[test]
fn after_a_failed_sync_a_restart_makes_the_record_durable() {
    let (node, store) = first_store();
    let mut sim = sim(vec![storage_error(not_done(), 0, node, 2, None)]);
    sim.run_until(store, |_| false).unwrap();
    assert_eq!(sim.durable(node), Some(Restored::default()));
    let read = sim.found(node).unwrap();
    assert_ne!(read, Restored::default(), "the record is written");
    // The message of a failure names the property, which the debug form doesn't.
    let restarted = sim.run_until(store + 2 * TICK, |_| false);
    restarted.unwrap_or_else(|failure| panic!("{failure}"));
    assert!(sim.status(node).is_some());
    assert_eq!(sim.durable(node), Some(read));
    assert_eq!(sim.counts()["last records written again with an effect"], 1);
}

/// In a node that runs, and in a recovery.
#[test]
fn an_error_at_each_kind_of_operation_ends_the_node() {
    let (node, store) = first_store();
    for (k, operation) in [(1, Operation::Write), (2, Operation::Sync)] {
        let sim = run(vec![storage_error(0, 0, node, k, None)], store);
        assert_eq!(errors(&sim), [(node, 1, false, operation)]);
        assert_eq!(exits(&sim), [(node, 21)]);
    }
    let follower = follower();
    let mut seen = Vec::new();
    for k in 1..=12 {
        let entry = killed_twice(0, follower, EndKind::StorageError, k);
        let sim = run(vec![entry], T + 10 * TICK);
        assert!(sim.status(follower).is_some(), "k {k}");
        for (node, start, second, operation) in errors(&sim) {
            assert_eq!((node, start, second), (follower, 2, true), "k {k}");
            assert_eq!(restarts(&sim, follower), [false, true], "k {k}");
            seen.push(operation);
        }
    }
    for operation in [Operation::Write, Operation::Sync] {
        assert!(seen.contains(&operation), "{operation:?} of {seen:?}");
    }
}

#[test]
fn a_second_end_of_each_kind() {
    let node = follower();
    for (kind, name) in [
        (EndKind::Killed, "second end: killed"),
        (EndKind::PowerFailure, "second end: power failure"),
        (EndKind::StorageError, "second end: storage error"),
    ] {
        let sim = run(vec![killed_twice(0, node, kind, 2)], T + 10 * TICK);
        let error = kind == EndKind::StorageError;
        assert_eq!(errors(&sim).len(), usize::from(error), "{name}");
        let crashed = if error {
            vec![false]
        } else {
            vec![false, true]
        };
        assert_eq!(crashes(&sim), crashed, "{name}");
        // A start that crashes has no result.
        let started = if error { vec![false, true] } else { vec![true] };
        assert_eq!(restarts(&sim, node), started, "{name}");
        assert_eq!(ends(&sim), [T + 4 * TICK], "{name}");
        assert!(sim.status(node).is_some(), "{name}");
        assert_eq!(sim.counts()[name], 1);
    }
}

#[test]
fn a_second_end_that_the_recovery_does_not_reach_is_dropped() {
    let node = follower();
    let entry = killed_twice(0, node, EndKind::Killed, 100);
    let mut sim = run(vec![entry], T + 2 * TICK);
    assert_eq!(restarts(&sim, node), [true]);
    assert_eq!(ends(&sim), [T + 2 * TICK]);
    let sent = sends_from(&sim, node);
    sim.run_until(T + 200 * TICK, |_| false).unwrap();
    assert!(
        sends_from(&sim, node) > sent + 100,
        "it had operations enough"
    );
    assert_eq!(crashes(&sim), [false]);
}

/// The start after the second end takes the second core seed of the entry.
#[test]
fn a_second_end_has_its_own_core_seed() {
    let node = follower();
    let timeout = |core_seed| {
        let config = Config {
            id: node,
            members: (1..=3).map(NodeId).collect(),
            election_ticks: 8,
            heartbeat_ticks: 1,
            stability_checks: false,
            max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
            max_batch_entries: 1024,
        };
        let core = crabraft_core::Node::new(config, Restored::default(), core_seed).unwrap();
        core.status().timeout
    };
    let seeds = |number| {
        let (first, second, _) = entry_stream(SEED, number);
        (timeout(first), timeout(second))
    };
    let number = (0..100).find(|&number| seeds(number).0 != seeds(number).1);
    let number = number.unwrap();
    let entry = killed_twice(number, node, EndKind::Killed, 1);
    let sim = run(vec![entry], T + 4 * TICK);
    assert_eq!(crashes(&sim), [false, true]);
    assert_eq!(sim.status(node).unwrap().timeout, seeds(number).1);
}

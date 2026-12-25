//! The healed period and its verdict (Sim 8.3). Three nodes with the settings of a script.

use crabraft_core::NodeId;
use crabraft_sim::schedule::{Entry, Fault, Shape, Target};
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::{Event, Part};
use crabraft_sim::{Failure, Sim};

const SEED: u64 = 7;

fn sim(faulty_ticks: u64, entries: Vec<Entry>) -> Sim {
    let mut settings = Settings::script(3);
    settings.faulty_ticks = faulty_ticks;
    Sim::with_schedule(SEED, settings, entries).unwrap()
}

fn entry(number: u64, ticks: u64, fault: Fault) -> Entry {
    Entry {
        number,
        at: ticks * TICK,
        fault,
    }
}

/// The node is cut off from all others, for longer than any run here.
fn alone(node: u64) -> Fault {
    Fault::Partition {
        shape: Shape::Alone,
        flag: false,
        order: [1, 2, 3].map(NodeId).to_vec(),
        target: Target::Node(NodeId(node)),
        duration: 10_000 * TICK,
    }
}

/// The events from the beginning of the healed period on.
fn healed(sim: &Sim) -> Vec<(u64, Event)> {
    let events = sim.trace().events().iter();
    events
        .skip_while(|t| t.event != Event::Part { part: Part::Healed })
        .map(|t| (t.time, t.event.clone()))
        .collect()
}

fn times(sim: &Sim, of: impl Fn(&Event) -> bool) -> Vec<u64> {
    let events = sim.trace().events().iter();
    events.filter(|t| of(&t.event)).map(|t| t.time).collect()
}

#[test]
fn with_the_limit_0_a_run_without_faults_fails() {
    let mut run = sim(200, Vec::new());
    run.healed_limit = 0;
    assert_eq!(run.play(), Err(Failure::NoLeader { limit: 0 }));
    let passed = sim(200, Vec::new()).play().unwrap();
    assert!(passed.leader_elected);
}

#[test]
fn after_a_partition_the_cluster_has_a_common_leader_again() {
    // No two nodes can talk during the faulty period.
    let entries = vec![entry(0, 0, alone(1)), entry(1, 0, alone(2))];
    let mut run = sim(100, entries);
    let outcome = run.play().unwrap();
    assert!(!outcome.leader_elected, "none before the healed period");
    let leader = run.leader().unwrap();
    let term = run.status(leader).unwrap().term;
    for node in [1, 2, 3].map(NodeId) {
        let status = run.status(node).unwrap();
        assert_eq!(
            (status.term, status.leader),
            (term, Some(leader)),
            "{node:?}"
        );
    }
    let ends = times(&run, |e| matches!(e, Event::EntryEnds { .. }));
    assert_eq!(ends, [100 * TICK, 100 * TICK]);
}

#[test]
fn the_healed_period_begins_in_this_order() {
    let mut calm = sim(200, Vec::new());
    calm.run_until(40 * TICK, |_| false).unwrap();
    let leader = calm.leader().unwrap();
    let mut others = (1..=3).map(NodeId).filter(|&node| node != leader);
    let (held_from, down) = (others.next().unwrap(), others.next().unwrap());
    let hold = Fault::Hold {
        from: leader,
        to: held_from,
        duration: 100 * TICK,
        all: true,
    };
    let pause = Fault::Pause {
        target: Target::Node(held_from),
        duration: 100 * TICK,
    };
    let crash = Fault::Crash {
        target: Target::Node(down),
        power: false,
        k: 0,
        restart_after: 100 * TICK,
    };
    let entries = vec![entry(0, 40, hold), entry(1, 40, crash), entry(2, 45, pause)];
    let mut run = sim(50, entries);
    run.play().unwrap();
    let end = 50 * TICK;
    let ran = healed(&run);
    let last: Vec<&Event> = ran.iter().rev().take(2).map(|(_, event)| event).collect();
    assert!(matches!(last[0], Event::End { passed: true, .. }));
    assert_eq!(*last[1], Event::Part { part: Part::End });
    // A held message takes a calm delay after its release.
    run.run_until(end + TICK, |_| false).unwrap();
    let after = healed(&run);
    let kept_back: Vec<u64> = run
        .sent()
        .iter()
        .zip(0..)
        .filter(|(sent, _)| (sent.message.from, sent.message.to) == (leader, held_from))
        .filter(|(sent, _)| sent.at >= 40 * TICK && sent.at < end)
        .map(|(_, number)| number)
        .collect();
    assert_ne!(kept_back, [] as [u64; 0]);
    // First the entries end, then the paused node works, then the node that is down starts.
    let mut ends: Vec<u64> = Vec::new();
    let mut worked = false;
    for (time, event) in after.iter().skip(1) {
        match event {
            Event::EntryEnds { entry } => {
                assert_eq!(*time, end);
                ends.push(*entry);
            }
            Event::Start { node, .. } => {
                assert_eq!((*node, *time), (down, end));
                assert!(worked, "the paused node works first");
                break;
            }
            Event::Feed { node, .. } if *node == held_from => {
                assert_eq!(ends.len(), 3);
                worked = true;
            }
            Event::Arrive { .. } => panic!("an arrival before the node has started"),
            _ => {}
        }
    }
    ends.sort_unstable();
    assert_eq!(ends, [0, 1, 2]);
    for number in kept_back {
        let arrived = after.iter().find_map(|(time, event)| match event {
            Event::Arrive { number: one, .. } if *one == number => Some(*time),
            _ => None,
        });
        let arrived = arrived.expect("a held message is delivered");
        assert!((end + 1..=end + 500).contains(&arrived), "{arrived}");
    }
    let parts = times(&run, |e| matches!(e, Event::Part { .. }));
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[..2], [0, end]);
}

#[test]
fn the_healed_period_drops_a_crash_that_still_waits() {
    let mut calm = sim(200, Vec::new());
    calm.run_until(40 * TICK, |_| false).unwrap();
    let crash = Fault::Crash {
        target: Target::Leader,
        power: false,
        // More operations than the leader has before the healed period.
        k: 100,
        restart_after: TICK,
    };
    let mut run = sim(41, vec![entry(0, 40, crash)]);
    run.play().unwrap();
    run.run_until(400 * TICK, |_| false).unwrap();
    assert_eq!(times(&run, |e| matches!(e, Event::Crash { .. })), []);
    let ends = times(&run, |e| matches!(e, Event::EntryEnds { entry: 0 }));
    assert_eq!(ends, [41 * TICK]);
}

/// The node of the first store of a calm run, and its time.
fn first_store() -> (NodeId, u64) {
    let mut calm = sim(200, Vec::new());
    calm.run_until(40 * TICK, |_| false).unwrap();
    let mut events = calm.trace().events().iter();
    events
        .find_map(|t| match t.event {
            Event::Store { node, .. } => Some((node, t.time)),
            _ => None,
        })
        .unwrap()
}

#[test]
fn the_healed_period_shortens_a_running_sync() {
    let (node, store) = first_store();
    let faulty = store / TICK + 1;
    let slow = Fault::SlowDisk {
        target: Target::Node(node),
        duration: 10_000 * TICK,
        sync_time: 5000,
    };
    let mut run = sim(faulty, vec![entry(0, 0, slow)]);
    run.play().unwrap();
    run.run_until((faulty + 10) * TICK, |_| false).unwrap();
    let advances = times(
        &run,
        |e| matches!(e, Event::Advance { node: one, .. } if *one == node),
    );
    assert_eq!(advances[0], faulty * TICK + 250);
}

#[test]
fn a_slow_node_gets_its_next_tick_within_one_normal_period_of_the_healed_period() {
    let node = NodeId(1);
    let slow = Fault::TickRate {
        target: Target::Node(node),
        duration: 10_000 * TICK,
        period: 2000,
    };
    // It ticks at the odd thousands, so the next one would come at 31,000.
    let mut run = sim(29, vec![entry(0, 0, slow)]);
    run.play().unwrap();
    run.run_until(32 * TICK, |_| false).unwrap();
    let ticks = times(
        &run,
        |e| matches!(e, Event::Feed { node: one, input: None, .. } if *one == node),
    );
    let after: Vec<u64> = ticks.into_iter().filter(|&t| t > 29 * TICK).collect();
    assert_eq!(after, [30 * TICK, 31 * TICK, 32 * TICK]);
}

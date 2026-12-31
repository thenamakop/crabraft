//! The healed period and its verdict (Sim 8.3). Three nodes with the settings of a script.

use crabraft_core::{Body, NodeId, Payload};
use crabraft_node::Input;
use crabraft_sim::schedule::{Entry, Fault, Shape, Target};
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::sweep::{Env, sweep_with};
use crabraft_sim::trace::{Event, Part};
use crabraft_sim::{Failure, Sim, run_into};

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
    run.healed_limit = Some(0);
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
        second: None,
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
        second: None,
    };
    let mut run = sim(41, vec![entry(0, 40, crash)]);
    run.play().unwrap();
    run.run_until(400 * TICK, |_| false).unwrap();
    assert_eq!(times(&run, |e| matches!(e, Event::Crash { .. })), []);
    let ends = times(&run, |e| matches!(e, Event::EntryEnds { entry: 0 }));
    assert_eq!(ends, [41 * TICK]);
}

/// The first leader is cut off at tick 40, and the run has its commands.
fn with_a_leader_cut_off() -> Sim {
    let mut settings = Settings::script(3);
    settings.heartbeat_ticks = 2;
    settings.election_ticks = 10;
    settings.max_batch_entries = 2;
    settings.faulty_ticks = 100;
    let cut = Fault::Partition {
        shape: Shape::Alone,
        flag: false,
        order: [1, 2, 3].map(NodeId).to_vec(),
        target: Target::Leader,
        duration: 10_000 * TICK,
    };
    let mut sim = Sim::with_schedule(SEED, settings, vec![entry(0, 40, cut)]).unwrap();
    sim.seed_commands();
    sim
}

/// Sim 8.3, every part of *L* for one run.
#[test]
fn the_limit_of_a_run_by_hand() {
    // A twin run shows the logs as the healed period finds them.
    let mut twin = with_a_leader_cut_off();
    twin.run_until(100 * TICK, |_| false).unwrap();
    let logs: Vec<(Vec<u64>, u64, u64)> = [1, 2, 3]
        .map(|node| {
            let view = twin.view(NodeId(node)).unwrap();
            let mut terms: Vec<u64> = view.entries.iter().map(|e| e.term.0).collect();
            terms.dedup();
            let last = view.entries.last().map_or(0, |e| e.index.0);
            (terms, last, view.sm_applied.0)
        })
        .to_vec();
    // Node 2 is the leader that was cut off.
    let found = [(vec![1, 2], 16, 16), (vec![1], 9, 6), (vec![1, 2], 17, 16)];
    assert_eq!(logs, found);

    let mut run = with_a_leader_cut_off();
    assert_eq!(run.limit(), None, "not before the healed period");
    run.play().unwrap();
    // 20E, n times W, 2 times (heartbeat_ticks + R), and R times (t + b + 3).
    let r = 3; // 2D + 2S = 1.5 ticks, rounded up, plus 1.
    let t = 2; // The terms 1 and 2.
    let b = 6; // From index 6, the lowest applied, to 17 in batches of 2, rounded up.
    let ticks = 20 * 10 + 3 * 8 + 2 * (2 + r) + r * (t + b + 3);
    assert_eq!(ticks, 267);
    assert_eq!(run.limit(), Some(ticks * TICK));
}

/// Node 1, a follower, crashes at tick 40, and its restart would come long after the run.
fn with_a_node_down() -> Sim {
    let mut settings = Settings::script(3);
    settings.heartbeat_ticks = 2;
    settings.election_ticks = 10;
    settings.max_batch_entries = 2;
    settings.faulty_ticks = 100;
    let crash = Fault::Crash {
        target: Target::Node(NodeId(1)),
        power: false,
        k: 0,
        restart_after: 10_000 * TICK,
        second: None,
    };
    let mut sim = Sim::with_schedule(SEED, settings, vec![entry(0, 40, crash)]).unwrap();
    sim.seed_commands();
    sim
}

/// Sim 8.3: *t* and *b* are taken after the nodes that were down have started. A node that
/// has just started has applied nothing.
#[test]
fn a_node_that_was_down_counts_for_the_limit() {
    let mut twin = with_a_node_down();
    twin.run_until(100 * TICK, |_| false).unwrap();
    assert!(twin.status(NodeId(1)).is_none(), "node 1 is down");
    // The terms, the last index and the applied index of the two that run.
    let others: Vec<(Vec<u64>, u64, u64)> = [2, 3]
        .map(|node| {
            let view = twin.view(NodeId(node)).unwrap();
            let mut terms: Vec<u64> = view.entries.iter().map(|e| e.term.0).collect();
            terms.dedup();
            let last = view.entries.last().map_or(0, |e| e.index.0);
            (terms, last, view.sm_applied.0)
        })
        .to_vec();
    assert_eq!(others, [(vec![1], 19, 18), (vec![1], 18, 18)]);

    let mut run = with_a_node_down();
    run.play().unwrap();
    // 20E, n times W, 2 times (heartbeat_ticks + R), and R times (t + b + 3).
    let r = 3; // 2D + 2S = 1.5 ticks, rounded up, plus 1.
    let t = 1; // Only term 1.
    // From index 0, applied on node 1 after its start, to 19 in batches of 2, rounded up.
    // Without node 1 it would be 1, from 18 to 19.
    let b = 10;
    let ticks = 20 * 10 + 3 * 8 + 2 * (2 + r) + r * (t + b + 3);
    assert_eq!(ticks, 276);
    assert_eq!(run.limit(), Some(ticks * TICK));
}

/// The commands that the healed period gave: the place of the event in the trace, the node
/// that got it, and the command.
fn last_commands(sim: &Sim) -> Vec<(usize, NodeId, Vec<u8>)> {
    let events = sim.trace().events().iter().enumerate();
    events
        .skip_while(|(_, t)| t.event != Event::Part { part: Part::Healed })
        .filter_map(|(place, t)| match &t.event {
            Event::Feed {
                node,
                input: Some(Input::Propose { command, .. }),
                ..
            } => Some((place, *node, command.clone())),
            _ => None,
        })
        .collect()
}

/// The nodes whose state machine has applied this command.
fn applied_by(sim: &Sim, command: &[u8]) -> Vec<u64> {
    [1, 2, 3]
        .into_iter()
        .filter(|&node| {
            let view = sim.view(NodeId(node)).unwrap();
            view.entries.iter().any(|entry| {
                entry.index <= view.sm_applied
                    && matches!(&entry.payload, Payload::Command(one) if one == command)
            })
        })
        .collect()
}

#[test]
fn a_leader_without_progress_in_time_is_its_own_failure() {
    let mut run = sim(200, Vec::new());
    // A commit takes two syncs and two messages, which is more than half a tick.
    run.healed_limit = Some(TICK / 2);
    assert_eq!(run.play(), Err(Failure::NoProgress { limit: TICK / 2 }));
}

#[test]
fn after_a_partition_the_last_command_reaches_every_node() {
    let mut settings = Settings::script(3);
    settings.switch = vec![true; 3];
    settings.max_batch_entries = 1;
    settings.faulty_ticks = 100;
    let cut = entry(0, 0, alone(1));
    let mut run = Sim::with_schedule(SEED, settings, vec![cut]).unwrap();
    run.seed_commands();
    run.play().unwrap();
    let commands = last_commands(&run);
    let (_, _, last) = commands.last().expect("a last command");
    // At once, with no further run: node 1 was far behind the other two.
    assert_eq!(applied_by(&run, last), [1, 2, 3]);
}

#[test]
fn a_new_leader_gets_a_new_last_command() {
    let mut run = sim(200, Vec::new());
    run.run_until(200 * TICK, |_| false).unwrap();
    let old = run.leader().unwrap();
    let term = run.status(old).unwrap().term;
    // Each call loses one message, so there is one for every message until a new leader.
    for _ in 0..1000 {
        run.drop_next(move |message| {
            (message.from, message.term) == (old, term)
                && matches!(message.body, Body::AppendEntries { .. })
        });
    }
    run.play().unwrap();
    let commands = last_commands(&run);
    let [(_, first_node, first), (place, node, last)] = &commands[..] else {
        panic!("{commands:?}");
    };
    assert_eq!(*first_node, old);
    assert_ne!(*node, old);
    assert_ne!(first, last);
    // The situation was reached: until the new leader got its command, the first one was on
    // no other node.
    let reached = run.trace().events()[..*place].iter().any(|t| {
        let Event::Feed {
            node,
            input: Some(Input::Message(message)),
            ..
        } = &t.event
        else {
            return false;
        };
        let Body::AppendEntries { entries, .. } = &message.body else {
            return false;
        };
        let carries = |entry: &crabraft_core::Entry| {
            matches!(&entry.payload, Payload::Command(one) if one == first)
        };
        *node != old && entries.iter().any(carries)
    });
    assert!(!reached);
    assert_eq!(applied_by(&run, last), [1, 2, 3]);
}

/// The share of the limit that the run of a seed used, in per cent and rounded up, read from
/// the trace: the demand is met when the part *End* begins.
fn share(seed: u64) -> u64 {
    let mut slot = None;
    run_into(seed, &mut slot).unwrap();
    let run = slot.unwrap();
    let began = |part| times(&run, |e| *e == Event::Part { part })[0];
    let used = began(Part::End) - began(Part::Healed);
    (used * 100).div_ceil(run.limit().unwrap())
}

#[test]
fn the_sweep_prints_the_largest_share_of_the_limit() {
    let (percent, seed) = [0, 4, 8, 12]
        .map(|seed| (share(seed), seed))
        .into_iter()
        .max_by_key(|&(percent, seed)| (percent, std::cmp::Reverse(seed)))
        .unwrap();
    let env = Env::default();
    let lines = sweep_with(0, 16, &env, &[], run_into).lines();
    let expected =
        format!("sweep_0: the largest share of L of one run: {percent} % of seed {seed}");
    assert!(lines.contains(&expected), "{expected}: {lines:#?}");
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

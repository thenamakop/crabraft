//! What the entries of a schedule do to a run (Sim 6.2, 6.3). Every run has three nodes and
//! the settings of a script: each first tick after 1,000 units, a calm delay of at most 500
//! and a sync of 250. The network looks its fates up, so a run with an entry is the run
//! without it up to the time at which the entry begins.

use std::collections::BTreeSet;

use crabraft_core::{Config, ENTRY_OVERHEAD, MAX_COMMAND_BYTES, NodeId, Restored};
use crabraft_node::Answer;
use crabraft_sim::Sim;
use crabraft_sim::rng::{Draws, below, draws, entry_stream};
use crabraft_sim::schedule::{Entry, Fault, Shape, Target};
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::{Event, Way};
use crabraft_storage::Operation;

const SEED: u64 = 7;
/// By then a calm run has a leader and sends a heartbeat every tick.
const T: u64 = 30 * TICK;

fn entry(number: u64, at: u64, fault: Fault) -> Entry {
    Entry { number, at, fault }
}

fn sim(entries: Vec<Entry>) -> Sim {
    Sim::with_schedule(SEED, Settings::script(3), entries).unwrap()
}

fn run(entries: Vec<Entry>, until: u64) -> Sim {
    let mut sim = sim(entries);
    sim.run_until(until, |_| false).unwrap();
    sim
}

/// The leader of a calm run at `T`, and a follower.
fn roles() -> (NodeId, NodeId) {
    let leader = run(Vec::new(), T).leader().unwrap();
    let follower = (1..=3).map(NodeId).find(|&node| node != leader).unwrap();
    (leader, follower)
}

#[derive(Clone, Copy, Debug)]
struct Sent {
    at: u64,
    number: u64,
    from: NodeId,
    to: NodeId,
    way: Way,
    arrival: Option<u64>,
    copy: Option<u64>,
}

fn sends(sim: &Sim) -> Vec<Sent> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match &traced.event {
            Event::Send {
                number,
                message,
                way,
                arrival,
                copy_arrival,
            } => Some(Sent {
                at: traced.time,
                number: *number,
                from: message.from,
                to: message.to,
                way: *way,
                arrival: *arrival,
                copy: *copy_arrival,
            }),
            _ => None,
        })
        .collect()
}

/// What is sent on one link from `begin` to before `end`. There is something.
fn on_link(sim: &Sim, from: NodeId, to: NodeId, begin: u64, end: u64) -> Vec<Sent> {
    let found: Vec<Sent> = sends(sim)
        .into_iter()
        .filter(|s| s.from == from && s.to == to && (begin..end).contains(&s.at))
        .collect();
    assert!(!found.is_empty(), "nothing sent from {from:?} to {to:?}");
    found
}

/// When message `number` arrived, and whether as a copy, in order.
fn arrivals(sim: &Sim, number: u64) -> Vec<(u64, bool)> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match traced.event {
            Event::Arrive {
                number: one, copy, ..
            } if one == number => Some((traced.time, copy)),
            _ => None,
        })
        .collect()
}

/// Whether the node got message `number` when it arrived.
fn queued(sim: &Sim, number: u64) -> Option<bool> {
    let mut events = sim.trace().events().iter();
    events.find_map(|traced| match traced.event {
        Event::Arrive {
            number: one,
            queued,
            ..
        } if one == number => Some(queued),
        _ => None,
    })
}

/// The entries that have had their first effect.
fn effects(sim: &Sim) -> Vec<u64> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match traced.event {
            Event::FirstEffect { entry } => Some(entry),
            _ => None,
        })
        .collect()
}

/// The node that each entry chose.
fn chosen(sim: &Sim) -> Vec<Option<NodeId>> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match traced.event {
            Event::EntryBegins { node, .. } => Some(node),
            _ => None,
        })
        .collect()
}

/// The times of the events of one node that `of` picks.
fn times(sim: &Sim, of: impl Fn(&Event) -> bool) -> Vec<u64> {
    let events = sim.trace().events().iter();
    events.filter(|t| of(&t.event)).map(|t| t.time).collect()
}

fn stores(sim: &Sim, one: NodeId) -> Vec<u64> {
    times(
        sim,
        |e| matches!(e, Event::Store { node, .. } if *node == one),
    )
}

fn advances(sim: &Sim, one: NodeId) -> Vec<u64> {
    times(
        sim,
        |e| matches!(e, Event::Advance { node, .. } if *node == one),
    )
}

/// The draws of one send, looked up as the network does it.
fn looked_up(sim: &Sim, sent: Sent) -> Draws {
    let place = sends(sim)
        .iter()
        .filter(|s| (s.from, s.to, s.at) == (sent.from, sent.to, sent.at))
        .position(|s| s.number == sent.number)
        .unwrap();
    draws(SEED, sent.from, sent.to, sent.at, place as u64)
}

/// At least one unit and at most `max`.
fn delay(x: u64, max: u64) -> u64 {
    1 + u64::try_from((u128::from(x) * u128::from(max)) >> 64).unwrap()
}

fn partition(number: u64, at: u64, shape: Shape, node: NodeId, ticks: u64) -> Entry {
    let order = [1, 2, 3].map(NodeId).to_vec();
    let fault = Fault::Partition {
        shape,
        flag: true,
        order,
        target: Target::Node(node),
        duration: ticks * TICK,
    };
    entry(number, at, fault)
}

fn weather(number: u64, at: u64, loss: u64, doubling: u64, delay_max: u64, ticks: u64) -> Entry {
    let fault = Fault::Weather {
        link: None,
        duration: ticks * TICK,
        loss,
        doubling,
        delay_max,
    };
    entry(number, at, fault)
}

fn hold(number: u64, at: u64, (from, to): (NodeId, NodeId), all: bool, ticks: u64) -> Entry {
    let fault = Fault::Hold {
        from,
        to,
        duration: ticks * TICK,
        all,
    };
    entry(number, at, fault)
}

fn pause(number: u64, at: u64, target: Target, duration: u64) -> Entry {
    entry(number, at, Fault::Pause { target, duration })
}

fn slow_disk(number: u64, at: u64, node: NodeId, sync_time: u64, duration: u64) -> Entry {
    let target = Target::Node(node);
    let fault = Fault::SlowDisk {
        target,
        duration,
        sync_time,
    };
    entry(number, at, fault)
}

#[test]
fn no_message_arrives_over_a_cut_link() {
    let (leader, follower) = roles();
    let sim = run(
        vec![partition(0, T, Shape::Alone, follower, 20)],
        T + 25 * TICK,
    );
    let during = sends(&sim)
        .into_iter()
        .filter(|s| (T..T + 20 * TICK).contains(&s.at));
    let mut cut = 0;
    for sent in during {
        let over = sent.from == follower || sent.to == follower;
        assert_eq!(sent.way == Way::Cut, over, "{sent:?}");
        if over {
            cut += 1;
            assert_eq!(arrivals(&sim, sent.number), []);
        }
    }
    assert!(cut > 10, "{cut}");
    assert_eq!(effects(&sim), [0]);
    assert_eq!(chosen(&sim), [Some(follower)]);
    let after = on_link(&sim, leader, follower, T + 20 * TICK, T + 25 * TICK);
    assert!(after.iter().all(|s| s.way == Way::OnItsWay));
}

#[test]
fn cut_comes_before_the_fate() {
    let (leader, follower) = roles();
    // Every message would be lost by its fate.
    let entries = vec![
        weather(0, T, 1000, 0, 500, 5),
        partition(1, T, Shape::Alone, follower, 5),
    ];
    let sim = run(entries, T + 5 * TICK);
    let cut = on_link(&sim, leader, follower, T, T + 5 * TICK);
    assert!(cut.iter().all(|s| s.way == Way::Cut), "{cut:?}");
    let other = (1..=3)
        .map(NodeId)
        .find(|&n| n != leader && n != follower)
        .unwrap();
    let lost = on_link(&sim, leader, other, T, T + 5 * TICK);
    assert!(lost.iter().all(|s| s.way == Way::Lost), "{lost:?}");
}

#[test]
fn a_message_under_way_arrives_after_a_cut() {
    let (leader, follower) = roles();
    let calm = run(Vec::new(), T + 5 * TICK);
    let first = on_link(&calm, leader, follower, T, T + 5 * TICK)[0];
    let arrival = first.arrival.unwrap();
    assert!(arrival > first.at + 1);
    let cut = partition(0, first.at + 1, Shape::Alone, follower, 5);
    let sim = run(vec![cut], T + 5 * TICK);
    assert_eq!(arrivals(&sim, first.number), [(arrival, false)]);
    assert_eq!(queued(&sim, first.number), Some(true));
}

#[test]
fn weather_loses_doubles_and_delays() {
    let end = T + 50 * TICK;
    let sim = run(vec![weather(0, T, 300, 300, 5000, 50)], end + 5 * TICK);
    let during: Vec<Sent> = sends(&sim)
        .into_iter()
        .filter(|s| (T..end).contains(&s.at))
        .collect();
    let lost = during.iter().filter(|s| s.way == Way::Lost).count();
    let doubled = during.iter().filter(|s| s.copy.is_some()).count();
    let late = during
        .iter()
        .filter(|s| s.arrival.is_some_and(|a| a > s.at + 500))
        .count();
    assert!(
        lost > 0 && doubled > 0 && late > 0,
        "{lost} {doubled} {late}"
    );
    for &sent in &during {
        let draws = looked_up(&sim, sent);
        match sent.way {
            Way::Lost => assert_eq!(arrivals(&sim, sent.number), []),
            _ => assert_eq!(sent.arrival, Some(sent.at + delay(draws.delay, 5000))),
        }
        if let Some(copy) = sent.copy {
            assert_eq!(copy, sent.at + delay(draws.copy_delay, 5000));
            let mut both = [(sent.arrival.unwrap(), false), (copy, true)];
            both.sort_unstable();
            assert_eq!(arrivals(&sim, sent.number), both);
        }
    }
    let after: Vec<Sent> = sends(&sim).into_iter().filter(|s| s.at >= end).collect();
    assert!(!after.is_empty());
    assert!(
        after.iter().all(|s| s.way == Way::OnItsWay
            && s.copy.is_none()
            && s.arrival.unwrap() <= s.at + 500)
    );
    assert_eq!(effects(&sim), [0]);
}

#[test]
fn weather_of_one_link_leaves_the_others_calm() {
    let (leader, follower) = roles();
    let fault = Fault::Weather {
        link: Some((leader, follower)),
        duration: 10 * TICK,
        loss: 1000,
        doubling: 0,
        delay_max: 500,
    };
    let sim = run(vec![entry(0, T, fault)], T + 10 * TICK);
    let during = sends(&sim).into_iter();
    for sent in during.filter(|s| (T..T + 10 * TICK).contains(&s.at)) {
        let held = (sent.from, sent.to) == (leader, follower);
        assert_eq!(sent.way == Way::Lost, held, "{sent:?}");
    }
}

#[test]
fn a_hold_of_all_delays_the_message() {
    let (leader, follower) = roles();
    let end = T + 10 * TICK;
    let sim = run(
        vec![hold(0, T, (leader, follower), true, 10)],
        end + 5 * TICK,
    );
    for sent in on_link(&sim, leader, follower, T, end) {
        assert_eq!((sent.way, sent.arrival, sent.copy), (Way::Held, None, None));
        let at = end + delay(looked_up(&sim, sent).held_delay, 500);
        assert_eq!(arrivals(&sim, sent.number), [(at, false)]);
    }
    let other = (1..=3)
        .map(NodeId)
        .find(|&n| n != leader && n != follower)
        .unwrap();
    let free = on_link(&sim, leader, other, T, end);
    assert!(free.iter().all(|s| s.way == Way::OnItsWay), "one link");
    let after = on_link(&sim, leader, follower, end, end + 5 * TICK);
    assert!(after.iter().all(|s| s.way == Way::OnItsWay));
    assert_eq!(effects(&sim), [0]);
}

#[test]
fn a_hold_of_copies_delivers_and_delivers_again() {
    let (leader, follower) = roles();
    let end = T + 10 * TICK;
    let sim = run(
        vec![hold(0, T, (leader, follower), false, 10)],
        end + 5 * TICK,
    );
    for sent in on_link(&sim, leader, follower, T, end) {
        assert_eq!((sent.way, sent.copy), (Way::OnItsWay, None));
        let again = end + delay(looked_up(&sim, sent).held_delay, 500);
        let expected = [(sent.arrival.unwrap(), false), (again, true)];
        assert_eq!(arrivals(&sim, sent.number), expected);
    }
    assert_eq!(effects(&sim), [0]);
}

#[test]
fn all_beats_copies() {
    let (leader, follower) = roles();
    let link = (leader, follower);
    let end = T + 10 * TICK;
    let entries = vec![hold(0, T, link, true, 10), hold(1, T, link, false, 10)];
    let sim = run(entries, end + 5 * TICK);
    for sent in on_link(&sim, leader, follower, T, end) {
        assert_eq!(sent.way, Way::Held);
        assert_eq!(arrivals(&sim, sent.number).len(), 1);
    }
    assert_eq!(effects(&sim), [0]);
}

#[test]
fn overlapping_holds_release_when_the_last_one_ends() {
    let (leader, follower) = roles();
    let link = (leader, follower);
    let end = T + 20 * TICK;
    let entries = vec![
        hold(0, T, link, true, 10),
        hold(1, T + 5 * TICK, link, true, 15),
    ];
    let sim = run(entries, end + 5 * TICK);
    for sent in on_link(&sim, leader, follower, T, end) {
        let at = end + delay(looked_up(&sim, sent).held_delay, 500);
        assert_eq!(arrivals(&sim, sent.number), [(at, false)], "{sent:?}");
    }
}

#[test]
fn a_hold_of_all_ends_while_a_hold_of_copies_goes_on() {
    let (leader, follower) = roles();
    let link = (leader, follower);
    let (first, last) = (T + 10 * TICK, T + 20 * TICK);
    let entries = vec![
        hold(0, T, link, true, 10),
        hold(1, T + 5 * TICK, link, false, 15),
    ];
    let sim = run(entries, last + 5 * TICK);
    // What "all" held goes when "all" ends, without a copy.
    for sent in on_link(&sim, leader, follower, T, first) {
        assert_eq!(sent.way, Way::Held);
        let at = first + delay(looked_up(&sim, sent).held_delay, 500);
        assert_eq!(arrivals(&sim, sent.number), [(at, false)], "{sent:?}");
    }
    // What "copies" held waits for the end of "copies".
    for sent in on_link(&sim, leader, follower, first, last) {
        let again = last + delay(looked_up(&sim, sent).held_delay, 500);
        let expected = [(sent.arrival.unwrap(), false), (again, true)];
        assert_eq!(arrivals(&sim, sent.number), expected, "{sent:?}");
    }
}

#[test]
fn a_doubled_message_under_a_hold_of_copies_arrives_three_times() {
    let (leader, follower) = roles();
    let end = T + 10 * TICK;
    let entries = vec![
        weather(0, T, 0, 1000, 2000, 10),
        hold(1, T, (leader, follower), false, 10),
    ];
    let sim = run(entries, end + 5 * TICK);
    for sent in on_link(&sim, leader, follower, T, end) {
        let draws = looked_up(&sim, sent);
        let message = sent.at + delay(draws.delay, 2000);
        let copy = sent.at + delay(draws.copy_delay, 2000);
        assert_eq!(
            (sent.way, sent.arrival, sent.copy),
            (Way::OnItsWay, Some(message), Some(copy))
        );
        let mut expected = vec![
            (message, false),
            (copy, true),
            (end + delay(draws.held_delay, 500), true),
        ];
        expected.sort_unstable();
        assert_eq!(arrivals(&sim, sent.number), expected, "{sent:?}");
    }
}

#[test]
fn a_doubled_message_under_a_hold_of_all_arrives_twice() {
    let (leader, follower) = roles();
    let end = T + 10 * TICK;
    let entries = vec![
        weather(0, T, 0, 1000, 2000, 10),
        hold(1, T, (leader, follower), true, 10),
    ];
    let sim = run(entries, end + 5 * TICK);
    for sent in on_link(&sim, leader, follower, T, end) {
        let draws = looked_up(&sim, sent);
        assert_eq!((sent.way, sent.arrival, sent.copy), (Way::Held, None, None));
        let mut expected = vec![
            (end + delay(draws.held_delay, 500), false),
            (end + delay(draws.copy_delay, 500), true),
        ];
        expected.sort_unstable();
        assert_eq!(arrivals(&sim, sent.number), expected, "{sent:?}");
    }
}

#[test]
fn a_cut_or_lost_message_has_no_extra_copy() {
    let (leader, follower) = roles();
    let link = (leader, follower);
    let end = T + 5 * TICK;
    for (fault, way) in [
        (partition(1, T, Shape::Alone, follower, 5), Way::Cut),
        (weather(1, T, 1000, 0, 500, 5), Way::Lost),
    ] {
        let sim = run(vec![hold(0, T, link, false, 5), fault], end + 5 * TICK);
        for sent in on_link(&sim, leader, follower, T, end) {
            assert_eq!((sent.way, sent.arrival), (way, None));
            assert_eq!(arrivals(&sim, sent.number), []);
        }
        assert!(!effects(&sim).contains(&0), "the hold kept nothing back");
    }
}

#[test]
fn the_leader_is_chosen_when_the_entry_begins() {
    let (leader, _) = roles();
    let sim = run(vec![pause(0, T, Target::Leader, 2 * TICK)], T + 3 * TICK);
    assert_eq!(chosen(&sim), [Some(leader)]);
    assert_eq!(effects(&sim), [0]);
}

#[test]
fn without_a_leader_the_entry_has_no_effect() {
    let entries = vec![pause(0, 100, Target::Leader, 5 * TICK)];
    let sim = run(entries, 7 * TICK);
    assert_eq!(chosen(&sim), [None]);
    assert_eq!(effects(&sim), []);
}

/// The node of the first store of a calm run, and its time.
fn first_store() -> (NodeId, u64) {
    let calm = run(Vec::new(), T);
    let events = calm.trace().events().iter();
    let mut stores = events.filter_map(|t| match t.event {
        Event::Store { node, .. } => Some((node, t.time)),
        _ => None,
    });
    stores.next().unwrap()
}

#[test]
fn a_slow_disk_does_not_change_a_sync_that_runs() {
    let (node, store) = first_store();
    assert_eq!(advances(&run(Vec::new(), T), node)[0], store + 250);
    // It begins while the sync runs.
    let later = run(vec![slow_disk(0, store + 1, node, 3000, 2 * TICK)], T);
    assert_eq!(advances(&later, node)[0], store + 250);
    // It ends while the sync runs.
    let over = run(vec![slow_disk(0, 0, node, 3000, store + 1)], T);
    assert_eq!(stores(&over, node)[0], store);
    assert_eq!(advances(&over, node)[0], store + 3000);
    assert_eq!(effects(&over), [0]);
}

#[test]
fn a_sync_ends_during_a_pause_and_the_steps_wait() {
    let (node, store) = first_store();
    let begin = store + 1;
    let entries = vec![pause(0, begin, Target::Node(node), 5 * TICK)];
    let sim = run(entries, T);
    assert_eq!(stores(&sim, node)[0], store);
    assert_eq!(advances(&sim, node)[0], begin + 5 * TICK);
    assert_eq!(effects(&sim), [0]);
}

#[test]
fn a_new_tick_rate_starts_with_the_next_tick_that_is_scheduled() {
    let node = NodeId(1);
    let fault = Fault::TickRate {
        target: Target::Node(node),
        duration: 20 * TICK,
        period: 2000,
    };
    let sim = run(vec![entry(0, 1500, fault)], 7 * TICK);
    let ticks = times(
        &sim,
        |e| matches!(e, Event::Feed { node: one, input: None, .. } if *one == node),
    );
    // The tick at 2,000 was waiting when the entry began.
    assert_eq!(ticks, [1000, 2000, 4000, 6000]);
    assert_eq!(effects(&sim), [0]);
}

#[test]
fn an_entry_ends_and_the_trace_says_so() {
    let sim = run(
        vec![pause(3, T, Target::Node(NodeId(1)), TICK)],
        T + 2 * TICK,
    );
    let marks: BTreeSet<(u64, u64)> = sim
        .trace()
        .events()
        .iter()
        .filter_map(|t| match t.event {
            Event::EntryBegins { entry, .. } | Event::EntryEnds { entry } => Some((t.time, entry)),
            _ => None,
        })
        .collect();
    assert_eq!(marks, BTreeSet::from([(T, 3), (T + TICK, 3)]));
}

#[test]
fn a_node_that_is_down_loses_it_and_a_restarted_one_gets_it() {
    let (leader, follower) = roles();
    let calm = run(Vec::new(), T + 5 * TICK);
    let first = on_link(&calm, leader, follower, T, T + 5 * TICK)[0];
    let arrival = first.arrival.unwrap();
    for restart in [false, true] {
        let mut sim = run(Vec::new(), first.at);
        sim.crash(follower, false, 0);
        if restart {
            sim.start_again(follower).unwrap();
        }
        sim.run_until(arrival, |_| false).unwrap();
        assert_eq!(queued(&sim, first.number), Some(restart));
    }
}

/// A number of an entry whose stream says this: the operation at the crash is done or not,
/// and an unsynced record survives a power failure or not. The first two numbers that the
/// stream draws after the core seeds, in this order.
fn number_with(done: bool, keep: bool) -> u64 {
    (0..1000)
        .find(|&number| {
            let (_, _, mut details) = entry_stream(SEED, number);
            let drawn = (below(&mut details, 2) == 1, below(&mut details, 2) == 1);
            drawn == (done, keep)
        })
        .unwrap()
}

fn crash(number: u64, at: u64, node: NodeId, power: bool, k: u64, ticks: u64) -> Entry {
    let fault = Fault::Crash {
        target: Target::Node(node),
        power,
        k,
        restart_after: ticks * TICK,
        second: None,
    };
    entry(number, at, fault)
}

#[derive(Debug, PartialEq, Eq)]
struct Crashed {
    at: u64,
    number: u64,
    node: NodeId,
    entry: u64,
    operation: Option<(u64, Operation)>,
}

fn crashes(sim: &Sim) -> Vec<Crashed> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match traced.event {
            Event::Crash {
                node,
                entry,
                operation,
                ..
            } => Some(Crashed {
                at: traced.time,
                number: traced.number,
                node,
                entry,
                operation,
            }),
            _ => None,
        })
        .collect()
}

/// What a power failure would leave of a node, and what a start would find now.
fn kept(sim: &Sim, node: NodeId) -> (Restored, Restored) {
    (sim.durable(node).unwrap(), sim.found(node).unwrap())
}

/// The answers, each with the number of its event.
fn answers(sim: &Sim) -> Vec<(u64, Answer)> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match traced.event {
            Event::Answer { answer, .. } => Some((traced.number, answer)),
            _ => None,
        })
        .collect()
}

#[test]
fn a_killed_process_keeps_its_unsynced_record() {
    let (node, store) = first_store();
    // The write is the first operation of the node, the sync its second one.
    let entry = crash(number_with(false, false), 0, node, false, 2, 5);
    let mut sim = run(vec![entry], store);
    assert_eq!(sim.status(node), None);
    let (durable, found) = kept(&sim, node);
    assert_eq!(durable, Restored::default());
    assert_ne!(found, durable, "the record is written and not synced");
    assert_eq!(crashes(&sim)[0].operation, Some((3, Operation::Sync)));
    sim.run_until(store + 5 * TICK, |_| false).unwrap();
    assert!(sim.status(node).is_some());
    assert_eq!(sim.durable(node), Some(found), "the start has synced it");
}

#[test]
fn a_power_failure_can_drop_it() {
    let (node, store) = first_store();
    for keep in [false, true] {
        let entry = crash(number_with(false, keep), 0, node, true, 2, 5);
        let sim = run(vec![entry], store);
        let (durable, found) = kept(&sim, node);
        assert_eq!(durable, found, "keep {keep}");
        assert_eq!(durable != Restored::default(), keep, "keep {keep}");
    }
}

#[test]
fn a_crash_of_a_node_that_is_down_begins_and_has_no_effect() {
    let (_, follower) = roles();
    let entries = vec![
        crash(0, T, follower, false, 0, 20),
        crash(1, T + TICK, follower, false, 0, 5),
    ];
    let mut sim = run(entries, T + 19 * TICK);
    assert_eq!(chosen(&sim), [Some(follower), Some(follower)]);
    assert_eq!(effects(&sim), [0]);
    assert_eq!(crashes(&sim).len(), 1);
    assert_eq!(sim.status(follower), None);
    sim.run_until(T + 20 * TICK, |_| false).unwrap();
    assert!(sim.status(follower).is_some(), "after its own time");
}

#[test]
fn a_waiting_crash_is_dropped_when_the_node_ends_for_another_reason() {
    let (_, follower) = roles();
    let waits = crash(0, T, follower, false, 30, 5);
    let alone = run(vec![waits.clone()], T + 100 * TICK);
    assert_eq!(crashes(&alone)[0].entry, 0, "it would get there");
    let entries = vec![waits, crash(1, T + TICK, follower, false, 0, 2)];
    let sim = run(entries, T + 100 * TICK);
    let ended: Vec<u64> = crashes(&sim).iter().map(|c| c.entry).collect();
    assert_eq!(ended, [1]);
    assert_eq!(effects(&sim), [1]);
}

#[test]
fn after_a_crash_at_the_first_message_no_later_one_enters() {
    let (leader, _) = roles();
    let calm = run(Vec::new(), T + TICK);
    let round: Vec<Sent> = sends(&calm)
        .into_iter()
        .filter(|s| s.from == leader && s.at == T)
        .collect();
    assert_eq!(round.len(), 2, "one heartbeat for each follower");
    for (done, left) in [(false, 0), (true, 1)] {
        let entry = crash(number_with(done, false), T, leader, false, 1, 100);
        let sim = run(vec![entry], T + 5 * TICK);
        let sent = sends(&sim)
            .into_iter()
            .filter(|s| s.from == leader && s.at >= T)
            .count();
        assert_eq!(sent, left, "done {done}");
        assert_eq!(crashes(&sim)[0].operation.unwrap().1, Operation::Message);
    }
}

#[test]
fn a_message_sent_before_a_crash_is_checked() {
    let (node, _) = first_store();
    let entry = crash(number_with(true, false), 0, node, false, 3, 5);
    let sim = run(vec![entry], 20 * TICK);
    let crashed = &crashes(&sim)[0];
    let events = sim.trace().events().iter();
    let sent: Vec<u64> = events
        .filter(|t| t.time == crashed.at)
        .filter_map(|t| match &t.event {
            Event::Send { message, .. } if message.from == node => Some(t.number),
            _ => None,
        })
        .collect();
    assert_eq!(sent.len(), 1, "the first of two vote requests");
    assert!(sent[0] < crashed.number);
}

#[test]
fn a_vote_that_leaves_in_a_crash_is_in_the_record() {
    let calm = run(Vec::new(), T);
    let events = calm.trace().events().iter();
    let mut replies = events.filter_map(|t| match &t.event {
        Event::Send { message, .. } => match message.body {
            crabraft_core::Body::VoteReply { granted: true } => {
                Some((message.from, message.to, message.term, t.time))
            }
            _ => None,
        },
        _ => None,
    });
    let (voter, candidate, term, at) = replies.next().unwrap();
    // Its write, its sync, and then the reply.
    for (done, known) in [(false, None), (true, Some(candidate))] {
        let entry = crash(number_with(done, false), 0, voter, false, 3, 100);
        let sim = run(vec![entry], at);
        assert_eq!(crashes(&sim)[0].operation, Some((4, Operation::Message)));
        assert_eq!(sim.record().vote(voter, term), known, "done {done}");
    }
}

#[test]
fn an_answer_before_a_crash_is_in_the_trace() {
    let (leader, follower) = roles();
    let mut sim = run(Vec::new(), T);
    // The answer, and then the reply to the next heartbeat.
    sim.crash(follower, false, 2);
    sim.propose(follower, vec![1]).unwrap();
    sim.run_until(T + 5 * TICK, |_| false).unwrap();
    let answer = Answer::NotLeader {
        leader: Some(leader),
    };
    let found = answers(&sim);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].1, answer);
    assert!(found[0].0 < crashes(&sim)[0].number);
}

#[test]
fn an_answer_at_a_crash_leaves_or_not_by_chance() {
    let (_, follower) = roles();
    for (done, left) in [(false, 0), (true, 1)] {
        let entry = crash(number_with(done, false), T, follower, false, 1, 100);
        let mut sim = run(vec![entry], T);
        sim.propose(follower, vec![1]).unwrap();
        let crashed = &crashes(&sim)[0];
        assert_eq!(crashed.operation.unwrap().1, Operation::Answer);
        let found = answers(&sim);
        assert_eq!(found.len(), left, "done {done}");
        assert!(found.iter().all(|&(number, _)| number < crashed.number));
        // The step of the crash has no event of its own.
        let fed = sim.trace().events().iter().any(|t| {
            matches!(&t.event, Event::Feed { node, input: Some(crabraft_node::Input::Propose { .. }), .. } if *node == follower)
        });
        assert!(!fed);
    }
}

#[test]
fn a_restart_takes_its_seed_from_the_entry() {
    let (_, follower) = roles();
    let timeout = |core_seed| {
        let config = Config {
            id: follower,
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
    let expected = [5, 9].map(|number| timeout(entry_stream(SEED, number).0));
    assert_ne!(
        expected[0], expected[1],
        "the two numbers can be told apart"
    );
    for (number, expected) in [5, 9].into_iter().zip(expected) {
        let entry = crash(number, T, follower, false, 0, 2);
        let sim = run(vec![entry], T + 2 * TICK);
        assert_eq!(sim.status(follower).unwrap().timeout, expected);
    }
}

#[test]
fn a_script_numbers_its_crashes_from_0() {
    let mut sim = run(Vec::new(), T);
    sim.crash(NodeId(1), false, 0);
    sim.start_again(NodeId(1)).unwrap();
    sim.crash(NodeId(2), true, 0);
    let numbers: Vec<(NodeId, u64)> = crashes(&sim).iter().map(|c| (c.node, c.entry)).collect();
    assert_eq!(numbers, [(NodeId(1), 0), (NodeId(2), 1)]);
    assert_eq!(effects(&sim), [], "a script has no entries");
}

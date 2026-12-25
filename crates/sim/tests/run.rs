//! Runs from a seed, and a script with a fixed order of events.

use crabraft_core::{Body, Message};
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::{Failure, Outcome, Sent, Sim};

/// The run of a seed without its faults.
fn calm(seed: u64) -> Result<Outcome, Failure> {
    Sim::new(seed, Settings::draw(seed))?.play()
}

#[test]
fn a_seed_elects_a_leader() {
    assert!(calm(1).unwrap().leader_elected);
}

/// So a run without a leader can't hide behind a switch that no seed draws.
#[test]
fn the_seeds_0_to_99_draw_every_switch_mode() {
    let switches: Vec<Vec<bool>> = (0..100).map(|seed| Settings::draw(seed).switch).collect();
    assert!(switches.iter().any(|switch| switch.iter().all(|&on| on)));
    assert!(switches.iter().any(|switch| switch.iter().all(|&on| !on)));
    assert!(
        switches
            .iter()
            .any(|switch| switch.contains(&true) && switch.contains(&false))
    );
}

#[test]
fn the_seeds_0_to_99_each_elect_a_leader() {
    let without: Vec<(u64, String)> = (0..100)
        .filter_map(|seed| match calm(seed) {
            Ok(outcome) if outcome.leader_elected => None,
            other => Some((seed, format!("{other:?}"))),
        })
        .collect();
    assert_eq!(without, []);
}

/// Every message of a script of three nodes, with or without one lost heartbeat answer.
fn messages(drop: bool) -> Vec<Sent> {
    let mut sim = Sim::new(3, Settings::script(3)).unwrap();
    assert!(
        sim.run_until(100 * TICK, |sim| sim.leader().is_some())
            .unwrap()
    );
    let settled = sim.now() + 10 * TICK;
    sim.run_until(settled, |_| false).unwrap();
    if drop {
        sim.drop_next(|message: &Message| matches!(message.body, Body::AppendReply(_)));
    }
    sim.run_until(settled + 10 * TICK, |_| false).unwrap();
    sim.sent().to_vec()
}

#[test]
fn dropping_one_message_changes_no_other() {
    let (mut whole, mut cut) = (messages(false), messages(true));
    let lost: Vec<usize> = (0..cut.len())
        .filter(|&i| cut[i].arrival.is_none())
        .collect();
    assert_eq!(lost.len(), 1);
    assert_eq!(whole.len(), cut.len());
    whole.remove(lost[0]);
    cut.remove(lost[0]);
    assert_eq!(whole, cut);
}

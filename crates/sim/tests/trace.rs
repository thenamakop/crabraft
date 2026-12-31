//! One seed gives one trace: constants, the same run twice, and what the hash sees.

use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::{Event, Traced, first_difference};
use crabraft_sim::{Sim, run_into};

/// The hashes of the seeds from 0 to 15. A constant changes only in a commit that is meant to
/// change the product, the simulator, the generator or the trace format, and says which.
const HASHES: [u64; 16] = [
    0x7992_e3aa_5b4b_7b16,
    0xa211_648d_580c_86b9,
    0xd0c2_2920_d0dc_964a,
    0x76a9_5979_f105_8ce9,
    0xf00b_ff77_9233_9da0,
    0xcbef_8c91_4bc6_885b,
    0xaae1_1aa1_97c6_3819,
    0x7a3b_a87d_96f0_d111,
    0x1b79_04e8_8a86_eafb,
    0x0218_323e_1007_6e57,
    0x3950_025e_b3b7_157b,
    0x4664_9417_36e1_7dd8,
    0xcee8_02a9_17de_f036,
    0xf563_04d0_7153_6e71,
    0x2d24_1494_9412_7093,
    0xb225_4948_7313_eeab,
];

fn traced(seed: u64) -> Sim {
    let mut slot = None;
    run_into(seed, &mut slot).unwrap();
    slot.unwrap()
}

/// The seeds whose hash is not the constant.
fn wrong(constants: &[u64]) -> Vec<String> {
    (0u64..)
        .zip(constants)
        .filter_map(|(seed, &constant)| {
            let hash = traced(seed).trace().hash();
            (hash != constant).then(|| format!("seed {seed} gives {hash:#018x}"))
        })
        .collect()
}

/// Fails with the first event that differs.
fn assert_same(a: &[Traced], b: &[Traced]) {
    let at = first_difference(a, b);
    let shown = at.map(|at| (a.get(at), b.get(at)));
    assert_eq!(shown, None, "the two runs differ at event {at:?}");
}

/// A run without a leader has a stable hash too, so the constants alone can't show it.
#[test]
fn each_constant_seed_elects_a_leader() {
    for seed in 0..16 {
        let mut slot = None;
        let outcome = run_into(seed, &mut slot).unwrap();
        assert!(outcome.leader_elected, "seed {seed}");
        let switch = Settings::draw(seed).switch;
        println!("seed {seed}: {switch:?}");
    }
}

#[test]
fn sixteen_seeds_give_their_constants() {
    assert_eq!(wrong(&HASHES), Vec::<String>::new());
}

#[test]
fn a_wrong_constant_is_reported() {
    let right = traced(0).trace().hash();
    assert_eq!(wrong(&[right]), Vec::<String>::new());
    assert_eq!(wrong(&[right ^ 1]).len(), 1);
}

#[test]
fn a_seed_run_twice_gives_the_same_events() {
    for seed in 0..16 {
        let (first, second) = (traced(seed), traced(seed));
        assert_same(first.trace().events(), second.trace().events());
        assert_eq!(first.trace().hash(), second.trace().hash());
    }
}

/// Five nodes whose first ticks are equal, so that many events have the same time.
#[test]
fn equal_first_ticks_run_twice_give_the_same_events() {
    let play = || {
        let mut sim = Sim::new(5, Settings::script(5)).unwrap();
        sim.run_until(50 * TICK, |_| false).unwrap();
        sim
    };
    let (first, second) = (play(), play());
    let events = first.trace().events();
    let shared_times = events
        .windows(2)
        .filter(|pair| pair[0].time == pair[1].time);
    assert!(shared_times.count() > 100);
    assert_same(events, second.trace().events());
}

#[test]
fn other_core_seeds_give_another_hash() {
    let play = |offset: u64| {
        let mut sim = Sim::with_core_seeds(5, Settings::script(3), |id| offset + id.0).unwrap();
        sim.run_until(50 * TICK, |_| false).unwrap();
        sim.trace().hash()
    };
    assert_eq!(play(1), play(1));
    assert_ne!(play(1), play(1000));
}

#[test]
fn a_run_ends_its_trace_with_its_result() {
    for (max_events, passed) in [(None, true), (Some(5), false)] {
        let mut sim = Sim::new(0, Settings::script(3)).unwrap();
        sim.max_events = max_events.unwrap_or(sim.max_events);
        assert_eq!(sim.play().is_ok(), passed);
        let (last, before) = sim.trace().events().split_last().unwrap();
        let events = before.len() as u64;
        assert_eq!(last.event, Event::End { passed, events });
    }
}

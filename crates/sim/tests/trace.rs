//! One seed gives one trace: constants, the same run twice, and what the hash sees.

use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::{Event, Traced, first_difference};
use crabraft_sim::{Sim, run_into};

/// The hashes of the seeds from 0 to 15. A constant changes only in a commit that is meant to
/// change the product, the simulator, the generator or the trace format, and says which.
const HASHES: [u64; 16] = [
    0x6574_0432_2c16_9d43,
    0x0147_2275_31b3_58ef,
    0x42bc_3f29_9f65_692c,
    0x63d8_722f_a967_aa2d,
    0xf54d_eb1a_9b62_0dd4,
    0x7157_f5ce_43a9_287a,
    0x7315_cf59_1d10_1d38,
    0xc01a_d2f0_837c_e8f7,
    0x7344_e4a9_546a_759c,
    0xa57d_0c0a_2d35_767c,
    0x2ebb_a157_8046_e20c,
    0x9f71_2aa6_9695_2daf,
    0xb1f5_afc7_8709_2114,
    0x30b3_3181_958a_9706,
    0x68bd_46ce_de77_568b,
    0xe8d2_5fed_1584_5736,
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

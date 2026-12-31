//! What a sweep adds up, and that it fails if something it promises never happened (Sim 8.4).

use crabraft_core::NodeId;
use crabraft_sim::counts::{Counts, PROMISED, counts};
use crabraft_sim::schedule::{self, Entry, Fault, Shape, Target};
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::sweep::{Env, Report, sweep_with};
use crabraft_sim::{Failure, Outcome, Sim, run_into};

const SWEEP: Env = Env {
    seed: None,
    ci: false,
    hashes: None,
    first: None,
    seeds: None,
};

/// The counts of a run of three calm nodes with these faults.
fn run(entries: Vec<Entry>) -> Counts {
    let mut settings = Settings::script(3);
    settings.faulty_ticks = 100;
    let mut sim = Sim::with_schedule(7, settings, entries).unwrap();
    sim.play().unwrap();
    counts(sim.trace())
}

fn entries(faults: Vec<(u64, Fault)>) -> Vec<Entry> {
    (0..)
        .zip(faults)
        .map(|(number, (ticks, fault))| Entry {
            number,
            at: ticks * TICK,
            fault,
        })
        .collect()
}

fn pause(target: Target) -> Fault {
    Fault::Pause {
        target,
        duration: 5 * TICK,
    }
}

fn crash(node: u64, power: bool) -> Fault {
    Fault::Crash {
        target: Target::Node(NodeId(node)),
        power,
        k: 0,
        restart_after: 5 * TICK,
        second: None,
    }
}

fn halves() -> Fault {
    Fault::Partition {
        shape: Shape::Halves,
        flag: false,
        order: [1, 2, 3].map(NodeId).to_vec(),
        target: Target::Leader,
        duration: 30 * TICK,
    }
}

#[test]
fn each_fault_with_an_effect_is_counted_once() {
    let counts = run(entries(vec![
        (40, crash(1, false)),
        (50, crash(2, true)),
        (60, pause(Target::Node(NodeId(3)))),
        (70, halves()),
    ]));
    for name in ["killed", "power failure", "pause", "halves"] {
        assert_eq!(counts[name], 1, "{name}");
    }
    assert_eq!(counts["crash"], 2);
    assert!(counts["messages cut"] > 0);
    assert_eq!((counts["alone"], counts["weather"]), (0, 0));
}

#[test]
fn a_schedule_without_effects_gives_0_for_every_fault() {
    // At the start there is no leader, a calm weather changes nothing, and a disk and a tick
    // that are as slow as normal aren't slow.
    let calm = Fault::Weather {
        link: None,
        loss: 0,
        doubling: 0,
        delay_max: TICK / 2,
        duration: 50 * TICK,
    };
    let disk = Fault::SlowDisk {
        target: Target::Node(NodeId(1)),
        duration: 50 * TICK,
        sync_time: TICK / 4,
    };
    let rate = Fault::TickRate {
        target: Target::Node(NodeId(2)),
        duration: 50 * TICK,
        period: TICK,
    };
    let counts = run(entries(vec![
        (0, pause(Target::Leader)),
        (0, calm),
        (0, disk),
        (0, rate),
    ]));
    // All but the three switch modes and the seven counts of Raft.
    let faults = PROMISED.iter().skip(10);
    for name in faults {
        assert_eq!(counts[name], 0, "{name}");
    }
}

#[test]
fn the_sweep_prints_its_counts() {
    let report = sweep_with(0, 400, &SWEEP, PROMISED, run_into);
    let text = report.lines().join("\n");
    assert!(report.passed(), "{text}");
    for name in PROMISED {
        assert!(text.contains(&format!("{name} ")), "{name}: {text}");
    }
}

/// The run of a seed as the sweep makes it, without the pauses of its schedule.
fn without_pauses(seed: u64, slot: &mut Option<Sim>) -> Result<Outcome, Failure> {
    let settings = Settings::draw(seed);
    let mut schedule = schedule::draw(seed, &settings);
    schedule.retain(|entry| !matches!(entry.fault, Fault::Pause { .. }));
    let mut sim = Sim::with_schedule(seed, settings, schedule)?;
    sim.seed_commands();
    slot.insert(sim).play()
}

#[test]
fn a_sweep_with_pause_switched_off_fails() {
    let report: Report = sweep_with(0, 400, &SWEEP, PROMISED, without_pauses);
    assert_eq!(report.failures, []);
    assert!(!report.passed());
    let lines = report.lines();
    let missing: Vec<&String> = lines.iter().filter(|line| line.ends_with("is 0")).collect();
    assert_eq!(missing, ["sweep_0: the count of pause is 0"]);
}

#[test]
fn a_replay_demands_no_count() {
    let env = Env {
        seed: Some(7),
        ci: false,
        hashes: None,
        first: None,
        seeds: None,
    };
    let report = sweep_with(0, 1000, &env, PROMISED, run_into);
    let text = report.lines().join("\n");
    assert!(report.passed(), "{text}");
    assert!(!text.contains("is 0"), "{text}");
}

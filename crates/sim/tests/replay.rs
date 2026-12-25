//! What a failing sweep prints, and the replay of one seed.

use crabraft_core::NodeId;
use crabraft_sim::checks::{Property, Row, Violation};
use crabraft_sim::schedule::{Entry, Fault, Target};
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::sweep::{Env, Report, sweep_with};
use crabraft_sim::{Failure, Limit, Outcome, Plant, Sim, run_into, trace_file};

const SWEEP: Env = Env {
    seed: None,
    ci: false,
    hashes: None,
};

fn text(report: &Report) -> String {
    report.lines().join("\n")
}

/// A run of three calm nodes, which `prepare` breaks before it starts.
fn broken(prepare: fn(&mut Sim)) -> impl Fn(u64, &mut Option<Sim>) -> Result<Outcome, Failure> {
    move |seed, slot| {
        let sim = slot.insert(Sim::new(seed, Settings::script(3))?);
        prepare(sim);
        sim.run_until(10 * TICK, |_| false)?;
        Ok(Outcome {
            leader_elected: false,
        })
    }
}

fn assert_both_replay_lines(text: &str) {
    let line = "cargo nextest run -p crabraft-sim --locked -E 'test(=sweep_1)'";
    assert!(text.contains(&format!("\nCRAB_SEED=1 {line}")), "{text}");
    assert!(
        text.contains(&format!("\n$env:CRAB_SEED=1; {line}")),
        "{text}"
    );
}

#[test]
fn a_failure_prints_both_replay_lines() {
    let report = sweep_with(1, 4, &SWEEP, &[], broken(|sim| sim.max_events = 5));
    assert_eq!(report.failures, [(1, Failure::MaxEvents(Limit::Queue, 5))]);
    assert!(!report.passed());
    assert_both_replay_lines(&text(&report));
}

#[test]
fn a_panic_prints_both_replay_lines() {
    let report = sweep_with(1, 4, &SWEEP, &[], broken(|sim| sim.plant(5, Plant::Panic)));
    let [(1, Failure::Panic(message))] = &report.failures[..] else {
        panic!("{:?}", report.failures);
    };
    assert!(message.contains("crates/sim/src/sim.rs:"), "{message}");
    assert!(!message.contains('\\'), "{message}");
    assert!(!report.passed());
    assert_both_replay_lines(&text(&report));
}

#[test]
fn a_run_that_overflows_panics() {
    let report = sweep_with(
        0,
        1,
        &SWEEP,
        &[],
        broken(|sim| sim.plant(5, Plant::Overflow)),
    );
    let [(0, Failure::Panic(message))] = &report.failures[..] else {
        panic!("no overflow check: {:?}", report.failures);
    };
    assert!(message.contains("overflow"), "{message}");
}

#[test]
fn refused_settings_fail_the_sweep() {
    let report = sweep_with(0, 1, &SWEEP, &[], |seed, slot| {
        let mut settings = Settings::script(3);
        settings.election_ticks = 2;
        *slot = Some(Sim::new(seed, settings)?);
        unreachable!("the settings are refused");
    });
    assert!(matches!(report.failures[..], [(0, Failure::Refused(_))]));
    assert!(!report.passed());
}

#[test]
fn a_schedule_that_is_not_valid_fails_the_sweep() {
    let report = sweep_with(0, 1, &SWEEP, &[], |seed, slot| {
        let pause = Fault::Pause {
            target: Target::Leader,
            duration: TICK,
        };
        let entry = Entry {
            number: 0,
            at: 0,
            fault: pause,
        };
        let twice = vec![entry.clone(), entry];
        *slot = Some(Sim::with_schedule(seed, Settings::script(3), twice)?);
        unreachable!("the schedule is refused");
    });
    assert!(matches!(report.failures[..], [(0, Failure::Schedule(_))]));
    assert!(!report.passed());
}

#[test]
fn any_error_of_a_run_fails_the_sweep() {
    let artificial = Failure::Start {
        node: 1,
        error: "artificial".to_owned(),
    };
    let report = sweep_with(0, 8, &SWEEP, &[], |seed, _| {
        if seed == 4 {
            Err(artificial.clone())
        } else {
            Ok(Outcome {
                leader_elected: true,
            })
        }
    });
    assert_eq!(report.failures, [(4, artificial)]);
    assert_eq!((report.runs, report.expected), (2, 2));
    assert!(!report.passed());
}

#[test]
fn a_part_runs_the_seeds_with_its_remainder() {
    let seen = std::cell::RefCell::new(Vec::new());
    let report = sweep_with(2, 11, &SWEEP, &[], |seed, _| {
        seen.borrow_mut().push(seed);
        Ok(Outcome {
            leader_elected: false,
        })
    });
    assert_eq!(*seen.borrow(), [2, 6, 10]);
    assert_eq!((report.runs, report.expected), (3, 3));
    assert!(report.passed());
}

#[test]
fn a_part_that_skips_a_seed_fails() {
    let report = Report {
        part: 2,
        expected: 3,
        runs: 2,
        ..Report::default()
    };
    assert!(!report.passed());
    assert!(text(&report).contains("2 runs, but 3 seeds"));
}

#[test]
fn the_report_counts_runs_with_a_leader() {
    let report = sweep_with(0, 12, &SWEEP, &[], |seed, _| {
        Ok(Outcome {
            leader_elected: seed != 4,
        })
    });
    assert_eq!((report.runs, report.with_leader), (3, 2));
    assert_eq!(report.lines(), ["sweep_0: 3 runs, 2 with a leader"]);
}

#[test]
fn a_replay_runs_one_seed_and_says_so() {
    // Seed 7 is not one of part 0.
    let env = Env {
        seed: Some(7),
        ci: false,
        hashes: None,
    };
    let seen = std::cell::RefCell::new(Vec::new());
    let report = sweep_with(0, 1000, &env, &[], |seed, slot| {
        seen.borrow_mut().push(seed);
        run_into(seed, slot)
    });
    assert_eq!(*seen.borrow(), [7]);
    assert!(report.passed());
    assert_eq!(report.lines().last().unwrap(), "1 seed replayed, no sweep");
}

#[test]
fn a_replay_fails_in_ci() {
    let env = Env {
        seed: Some(7),
        ci: true,
        hashes: None,
    };
    let report = sweep_with(0, 1000, &env, &[], run_into);
    assert!(!report.passed());
    assert!(text(&report).contains("CI is set"), "{}", text(&report));
}

#[test]
fn a_replay_writes_the_trace_and_names_it() {
    let env = Env {
        seed: Some(11),
        ci: false,
        hashes: None,
    };
    let report = sweep_with(0, 1000, &env, &[], run_into);
    let path = report.trace_file.clone().unwrap();
    assert!(
        path.contains("/target/") || path.contains("crabraft"),
        "{path}"
    );
    assert!(path.ends_with("traces/seed-11.txt"), "{path}");
    assert!(text(&report).contains(&path));
    let written = trace_file::read(&path).unwrap();
    let mut slot = None;
    run_into(11, &mut slot).unwrap();
    let events = slot.unwrap().trace().events().len();
    assert_eq!(written.lines().count(), events);
    assert!(written.lines().next().unwrap().contains("Begin"));
}

#[test]
fn a_broken_property_in_the_sweep_prints_its_report() {
    let report = sweep_with(1, 4, &SWEEP, &[], |seed, slot| {
        *slot = Some(Sim::new(seed, Settings::script(3))?);
        Err(Failure::Violation {
            violation: Box::new(Violation {
                property: Property::C1,
                row: Row::Send,
                node: NodeId(2),
                event: 3,
                expected: "a synced vote".to_owned(),
                found: "none".to_owned(),
                recorded: None,
            }),
            time: 0,
            start: 1,
        })
    });
    let text = text(&report);
    assert!(text.contains("C1 is broken"), "{text}");
    assert!(text.contains("step Send"), "{text}");
    assert!(text.contains("full trace: "), "{text}");
    assert_both_replay_lines(&text);
}

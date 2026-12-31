//! What a failing sweep prints, and the replay of one seed.

use crabraft_core::NodeId;
use crabraft_sim::checks::{Property, Row, Violation};
use crabraft_sim::schedule::{Entry, Fault, Target};
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::sweep::{Env, N, Report, sweep_with};
use crabraft_sim::{Failure, Limit, Outcome, Plant, Sim, run_into, trace_file};

const SWEEP: Env = Env {
    seed: None,
    ci: false,
    hashes: None,
    first: None,
    seeds: None,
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
        first: None,
        seeds: None,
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
        first: None,
        seeds: None,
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
        first: None,
        seeds: None,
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

#[test]
fn the_report_names_the_runs_with_the_most_events() {
    let report = sweep_with(0, 12, &SWEEP, &[], run_into);
    assert!(report.passed(), "{}", text(&report));
    // The counts of the same runs by hand, to see which run had the most.
    let mut most_queue = None;
    let mut most_trace = None;
    for seed in [0u64, 4, 8] {
        let mut slot = None;
        run_into(seed, &mut slot).unwrap();
        let sim = slot.unwrap();
        let queue = sim.queue_events();
        let trace_events = u64::try_from(sim.trace().events().len()).unwrap();
        if most_queue.as_ref().is_none_or(|(_, m)| queue > *m) {
            most_queue = Some((seed, queue));
        }
        if most_trace.as_ref().is_none_or(|(_, m)| trace_events > *m) {
            most_trace = Some((seed, trace_events));
        }
    }
    let (qseed, qcount) = most_queue.unwrap();
    let (tseed, tcount) = most_trace.unwrap();
    let lines = text(&report);
    assert!(
        lines.contains(&format!(
            "sweep_0: the most queue events of one run: {qcount} of seed {qseed}"
        )),
        "{lines}"
    );
    assert!(
        lines.contains(&format!(
            "sweep_0: the most trace events of one run: {tcount} of seed {tseed}"
        )),
        "{lines}"
    );
}

/// Where the hash files land, as `trace_file` sees the target folder.
fn hash_file(folder: &str, part: u64) -> String {
    let target = std::env::var("CARGO_TARGET_DIR")
        .unwrap_or_else(|_| concat!(env!("CARGO_MANIFEST_DIR"), "/../../target").to_owned());
    format!("{target}/traces/{folder}/sweep_{part}.txt")
}

#[test]
fn the_hash_file_has_one_line_per_run() {
    let env = Env {
        hashes: Some("replay-hash-test".to_owned()),
        ..Default::default()
    };
    let report = sweep_with(0, 12, &env, &[], run_into);
    assert!(report.passed(), "{}", text(&report));
    let written = trace_file::read(&hash_file("replay-hash-test", 0)).unwrap();
    let mut lines = written.lines();
    for seed in [0u64, 4, 8] {
        let mut slot = None;
        run_into(seed, &mut slot).unwrap();
        let expected = format!("{seed} 0x{:016x} none 0", slot.unwrap().trace().hash());
        assert_eq!(lines.next(), Some(expected.as_str()));
    }
    assert_eq!(lines.next(), None);
}

#[test]
fn a_run_that_fails_still_writes_its_hash_line() {
    let env = Env {
        hashes: Some("replay-hash-fail".to_owned()),
        ..Default::default()
    };
    let report = sweep_with(1, 4, &env, &[], broken(|sim| sim.max_events = 5));
    assert_eq!(report.failures, [(1, Failure::MaxEvents(Limit::Queue, 5))]);
    let mut sim = Sim::new(1, Settings::script(3)).unwrap();
    sim.max_events = 5;
    let _ = sim.run_until(10 * TICK, |_| false);
    let expected = format!("1 0x{:016x} none 0", sim.trace().hash());
    let written = trace_file::read(&hash_file("replay-hash-fail", 1)).unwrap();
    assert_eq!(written, expected);
}

#[test]
fn a_nightly_sweep_takes_the_right_seeds_of_each_part() {
    // The nightly run starts at 2^32 + 5.
    let env = Env {
        first: Some(4_294_967_301),
        seeds: Some(N),
        ..Default::default()
    };
    let firsts: [u64; 4] = [4_294_967_304, 4_294_967_301, 4_294_967_302, 4_294_967_303];
    let (step, count) = (4, 1_500);
    for (part, &first) in (0..4u64).zip(firsts.iter()) {
        let seen = std::cell::RefCell::new(Vec::new());
        let report = sweep_with(part, 0, &env, &[], |seed, _| {
            seen.borrow_mut().push(seed);
            Ok(Outcome {
                leader_elected: false,
            })
        });
        let seen = seen.borrow();
        assert_eq!(
            seen.first().copied(),
            Some(first),
            "the first seed of part {part}"
        );
        assert_eq!(
            seen.last().copied(),
            Some(first + step * (count - 1)),
            "the last seed of part {part}"
        );
        assert_eq!(seen.len(), usize::try_from(count).unwrap());
        assert_eq!(report.expected, count);
        assert!(report.passed(), "{}", text(&report));
    }
}

#[test]
#[should_panic(expected = "CRAB_FIRST and CRAB_SEEDS must be set together, or neither")]
fn only_a_first_seed_is_refused() {
    let env = Env {
        first: Some(5),
        ..Default::default()
    };
    let _ = sweep_with(0, 0, &env, &[], |_, _| {
        Ok(Outcome {
            leader_elected: false,
        })
    });
}

#[test]
#[should_panic(expected = "CRAB_FIRST and CRAB_SEEDS must be set together, or neither")]
fn only_a_seed_count_is_refused() {
    let env = Env {
        seeds: Some(100),
        ..Default::default()
    };
    let _ = sweep_with(0, 0, &env, &[], |_, _| {
        Ok(Outcome {
            leader_elected: false,
        })
    });
}

#[test]
#[should_panic(expected = "CRAB_SEEDS must be at least N")]
fn a_nightly_sweep_with_too_few_seeds_is_refused() {
    let env = Env {
        first: Some(5),
        seeds: Some(N - 1),
        ..Default::default()
    };
    let _ = sweep_with(0, 0, &env, &[], |_, _| {
        Ok(Outcome {
            leader_elected: false,
        })
    });
}

#[test]
fn the_replay_line_of_a_nightly_seed_names_its_part() {
    let env = Env {
        first: Some(4_294_967_301),
        seeds: Some(N),
        ..Default::default()
    };
    let failing = 4_294_967_301;
    let artificial = Failure::Start {
        node: 1,
        error: "artificial".to_owned(),
    };
    let kept = artificial.clone();
    let report = sweep_with(1, 0, &env, &[], move |seed, _| {
        if seed == failing {
            Err(artificial.clone())
        } else {
            Ok(Outcome {
                leader_elected: false,
            })
        }
    });
    assert_eq!(report.failures, [(failing, kept)]);
    let text = text(&report);
    let line = "cargo nextest run -p crabraft-sim --locked -E 'test(=sweep_1)'";
    assert!(
        text.contains(&format!("\nCRAB_SEED={failing} {line}")),
        "{text}"
    );
    assert!(
        text.contains(&format!("\n$env:CRAB_SEED={failing}; {line}")),
        "{text}"
    );
}

#[test]
fn a_replay_runs_a_nightly_seed() {
    // Seed 4294967305 is in the nightly range and is not one of part 0.
    let env = Env {
        seed: Some(4_294_967_305),
        ..Default::default()
    };
    let seen = std::cell::RefCell::new(Vec::new());
    let report = sweep_with(0, 0, &env, &[], |seed, _| {
        seen.borrow_mut().push(seed);
        Ok(Outcome {
            leader_elected: false,
        })
    });
    assert_eq!(*seen.borrow(), [4_294_967_305]);
    assert!(report.passed(), "{}", text(&report));
    assert_eq!(report.lines().last().unwrap(), "1 seed replayed, no sweep");
}

//! One walk through every crash point of Raft design 14 that exists by now. It fails if the
//! storage does something that the list doesn't have, and if a point of the list never occurs.

use std::collections::BTreeSet;

use crabraft_core::Restored;
use crabraft_storage::disk::{Disk, Rules};
use crabraft_storage::{Log, LogSettings, OpenError, Operation, Planned, Process, create};

use crate::folders::{agrees_with_creation, identity, segment};
use crate::restart::{Noted, UNUSED, everything};
use crate::writing::{
    FAILURES, HALF, PARTS, base, large, power_failure, ready, settings, small, states, store_all,
};

/// Open until Phase 8: nothing writes a snapshot before that.
const OPEN: bool = true;
const WALKED: bool = false;

/// Every point of the list.
#[rustfmt::skip]
const POINTS: [(&str, bool); 43] = [
    ("WR1", WALKED), ("WR2", WALKED), ("WR3", WALKED),
    ("RO1", WALKED), ("RO2", WALKED), ("RO3", WALKED), ("RO4", WALKED), ("RO5", WALKED),
    ("RO6", WALKED), ("RO7", WALKED),
    ("SN1", OPEN), ("SN2", OPEN), ("SN3", OPEN), ("SN4", OPEN), ("SN5", OPEN), ("SN6", OPEN),
    ("SN7", OPEN), ("SN8", OPEN),
    ("IN1", OPEN), ("IN2", OPEN), ("IN3", OPEN), ("IN4", OPEN), ("IN5", OPEN), ("IN6", OPEN),
    ("IN7", OPEN), ("IN8", OPEN),
    ("RE1", WALKED), ("RE2", WALKED), ("RE3", WALKED), ("RE4", WALKED), ("RE5", WALKED),
    ("RE6", WALKED), ("RE7", WALKED), ("RE8", WALKED),
    ("CR1", WALKED), ("CR2", WALKED), ("CR3", WALKED), ("CR4", WALKED), ("CR5", WALKED),
    ("CR6", WALKED), ("CR7", WALKED), ("CR8", WALKED), ("CR9", WALKED),
];

/// What the next start gives: a state, or the reason of its refusal.
type Outcome = Result<Restored, &'static str>;

/// Plans a crash or an error just before the first operation of a phase.
type Arm<'a> = &'a dyn Fn(&mut Process);

/// One operation that a phase is expected to do.
struct Step {
    point: &'static str,
    kind: Operation,
    file: String,
    /// The state in front of the record that is written, and with it. The same if none is.
    before: Restored,
    after: Restored,
}

struct Phase {
    name: &'static str,
    disk: Disk,
    run: Box<dyn Fn(Noted, Arm<'_>) -> Run>,
    steps: Vec<Step>,
}

struct Run {
    noted: Noted,
    /// The exit code, if the node stopped.
    stopped: Option<u8>,
    /// A failure that was only reported.
    reported: bool,
}

/// The storage's operations by name. A new kind doesn't compile until it is named here.
fn name(kind: Operation) -> &'static str {
    match kind {
        Operation::Write => "write",
        Operation::Sync => "sync",
        Operation::Create => "create",
        Operation::SetLen => "set_len",
        Operation::SyncFolder => "sync_folder",
        Operation::SyncParent => "sync_parent",
        Operation::Delete => "delete",
        Operation::MakeFolder => "make_folder",
        Operation::Message | Operation::Answer => "one of the node's",
    }
}

fn steps(list: &[(&'static str, Operation, &str)], states: &[Restored]) -> Vec<Step> {
    // A second write of a record starts from the first one.
    let mut records = 0;
    list.iter()
        .map(|&(point, kind, file)| {
            records += usize::from(point == "WR3");
            let state = |n: usize| states[n.min(states.len() - 1)].clone();
            Step {
                point,
                kind,
                file: file.to_owned(),
                before: state(records),
                after: state(records + 1),
            }
        })
        .collect()
}

fn creation(noted: &mut Noted) -> Option<u8> {
    create(noted, &identity())
        .err()
        .and_then(|error| error.exit_code())
}

/// A creation that was killed before it synced the header.
fn unfinished() -> Disk {
    let mut disk = Disk::new(Rules::Posix);
    disk.process().plan(5, Planned { tag: 0, part: 0 });
    assert!(create(&mut disk, &identity()).is_err());
    disk.kill();
    disk
}

/// A phase that stores one `Ready` in an open log.
fn storing(log_settings: LogSettings, count: u64) -> Box<dyn Fn(Noted, Arm<'_>) -> Run> {
    Box::new(move |noted, arm| {
        let opened = Log::open(noted, &identity(), log_settings);
        let mut log = opened.map_err(|(error, _)| error).unwrap().0;
        log.files_mut().operations.clear();
        arm(log.files_mut().disk.process());
        let failed = store_all(&mut log, &ready(count)).err();
        Run {
            noted: log.into_files(),
            stopped: failed.map(|failed| failed.exit_code()),
            reported: false,
        }
    })
}

fn creating() -> Box<dyn Fn(Noted, Arm<'_>) -> Run> {
    Box::new(|mut noted, arm| {
        arm(noted.disk.process());
        let stopped = creation(&mut noted);
        Run {
            noted,
            stopped,
            reported: false,
        }
    })
}

fn restarting() -> Box<dyn Fn(Noted, Arm<'_>) -> Run> {
    Box::new(|mut noted, arm| {
        arm(noted.disk.process());
        match Log::open(noted, &identity(), large()) {
            Ok((log, _)) => Run {
                reported: !log.reported().is_empty(),
                noted: log.into_files(),
                stopped: None,
            },
            Err((error, noted)) => {
                let OpenError::Failed(failed) = error else {
                    panic!("{error}");
                };
                Run {
                    noted,
                    stopped: Some(failed.exit_code()),
                    reported: false,
                }
            }
        }
    })
}

fn phases() -> Vec<Phase> {
    use Operation::{Create, Delete, MakeFolder, SetLen, Sync, SyncFolder, SyncParent, Write};
    let [one, two, four, five] = [1, 2, 4, 5].map(segment);
    let [one, two, four, five] = [&*one, &*two, &*four, &*five];
    let new = [Restored::default()];
    let creation = [
        ("CR4", Create, one),
        ("CR5", Write, one),
        ("CR6", Sync, one),
        ("CR7", SyncFolder, ""),
        ("CR7", SyncParent, ""),
        ("CR8", Write, one),
        ("CR9", Sync, one),
    ];
    let first = [("CR1", MakeFolder, ""), ("CR2", Create, "LOCK")];
    // The folder is there, so making it does nothing: the next start is that of CR3.
    let again = [("CR3", MakeFolder, ""), ("CR3", Delete, one)];
    let posix = |folder: crate::folders::Folder| folder.disk();
    vec![
        Phase {
            name: "create on a missing folder",
            disk: Disk::new(Rules::Posix),
            run: creating(),
            steps: steps(&[&first[..], &creation].concat(), &new),
        },
        Phase {
            name: "create again",
            disk: unfinished(),
            run: creating(),
            steps: steps(&[&again[..], &creation].concat(), &new),
        },
        Phase {
            name: "a Ready in one record",
            disk: posix(base()),
            run: storing(large(), 1),
            steps: steps(
                &[("WR1", Write, one), ("WR2", Sync, one)],
                &states(&ready(1), false),
            ),
        },
        Phase {
            name: "a Ready in two records",
            disk: posix(base()),
            run: storing(settings(u64::MAX, 100), 2),
            steps: steps(
                &[
                    ("WR1", Write, one),
                    ("WR2", Sync, one),
                    // A crash at it with nothing done is the point between the two parts.
                    ("WR3", Write, one),
                    ("WR2", Sync, one),
                ],
                &states(&ready(2), true),
            ),
        },
        Phase {
            name: "a rollover",
            disk: posix(base()),
            run: storing(small(), 1),
            steps: steps(
                &[
                    ("RO1", Create, two),
                    ("RO2", Write, two),
                    ("RO3", Sync, two),
                    ("RO4", SyncFolder, ""),
                    ("RO5", Write, one),
                    ("RO6", Sync, one),
                    ("RO7", Write, two),
                    ("WR2", Sync, two),
                ],
                &states(&ready(1), false),
            ),
        },
        Phase {
            name: "a restart that changes everything",
            disk: posix(everything()),
            run: restarting(),
            steps: steps(
                &[
                    ("RE1", SetLen, five),
                    ("RE2", Sync, five),
                    ("RE3", Delete, five),
                    ("RE4", SyncFolder, ""),
                    ("RE5", SetLen, four),
                    ("RE6", Write, four),
                    ("RE7", Sync, four),
                    ("RE8", Delete, one),
                    ("RE8", Delete, two),
                    ("RE8", Delete, UNUSED),
                ],
                &[everything().restored()],
            ),
        },
    ]
}

/// The phase does the operations of its list, in this order, and no other.
fn compare(phase: &Phase, done: &[(Operation, String)]) -> Result<(), String> {
    let same =
        |step: &Step, (kind, file): &(Operation, String)| step.kind == *kind && step.file == *file;
    let never = |step: &Step| format!("point never occurred: {} in {}", step.point, phase.name);
    let mut rest = &phase.steps[..];
    for operation in done {
        match rest.split_first() {
            Some((step, after)) if same(step, operation) => rest = after,
            // It comes later in the list, so the one in front of it is missing.
            Some((step, _)) if rest.iter().any(|later| same(later, operation)) => {
                return Err(never(step));
            }
            _ => {
                let (kind, file) = operation;
                let kind = name(*kind);
                return Err(format!(
                    "unknown operation: {kind} {file} in {}",
                    phase.name
                ));
            }
        }
    }
    rest.first().map_or(Ok(()), |step| Err(never(step)))
}

/// What Raft design 14 allows the next start to give, after a crash at this step with this part.
fn allowed(step: &Step, part: u64, power: bool) -> Vec<Outcome> {
    let starts = || Ok(Restored::default());
    let (before, after) = (Ok(step.before.clone()), Ok(step.after.clone()));
    let (done, all) = (part >= HALF, part == u64::MAX);
    match (step.point, power) {
        ("CR1", _) => vec![Err("F1")],
        ("CR2", false) if !done => vec![Err("F1")],
        ("CR8", false) if all => vec![starts()],
        ("CR2" | "CR3" | "CR4" | "CR5" | "CR6" | "CR7" | "CR8", false) => vec![Err("F4")],
        // After both syncs.
        ("CR7", true) if step.kind == Operation::SyncParent && done => vec![Err("F4")],
        ("CR2" | "CR3" | "CR4" | "CR5" | "CR6" | "CR7", true) => vec![Err("F1"), Err("F4")],
        ("CR9", false) => vec![starts()],
        ("CR9", true) if done => vec![starts()],
        ("CR8" | "CR9", true) => vec![Err("F4"), starts()],
        // A record is there if every byte of it is.
        ("WR1" | "WR3" | "RO7", false) if all => vec![after],
        ("WR1" | "WR3" | "RO7", true) if all => vec![before, after],
        // It was written: only a power failure in front of the end of the sync can lose it.
        ("WR2", true) if !done => vec![before, after],
        ("WR2", _) => vec![after],
        // Without all of its bytes the record isn't there. A rollover and a restart change
        // nothing that the node knows.
        (
            "WR1" | "WR3" | "RO1" | "RO2" | "RO3" | "RO4" | "RO5" | "RO6" | "RO7" | "RE1" | "RE2"
            | "RE3" | "RE4" | "RE5" | "RE6" | "RE7" | "RE8",
            _,
        ) => vec![before],
        (point, _) => panic!("no result is stated for {point}"),
    }
}

fn next_start(disk: Disk) -> Outcome {
    let before = disk.clone();
    match Log::open(disk, &identity(), large()) {
        Ok((_, restored)) => Ok(restored),
        Err((OpenError::Refused(refusal), _)) => {
            agrees_with_creation(&before, &refusal);
            Err(refusal.reason.code())
        }
        Err((error, _)) => panic!("the next start: {error}"),
    }
}

/// A crash at the `k`-th operation of the phase with this part, with a killed process and with
/// power failures, and then an error at it.
fn walk(phase: &Phase, k: u64, step: &Step, part: u64) {
    let planned = Planned { tag: 0, part };
    let at = format!("{} in {}, part {part}", step.point, phase.name);
    let run = |arm: Arm<'_>| (phase.run)(Noted::new(phase.disk.clone()), arm);

    let mut crashed = run(&|process| process.plan(k, planned)).noted.disk;
    let hit = crashed.process().crashed();
    assert_eq!(hit.map(|hit| hit.kind), Some(step.kind), "{at}");
    let mut killed = crashed.clone();
    killed.kill();
    let found = next_start(killed);
    assert!(
        allowed(step, part, false).contains(&found),
        "{at}: {found:?}"
    );
    for seed in 0..FAILURES {
        let mut failed = crashed.clone();
        power_failure(&mut failed, seed);
        let found = next_start(failed);
        let ok = allowed(step, part, true).contains(&found);
        assert!(ok, "{at}, seed {seed}: {found:?}");
    }

    let mut after = run(&|process| process.plan_error(k, planned));
    let hit = after.noted.disk.process().failed();
    assert_eq!(hit.map(|hit| hit.kind), Some(step.kind), "{at}");
    // Only the deletion of what isn't needed lets the node go on.
    let expected = if step.point == "RE8" {
        (None, true)
    } else {
        (Some(21), false)
    };
    assert_eq!((after.stopped, after.reported), expected, "{at}");
    after.noted.disk.kill();
    let found = next_start(after.noted.disk);
    assert!(
        allowed(step, part, false).contains(&found),
        "{at}: {found:?}"
    );
}

#[test]
fn every_point_of_the_crash_list() {
    let phases = phases();
    let mut occurred = BTreeSet::new();
    for phase in &phases {
        let done = (phase.run)(Noted::new(phase.disk.clone()), &|_| {});
        assert_eq!(
            (done.stopped, done.reported),
            (None, false),
            "{}",
            phase.name
        );
        if let Err(message) = compare(phase, &done.noted.operations) {
            panic!("{message}");
        }
        occurred.extend(phase.steps.iter().map(|step| step.point));
    }
    for (point, open) in POINTS {
        assert!(
            open || occurred.contains(point),
            "point never occurred: {point}"
        );
        assert!(
            !open || !occurred.contains(point),
            "{point} is still marked open"
        );
    }
    let listed: BTreeSet<&str> = POINTS.iter().map(|&(point, _)| point).collect();
    assert!(occurred.is_subset(&listed), "{occurred:?}");

    for phase in &phases {
        for (k, step) in (1..).zip(&phase.steps) {
            for part in PARTS {
                walk(phase, k, step, part);
            }
        }
    }
}

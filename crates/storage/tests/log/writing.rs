//! Writing one record for each sync, and its crash points (Raft design 13.4 and 14).

use crabraft_core::{Entry, HardState, Restored};
use crabraft_storage::disk::Disk;
use crabraft_storage::format::{Content, MOST_ENTRY_BYTES};
use crabraft_storage::{
    Cause, Files, Log, LogSettings, OpenError, Operation, Planned, Refusal, StorageFailed, recover,
};
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::{Rng, SeedableRng};

use crate::folders::{Folder, command, entry, identity, on_disk, segment, state};

const HALF: u64 = 1 << 63;
/// Nothing of an operation is done, one half of it, all of it.
const PARTS: [u64; 3] = [0, HALF, u64::MAX];
const FAILURES: u64 = 100;

fn settings(segment_bytes: u64, record_bytes: u64) -> LogSettings {
    LogSettings::new(segment_bytes, record_bytes).unwrap()
}

/// One segment, and nothing is split.
fn large() -> LogSettings {
    settings(u64::MAX, MOST_ENTRY_BYTES)
}

/// Entries 1:1 and 2:1 in term 1, all durable.
fn base() -> Folder {
    let mut folder = Folder::new();
    let entries = Content::Entries(vec![entry(1, 1), entry(2, 1)]);
    folder.put(1, state(1, Some(1)), &entries);
    folder
}

fn open(disk: Disk, settings: LogSettings) -> Log<Disk> {
    Log::open(disk, &identity(), settings).unwrap().0
}

/// What the core asks to be stored.
struct Ready {
    hard_state: HardState,
    entries: Vec<Entry>,
}

/// Term 2, a vote and these entries of term 2 from index 3 on. Each counts more than 50 bytes,
/// so a `record_bytes` of 100 splits them.
fn ready(count: u64) -> Ready {
    Ready {
        hard_state: state(2, Some(3)),
        entries: (3..3 + count).map(|i| command(i, 2, vec![7; 40])).collect(),
    }
}

/// Stores the whole `Ready`, one record after the other.
fn store_all(log: &mut Log<Disk>, ready: &Ready) -> Result<(), StorageFailed> {
    let mut rest = &ready.entries[..];
    loop {
        let taken = log.store(ready.hard_state, rest)?;
        rest = &rest[taken..];
        if rest.is_empty() {
            return Ok(());
        }
    }
}

/// The state before the `Ready`, and after each of its records.
fn states(ready: &Ready, split: bool) -> Vec<Restored> {
    let mut folder = base();
    let mut states = vec![folder.restored()];
    let size = if split { 1 } else { ready.entries.len() };
    for part in ready.entries.chunks(size) {
        folder.put(1, ready.hard_state, &Content::Entries(part.to_vec()));
        states.push(folder.restored());
    }
    states
}

/// The disk after a crash at the `nth` operation of this kind, counted from 1.
fn crash_at(settings: LogSettings, ready: &Ready, kind: Operation, nth: u32, part: u64) -> Disk {
    let mut seen = 0;
    for k in 1.. {
        let mut log = open(base().disk(), settings);
        log.files_mut().process().plan(k, Planned { tag: 0, part });
        let _ = store_all(&mut log, ready);
        let mut disk = log.into_files();
        let crashed = disk.process().crashed().expect("the point never occurs");
        if crashed.kind == kind {
            seen += 1;
        }
        if seen == nth {
            return disk;
        }
    }
    unreachable!()
}

/// The disk after an error at the `nth` operation of this kind.
fn fail_at(settings: LogSettings, ready: &Ready, kind: Operation, nth: u32, part: u64) -> Disk {
    let mut seen = 0;
    for k in 1.. {
        let mut log = open(base().disk(), settings);
        log.files_mut()
            .process()
            .plan_error(k, Planned { tag: 0, part });
        let result = store_all(&mut log, ready);
        let mut disk = log.into_files();
        let failed = disk.process().failed().expect("the point never occurs");
        assert!(result.is_err());
        if failed.kind == kind {
            seen += 1;
        }
        if seen == nth {
            return disk;
        }
    }
    unreachable!()
}

fn recovered(disk: &Disk) -> Result<Restored, Refusal> {
    recover(disk, &identity()).map(|found| found.restored)
}

fn power_failure(disk: &mut Disk, seed: u64) {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    disk.power_failure(&mut |n| rng.next_u64() % n);
}

/// The start gives one of the allowed states and never refuses.
fn check(point: &str, disk: &Disk, allowed: &[Restored]) {
    match recovered(disk) {
        Ok(found) => assert!(allowed.contains(&found), "{point}: started with {found:?}"),
        Err(refusal) => panic!("{point}: refused with {}", refusal.reason.code()),
    }
}

/// One crash point: every part, with a killed process and with power failures, and once an
/// error. `allowed` gives the states by their number in `states`, for the part and whether the
/// power failed.
fn point(
    name: &str,
    settings: LogSettings,
    ready: &Ready,
    states: &[Restored],
    (kind, nth): (Operation, u32),
    allowed: impl Fn(u64, bool) -> Vec<usize>,
) {
    let pick = |numbers: Vec<usize>| -> Vec<Restored> {
        numbers.into_iter().map(|n| states[n].clone()).collect()
    };
    for part in PARTS {
        let crashed = crash_at(settings, ready, kind, nth, part);
        let mut disk = crashed.clone();
        disk.kill();
        check(name, &disk, &pick(allowed(part, false)));
        for seed in 0..FAILURES {
            let mut disk = crashed.clone();
            power_failure(&mut disk, seed);
            check(name, &disk, &pick(allowed(part, true)));
        }
        let mut disk = fail_at(settings, ready, kind, nth, part);
        disk.kill();
        check(name, &disk, &pick(allowed(part, false)));
    }
}

/// The record that is written is there only if every byte of it is.
fn all_or_nothing(part: u64) -> Vec<usize> {
    if part == u64::MAX {
        vec![0, 1]
    } else {
        vec![0]
    }
}

#[test]
fn wr1_write_a_record() {
    let ready = ready(1);
    let states = states(&ready, false);
    let at = (Operation::Write, 1);
    point("WR1", large(), &ready, &states, at, |part, _| {
        all_or_nothing(part)
    });
}

#[test]
fn wr2_sync_the_segment() {
    for (ready, record_bytes, syncs) in [(ready(1), MOST_ENTRY_BYTES, 1), (ready(2), 100, 2)] {
        let states = states(&ready, syncs > 1);
        assert_eq!(states.len(), syncs + 1);
        for nth in 1..=syncs {
            let allowed = |part: u64, power: bool| {
                if power && part < HALF {
                    vec![nth - 1, nth]
                } else {
                    vec![nth]
                }
            };
            let at = (Operation::Sync, u32::try_from(nth).unwrap());
            let settings = settings(u64::MAX, record_bytes);
            point("WR2", settings, &ready, &states, at, allowed);
        }
    }
}

#[test]
fn wr3_between_two_parts() {
    let ready = ready(2);
    let states = states(&ready, true);
    let mut log = open(base().disk(), settings(u64::MAX, 100));
    // The first part has an entry of the new term, and the rest is still to come.
    assert_eq!(log.store(ready.hard_state, &ready.entries), Ok(1));
    let disk = log.into_files();
    let mut killed = disk.clone();
    killed.kill();
    check("WR3", &killed, &states[1..2]);
    for seed in 0..FAILURES {
        let mut failed = disk.clone();
        power_failure(&mut failed, seed);
        check("WR3", &failed, &states[1..2]);
    }
}

#[test]
fn the_operations_come_in_this_order() {
    let plain = [Operation::Write, Operation::Sync];
    for (ready, record_bytes, expected) in [
        (ready(1), MOST_ENTRY_BYTES, plain.to_vec()),
        (ready(2), 100, plain.repeat(2)),
    ] {
        let mut kinds = Vec::new();
        for k in 1.. {
            let mut log = open(base().disk(), settings(u64::MAX, record_bytes));
            log.files_mut()
                .process()
                .plan(k, Planned { tag: 0, part: 0 });
            let _ = store_all(&mut log, &ready);
            let Some(crashed) = log.files_mut().process().crashed() else {
                break;
            };
            kinds.push(crashed.kind);
        }
        assert_eq!(kinds, expected);
    }
}

#[test]
fn an_error_at_each_operation_ends_the_log() {
    let ready = ready(2);
    let mut points = 0;
    for k in 1.. {
        let mut log = open(base().disk(), settings(u64::MAX, 100));
        let planned = Planned { tag: 0, part: HALF };
        log.files_mut().process().plan_error(k, planned);
        let first = store_all(&mut log, &ready);
        if log.files_mut().process().failed().is_none() {
            break;
        }
        points += 1;
        let first = first.unwrap_err();
        assert_eq!(first.exit_code(), 21);
        assert_eq!(first.file, segment(1));
        assert_eq!(log.store(ready.hard_state, &ready.entries), Err(first));
        // Nothing was tried again.
        assert!(!log.files_mut().process().failed().unwrap().after.files);
    }
    assert_eq!(points, 4);
}

#[test]
fn an_acknowledged_record_survives_a_power_failure() {
    let ready = ready(1);
    let after = states(&ready, false).remove(1);
    let mut log = open(base().disk(), large());
    assert_eq!(store_all(&mut log, &ready), Ok(()));
    let disk = log.into_files();
    for seed in 0..FAILURES {
        let mut failed = disk.clone();
        power_failure(&mut failed, seed);
        assert_eq!(recovered(&failed), Ok(after.clone()), "lost record");
    }
}

#[test]
fn an_acknowledged_record_survives_a_failed_sync() {
    let ready = ready(1);
    let after = states(&ready, false).remove(1);
    for part in PARTS {
        let mut log = open(base().disk(), large());
        // The first operation is the write, the second one the sync.
        log.files_mut()
            .process()
            .plan_error(2, Planned { tag: 0, part });
        let acknowledged = store_all(&mut log, &ready).is_ok();
        let mut disk = log.into_files();
        let failed = disk.process().failed().unwrap();
        assert_eq!(failed.kind, Operation::Sync);
        for seed in 0..FAILURES {
            let mut after_power = disk.clone();
            power_failure(&mut after_power, seed);
            if acknowledged {
                assert_eq!(recovered(&after_power), Ok(after.clone()), "lost record");
            }
        }
    }
}

/// Entries from index 3 on of which each counts 100 bytes.
fn hundreds(from: u64, count: u64) -> Vec<Entry> {
    let payload = 100 - entry(1, 1).counted_bytes();
    let payload = vec![7; usize::try_from(payload).unwrap()];
    let entries: Vec<Entry> = (from..from + count)
        .map(|i| command(i, 2, payload.clone()))
        .collect();
    assert!(entries.iter().all(|entry| entry.counted_bytes() == 100));
    entries
}

/// How many entries each call takes.
fn parts(log: &mut Log<Disk>, entries: &[Entry]) -> Vec<usize> {
    let mut rest = entries;
    let mut parts = Vec::new();
    loop {
        let taken = log.store(state(2, Some(3)), rest).unwrap();
        parts.push(taken);
        rest = &rest[taken..];
        if rest.is_empty() {
            return parts;
        }
    }
}

#[test]
fn a_ready_is_split_by_its_counted_bytes() {
    for (record_bytes, expected) in [
        (200, vec![2, 2, 1]),
        (500, vec![5]),
        (MOST_ENTRY_BYTES, vec![5]),
        // At least one entry, however large.
        (1, vec![1; 5]),
    ] {
        let mut log = open(base().disk(), settings(u64::MAX, record_bytes));
        assert_eq!(parts(&mut log, &hundreds(3, 5)), expected);
        let found = recovered(&log.into_files()).unwrap();
        assert_eq!(found.entries[2..], hundreds(3, 5));
    }
    // A new term without entries is a record too.
    let mut log = open(base().disk(), large());
    assert_eq!(log.store(state(7, None), &[]), Ok(0));
    assert_eq!(recovered(&log.into_files()).unwrap().term.0, 7);
}

#[test]
fn record_bytes_may_change_between_two_starts() {
    let mut log = open(base().disk(), settings(u64::MAX, 200));
    assert_eq!(parts(&mut log, &hundreds(3, 4)), [2, 2]);
    let mut disk = log.into_files();
    disk.kill();
    let mut log = open(disk, settings(u64::MAX, 100));
    assert_eq!(parts(&mut log, &hundreds(7, 3)), [1, 1, 1]);
    let found = recovered(&log.into_files()).unwrap();
    assert_eq!(found.entries[2..], hundreds(3, 7));
}

#[test]
fn settings_out_of_range() {
    assert!(LogSettings::new(0, 1).is_err());
    assert!(LogSettings::new(1, MOST_ENTRY_BYTES + 1).is_err());
    assert!(LogSettings::new(1, MOST_ENTRY_BYTES).is_ok());
    assert!(LogSettings::new(u64::MAX, 0).is_ok());
}

/// The call fails for this cause, changes nothing, and every later call fails the same way.
fn cannot_write(folder: &Folder, entries: &[Entry], cause: &Cause) {
    let mut log = open(folder.disk(), large());
    let before = on_disk(log.files_mut());
    let failed = log.store(state(2, None), entries).unwrap_err();
    assert_eq!(&failed.cause, cause);
    assert_eq!(log.store(state(2, None), &[]), Err(failed));
    assert_eq!(on_disk(log.files_mut()), before);
}

#[test]
fn what_cannot_be_written_ends_the_log() {
    let too_large = command(3, 2, vec![0; 5 << 20]);
    cannot_write(&base(), &[too_large], &Cause::DoesNotFit);
    // The only segment is number 3, and its header has the largest number.
    let mut last = Folder::default();
    last.files
        .insert(crabraft_storage::LOCK.to_owned(), Vec::new());
    last.number = u64::MAX - 1;
    last.header(3);
    cannot_write(&last, &[], &Cause::Overflow);
}

/// The log isn't opened, and the files come back unchanged.
fn not_opened(disk: Disk) -> OpenError {
    let before = on_disk(&disk);
    let (error, disk) = Log::open(disk, &identity(), large()).unwrap_err();
    assert_eq!(on_disk(&disk), before);
    assert!(disk.list().is_ok() || before.is_empty());
    error
}

#[test]
fn a_log_that_needs_a_repair_is_not_opened() {
    let mut tail = base();
    tail.append(1, &[7; 10]);
    assert_eq!(not_opened(tail.disk()), OpenError::Unrepaired);
    let mut leftover = base();
    leftover.files.insert(segment(2), Vec::new());
    assert_eq!(not_opened(leftover.disk()), OpenError::Unrepaired);
    let refused = not_opened(Folder::default().disk());
    assert!(matches!(refused, OpenError::Refused(refusal) if refusal.reason.code() == "F1"));
}

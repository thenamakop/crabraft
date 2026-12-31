//! Writing one record for each sync, rollover, and their crash points (Raft design 13.4 and 14).

use std::collections::BTreeSet;
use std::slice;

use crabraft_core::{Entry, HardState, LogIndex, Restored, Term};
use crabraft_storage::disk::Disk;
use crabraft_storage::format::{Content, MOST_ENTRY_BYTES, content, frame};
use crabraft_storage::{
    Cause, Files, Log, LogSettings, OpenError, Operation, Planned, RealFiles, Refusal,
    StorageFailed, recover,
};
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::{Rng, SeedableRng};

use crate::folders::{
    Folder, agrees_with_creation, command, entry, identity, on_disk, reference, segment, state,
};

pub(crate) const HALF: u64 = 1 << 63;
/// Nothing of an operation is done, one half of it, all of it.
pub(crate) const PARTS: [u64; 3] = [0, HALF, u64::MAX];
pub(crate) const FAILURES: u64 = 100;

pub(crate) fn settings(segment_bytes: u64, record_bytes: u64) -> LogSettings {
    LogSettings::new(segment_bytes, record_bytes).unwrap()
}

/// One segment, and nothing is split.
pub(crate) fn large() -> LogSettings {
    settings(u64::MAX, MOST_ENTRY_BYTES)
}

/// Every segment with data is full.
pub(crate) fn small() -> LogSettings {
    settings(1, MOST_ENTRY_BYTES)
}

/// Entries 1:1 and 2:1 in term 1, all durable.
pub(crate) fn base() -> Folder {
    let mut folder = Folder::new();
    let entries = Content::Entries(vec![entry(1, 1), entry(2, 1)]);
    folder.put(1, state(1, Some(1)), &entries);
    folder
}

pub(crate) fn open(disk: Disk, settings: LogSettings) -> Log<Disk> {
    Log::open(disk, &identity(), settings).unwrap().0
}

/// What the core asks to be stored.
pub(crate) struct Ready {
    hard_state: HardState,
    entries: Vec<Entry>,
}

/// Term 2, a vote and these entries of term 2 from index 3 on. Each counts more than 50 bytes,
/// so a `record_bytes` of 100 splits them.
pub(crate) fn ready(count: u64) -> Ready {
    Ready {
        hard_state: state(2, Some(3)),
        entries: (3..3 + count).map(|i| command(i, 2, vec![7; 40])).collect(),
    }
}

/// Stores the whole `Ready`, one record after the other.
pub(crate) fn store_all<F: Files>(log: &mut Log<F>, ready: &Ready) -> Result<(), StorageFailed> {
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
pub(crate) fn states(ready: &Ready, split: bool) -> Vec<Restored> {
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

pub(crate) fn recovered(disk: &Disk) -> Result<Restored, Refusal> {
    let result = recover(disk, &identity()).map(|found| found.restored);
    if let Err(refusal) = &result {
        agrees_with_creation(disk, refusal);
    }
    result
}

pub(crate) fn power_failure(disk: &mut Disk, seed: u64) {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    disk.power_failure(&mut |n| rng.next_u64() % n);
}

/// Every wrong start of a crash point, each kind once, so that the first one hides no other.
type Problems = BTreeSet<String>;

/// The start gives one of the allowed states and never refuses. Anything else is noted.
fn check(point: &str, disk: &Disk, allowed: &[Restored], problems: &mut Problems) {
    match recovered(disk) {
        Ok(found) if allowed.contains(&found) => {}
        Ok(found) => {
            problems.insert(format!("{point}: started with {found:?}"));
        }
        Err(refusal) => {
            problems.insert(format!("{point}: refused with {}", refusal.reason.code()));
        }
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
    let mut problems = Problems::new();
    for part in PARTS {
        let crashed = crash_at(settings, ready, kind, nth, part);
        let mut disk = crashed.clone();
        disk.kill();
        check(name, &disk, &pick(allowed(part, false)), &mut problems);
        for seed in 0..FAILURES {
            let mut disk = crashed.clone();
            power_failure(&mut disk, seed);
            check(name, &disk, &pick(allowed(part, true)), &mut problems);
        }
        let mut disk = fail_at(settings, ready, kind, nth, part);
        disk.kill();
        check(name, &disk, &pick(allowed(part, false)), &mut problems);
    }
    assert_eq!(problems, Problems::new());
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
    let mut problems = Problems::new();
    check("WR3", &killed, &states[1..2], &mut problems);
    for seed in 0..FAILURES {
        let mut failed = disk.clone();
        power_failure(&mut failed, seed);
        check("WR3", &failed, &states[1..2], &mut problems);
    }
    assert_eq!(problems, Problems::new());
}

#[test]
fn the_operations_come_in_this_order() {
    let plain = [Operation::Write, Operation::Sync];
    let rollover = [
        Operation::Create,
        Operation::Write,
        Operation::Sync,
        Operation::SyncFolder,
        Operation::Write,
        Operation::Sync,
    ];
    for (ready, settings, expected) in [
        (ready(1), large(), plain.to_vec()),
        (ready(2), settings(u64::MAX, 100), plain.repeat(2)),
        (ready(1), small(), [&rollover[..], &plain].concat()),
    ] {
        let mut kinds = Vec::new();
        for k in 1.. {
            let mut log = open(base().disk(), settings);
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
    // Two records; and twice a rollover with its record.
    for (settings, operations) in [(settings(u64::MAX, 100), 4), (settings(1, 100), 16)] {
        let mut points = 0;
        for k in 1.. {
            let mut log = open(base().disk(), settings);
            let planned = Planned { tag: 0, part: HALF };
            log.files_mut().process().plan_error(k, planned);
            let first = store_all(&mut log, &ready);
            if log.files_mut().process().failed().is_none() {
                break;
            }
            points += 1;
            let first = first.unwrap_err();
            assert_eq!(first.exit_code(), 21);
            assert_eq!(log.store(ready.hard_state, &ready.entries), Err(first));
            // Nothing was tried again.
            assert!(
                !log.files_mut().process().failed().unwrap().after.files,
                "a second try at operation {k}"
            );
        }
        assert_eq!(points, operations);
    }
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
fn cannot_write(settings: LogSettings, folder: &Folder, entries: &[Entry], cause: &Cause) {
    let mut log = open(folder.disk(), settings);
    let before = on_disk(log.files_mut());
    let failed = log.store(state(2, None), entries).unwrap_err();
    assert_eq!(&failed.cause, cause);
    assert_eq!(log.store(state(2, None), &[]), Err(failed));
    assert_eq!(on_disk(log.files_mut()), before);
}

#[test]
fn what_cannot_be_written_ends_the_log() {
    let too_large = command(3, 2, vec![0; 5 << 20]);
    cannot_write(
        large(),
        &base(),
        slice::from_ref(&too_large),
        &Cause::DoesNotFit,
    );
    // Also where a rollover would come first: no segment is created for it.
    cannot_write(small(), &base(), &[too_large], &Cause::DoesNotFit);
    // The only segment is number 3, and its header has the largest number.
    let mut last = Folder::default();
    last.files
        .insert(crabraft_storage::LOCK.to_owned(), Vec::new());
    last.number = u64::MAX - 1;
    last.header(3);
    cannot_write(large(), &last, &[], &Cause::Overflow);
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
fn a_refused_start_gives_the_files_back() {
    let refused = not_opened(Folder::default().disk());
    assert!(matches!(refused, OpenError::Refused(refusal) if refusal.reason.code() == "F1"));
}

/// The crash point of a rollover: the state is the one before the `Ready`.
fn before_the_record(name: &str, kind: Operation, nth: u32) {
    let ready = ready(1);
    let states = states(&ready, false);
    point(name, small(), &ready, &states, (kind, nth), |_, _| vec![0]);
}

#[test]
fn ro1_create_the_next_segment() {
    before_the_record("RO1", Operation::Create, 1);
}

#[test]
fn ro2_write_its_header() {
    before_the_record("RO2", Operation::Write, 1);
}

#[test]
fn ro3_sync_it() {
    before_the_record("RO3", Operation::Sync, 1);
}

#[test]
fn ro4_sync_the_folder() {
    before_the_record("RO4", Operation::SyncFolder, 1);
}

#[test]
fn ro5_write_the_link() {
    before_the_record("RO5", Operation::Write, 2);
}

#[test]
fn ro6_sync_the_old_segment() {
    before_the_record("RO6", Operation::Sync, 2);
}

#[test]
fn ro7_the_first_record() {
    let ready = ready(1);
    let states = states(&ready, false);
    let at = (Operation::Write, 3);
    point("RO7", small(), &ready, &states, at, |part, _| {
        all_or_nothing(part)
    });
}

/// The whole records of a segment.
fn records(disk: &Disk, id: u64) -> Vec<(HardState, Content)> {
    let file = disk.read(&segment(id)).unwrap();
    let mut records = Vec::new();
    let mut at = 0;
    while let Ok(record) = frame(&file, at, id, None) {
        records.push(content(&record).unwrap());
        at += record.len;
    }
    records
}

fn kinds(disk: &Disk, id: u64) -> Vec<&'static str> {
    let kind = |(_, content): &(HardState, Content)| match content {
        Content::Header(_) => "header",
        Content::Created => "created",
        Content::Entries(_) => "entries",
        Content::Link { .. } => "link",
        Content::Snapshot { .. } => "snapshot",
    };
    records(disk, id).iter().map(kind).collect()
}

pub(crate) fn segments(disk: &Disk) -> Vec<String> {
    let listed = disk.list().unwrap().into_iter().map(|file| file.name);
    listed.filter(|name| name.starts_with("segment-")).collect()
}

#[test]
fn every_record_gets_its_own_segment() {
    let mut log = open(base().disk(), small());
    for index in 3..6 {
        let entries = [entry(index, 2)];
        assert_eq!(log.store(state(2, Some(3)), &entries), Ok(1));
    }
    let disk = log.into_files();
    assert_eq!(segments(&disk), [1, 2, 3, 4].map(segment));
    assert_eq!(kinds(&disk, 1), ["header", "created", "entries", "link"]);
    for id in [2, 3] {
        assert_eq!(kinds(&disk, id), ["header", "entries", "link"]);
    }
    assert_eq!(kinds(&disk, 4), ["header", "entries"]);
    assert_eq!(recovered(&disk).unwrap().entries.len(), 5);
}

#[test]
fn a_segment_without_data_is_never_full() {
    let mut log = open(Folder::new().disk(), small());
    assert_eq!(log.store(state(1, None), &[]), Ok(0));
    assert_eq!(segments(&log.into_files()), [segment(1)]);
    // A restart behind a rollover whose first record was never written.
    let mut disk = crash_at(small(), &ready(1), Operation::Write, 3, 0);
    disk.kill();
    let mut log = open(disk, small());
    assert_eq!(store_all(&mut log, &ready(1)), Ok(()));
    assert_eq!(segments(&log.into_files()), [1, 2].map(segment));
}

#[test]
fn the_link_and_the_header_repeat_the_last_synced_record() {
    // Two parts, and a rollover before each.
    let mut log = open(base().disk(), settings(1, 100));
    assert_eq!(store_all(&mut log, &ready(2)), Ok(()));
    let disk = log.into_files();
    let synced = [
        (state(1, Some(1)), LogIndex(2), Term(1)),
        (state(2, Some(3)), LogIndex(3), Term(2)),
    ];
    for (id, (hard_state, index, term)) in (1..).zip(synced) {
        let link = records(&disk, id).pop().unwrap();
        assert_eq!(link, (hard_state, Content::Link { next: id + 1 }));
        let (of_header, header) = records(&disk, id + 1).remove(0);
        let Content::Header(header) = header else {
            panic!("no header");
        };
        assert_eq!(of_header, hard_state);
        assert_eq!((header.last_index, header.last_term), (index, term));
        assert_eq!(header.snapshot, None);
    }
}

#[test]
fn a_new_header_carries_the_snapshot_reference() {
    let mut folder = base();
    folder.compact(1, 2, 1);
    let mut log = open(folder.disk(), small());
    assert_eq!(log.store(state(2, Some(3)), &[entry(3, 2)]), Ok(1));
    let disk = log.into_files();
    let (_, header) = records(&disk, 2).remove(0);
    let Content::Header(header) = header else {
        panic!("no header");
    };
    assert_eq!(header.snapshot, Some(reference(2, 1)));
    let found = recovered(&disk).unwrap();
    assert_eq!(found.snapshot.index, LogIndex(2));
    assert_eq!(found.entries, [entry(3, 2)]);
}

#[test]
fn a_segment_of_exactly_segment_bytes_is_full() {
    let length = base().len(1) as u64;
    let mut log = open(base().disk(), settings(length, MOST_ENTRY_BYTES));
    assert_eq!(log.store(state(2, Some(3)), &[entry(3, 2)]), Ok(1));
    assert_eq!(segments(&log.into_files()), [1, 2].map(segment));
}

/// Everything that a log writes, on any files: entries over three starts, with a torn record
/// before each later start. Says what the last start found, and the content of every file.
fn a_life<F: Files>(mut files: F, settings: LogSettings) -> (Restored, Vec<(String, Vec<u8>)>) {
    let mut next = 3;
    let mut found;
    loop {
        let (mut log, restored) = Log::open(files, &identity(), settings)
            .map_err(|(error, _)| error)
            .unwrap();
        found = restored;
        if next == 12 {
            files = log.into_files();
            break;
        }
        let entries = [7, 8, 9].map(|byte| vec![byte; 40]).into_iter();
        let entries = (next..).zip(entries);
        let ready = Ready {
            hard_state: state(2, Some(3)),
            entries: entries.map(|(i, body)| command(i, 2, body)).collect(),
        };
        store_all(&mut log, &ready).unwrap();
        next += 3;
        files = log.into_files();
        // A record that a killed process didn't finish.
        let last = files.list().unwrap().pop().unwrap();
        files.write(&last.name, last.len, &[0, 0, 0]).unwrap();
        files.sync(&last.name).unwrap();
    }
    let names = files.list().unwrap().into_iter().map(|file| file.name);
    // Windows doesn't let anybody read a file whose lock is held.
    let names = names.filter(|name| name != crabraft_storage::LOCK);
    let content = names.map(|name| (name.clone(), files.read(&name).unwrap()));
    let content = content.collect();
    (found, content)
}

/// Appending, splitting and rollover on real files, byte for byte as on the simulated disk.
#[test]
fn a_log_on_real_files_writes_what_the_simulated_disk_holds() {
    let cases = [
        ("one", large(), 1),
        ("each", small(), 4),
        ("split", settings(1, 100), 10),
    ];
    for (name, settings, segments) in cases {
        let path = base().real(&format!("a_life_{name}"));
        let simulated = a_life(base().disk(), settings);
        let real = a_life(RealFiles::new(path), settings);
        assert_eq!(real, simulated, "{name}");
        assert_eq!(simulated.0.entries.len(), 11, "{name}");
        assert_eq!(simulated.1.len(), segments, "{name}");
    }
}

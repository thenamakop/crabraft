//! What the simulated disk keeps, and what a crash and a power failure take away
//! (Sim 7.2 to 7.4).

#![expect(clippy::disallowed_macros, reason = "tests assert")]

use std::collections::BTreeSet;

use crabraft_core::{Entry, HardState, LogIndex, NodeId, Payload, SnapshotMeta, Term};
use crabraft_storage::disk::{self, Disk, Rules, Survived};
use crabraft_storage::format::MOST_ENTRY_BYTES;
use crabraft_storage::{
    Body, FileErrorKind, Files, FolderSync, Identity, LOCK, Log, LogSettings, Planned, Record,
    SnapshotKind, replay,
};
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::{Rng, SeedableRng};

const NOTHING: u64 = 0;
const HALF: u64 = 1 << 63;
const ALL: u64 = u64::MAX;
/// How often a test lets the power fail, each time with other choices.
const FAILURES: u64 = 100;

/// A disk with a folder that is durable.
fn disk() -> Disk {
    let mut disk = Disk::new(Rules::Posix);
    disk.make_folder().unwrap();
    disk.sync_parent().unwrap();
    disk
}

/// A disk with the file `a`, durable with this content.
fn disk_with(content: &[u8]) -> Disk {
    let mut disk = disk();
    disk.create("a").unwrap();
    disk.write("a", 0, content).unwrap();
    disk.sync("a").unwrap();
    disk.sync_folder().unwrap();
    disk
}

fn power_failure(disk: &mut Disk, number: u64) {
    let mut rng = ChaCha8Rng::seed_from_u64(number);
    disk.power_failure(&mut |n| rng.next_u64() % n);
}

/// What `a` can contain after a power failure, `None` if it can be gone.
fn outcomes(disk: &Disk) -> BTreeSet<Option<Vec<u8>>> {
    (0..FAILURES)
        .map(|number| {
            let mut disk = disk.clone();
            power_failure(&mut disk, number);
            disk.read("a").ok()
        })
        .collect()
}

fn has(outcomes: &BTreeSet<Option<Vec<u8>>>, content: &[u8]) -> bool {
    outcomes.contains(&Some(content.to_vec()))
}

/// The next file operation fails.
fn fail_next(disk: &mut Disk, part: u64) {
    disk.process().plan_error(1, Planned { tag: 0, part });
}

/// The process ends at the next operation.
fn crash_next(disk: &mut Disk, part: u64) {
    disk.process().plan(1, Planned { tag: 0, part });
}

#[test]
fn a_failed_sync_shows_the_data_and_a_power_failure_can_lose_it() {
    let mut disk = disk_with(b"old");
    disk.write("a", 0, b"new").unwrap();
    fail_next(&mut disk, ALL);
    assert!(disk.sync("a").is_err());
    assert_eq!(disk.read("a").unwrap(), b"new");
    disk.sync("a").unwrap();
    let outcomes = outcomes(&disk);
    assert!(has(&outcomes, b"old") && has(&outcomes, b"new"));
}

#[test]
fn bytes_written_again_after_a_failed_sync_are_pending_again() {
    let mut disk = disk_with(b"old");
    disk.write("a", 0, b"new").unwrap();
    fail_next(&mut disk, ALL);
    assert!(disk.sync("a").is_err());
    disk.write("a", 0, b"new").unwrap();
    disk.sync("a").unwrap();
    assert_eq!(outcomes(&disk), BTreeSet::from([Some(b"new".to_vec())]));
}

#[test]
fn a_failed_folder_sync_is_never_made_up_for() {
    let mut disk = disk();
    disk.create("a").unwrap();
    disk.sync("a").unwrap();
    fail_next(&mut disk, ALL);
    assert!(disk.sync_folder().is_err());
    assert_eq!(disk.sync_folder(), Ok(FolderSync::Done));
    assert_eq!(outcomes(&disk), BTreeSet::from([None, Some(Vec::new())]));
}

#[test]
fn a_failed_write_or_new_length_is_done_in_any_part() {
    for (part, written, cut, grown) in [
        (NOTHING, "abcd", 4, 4),
        (HALF, "wxcd", 2, 6),
        (ALL, "wxyz", 0, 8),
    ] {
        let mut disk = disk_with(b"abcd");
        fail_next(&mut disk, part);
        assert!(disk.write("a", 0, b"wxyz").is_err());
        assert_eq!(disk.read("a").unwrap(), written.as_bytes(), "{part}");
        for (to, length) in [(0, cut), (8, grown)] {
            let mut disk = disk_with(b"abcd");
            fail_next(&mut disk, part);
            assert!(disk.set_len("a", to).is_err());
            assert_eq!(disk.read("a").unwrap().len(), length, "{part} {to}");
        }
    }
}

#[test]
fn a_failed_creation_leaves_a_file_or_none() {
    for (part, exists) in [(NOTHING, false), (ALL, true)] {
        let mut disk = disk();
        fail_next(&mut disk, part);
        assert!(disk.create("a").is_err());
        assert_eq!(disk.read("a").is_ok(), exists, "{part}");
    }
}

#[test]
fn a_failed_deletion_leaves_the_file() {
    for part in [NOTHING, ALL] {
        let mut disk = disk_with(b"abc");
        fail_next(&mut disk, part);
        assert!(disk.delete("a").is_err());
        assert_eq!(disk.read("a").unwrap(), b"abc", "{part}");
    }
}

#[test]
fn lost_bytes_beyond_the_old_end_show_zeros() {
    let mut disk = disk_with(b"");
    disk.write("a", 0, &[7; 16]).unwrap();
    let outcomes = outcomes(&disk);
    let bytes = outcomes.iter().flatten().flatten();
    assert!(bytes.clone().all(|&byte| byte == 0 || byte == 7));
    assert!(bytes.clone().any(|&byte| byte == 0));
}

#[test]
fn a_later_write_survives_without_an_earlier_one() {
    let mut disk = disk_with(&[0; 8]);
    disk.write("a", 0, b"AA").unwrap();
    disk.write("a", 4, b"BB").unwrap();
    assert!(has(&outcomes(&disk), b"\0\0\0\0BB\0\0"));
}

#[test]
fn a_later_piece_survives_without_an_earlier_one() {
    let mut disk = disk_with(&[0; 64]);
    disk.write("a", 0, &[1; 64]).unwrap();
    let torn = outcomes(&disk).into_iter().flatten().any(|content| {
        let lost = content.iter().position(|&byte| byte == 0);
        lost.is_some_and(|lost| content.iter().skip(lost).any(|&byte| byte == 1))
    });
    assert!(torn);
}

#[test]
fn a_length_can_survive_while_the_last_piece_is_lost() {
    let mut disk = disk_with(b"");
    disk.write("a", 0, &[1; 64]).unwrap();
    let mut outcomes = outcomes(&disk).into_iter().flatten();
    assert!(outcomes.any(|content| content.len() == 64 && content.last() == Some(&0)));
}

#[test]
fn a_file_can_end_behind_the_last_piece_that_survived() {
    let mut disk = disk_with(b"");
    disk.write("a", 0, &[1; 64]).unwrap();
    let mut outcomes = outcomes(&disk).into_iter().flatten();
    assert!(outcomes.any(|content| content.len() < 64 && content.last() == Some(&1)));
}

#[test]
fn a_new_file_without_a_folder_sync_can_disappear() {
    let mut disk = disk();
    disk.create("a").unwrap();
    disk.write("a", 0, b"abc").unwrap();
    disk.sync("a").unwrap();
    assert_eq!(
        outcomes(&disk),
        BTreeSet::from([None, Some(b"abc".to_vec())])
    );
}

#[test]
fn with_the_windows_rules_a_name_waits_for_the_power_failure() {
    let mut disk = Disk::new(Rules::Windows);
    disk.make_folder().unwrap();
    assert_eq!(disk.sync_parent(), Ok(FolderSync::NotSupported));
    disk.create("a").unwrap();
    disk.sync("a").unwrap();
    assert_eq!(disk.sync_folder(), Ok(FolderSync::NotSupported));
    disk.kill();
    assert_eq!(disk.read("a"), Ok(Vec::new()));
    assert_eq!(outcomes(&disk), BTreeSet::from([None, Some(Vec::new())]));
    // The folder's own name waits too.
    let folder_gone = (0..FAILURES).any(|number| {
        let mut disk = disk.clone();
        power_failure(&mut disk, number);
        disk.list().is_err()
    });
    assert!(folder_gone);
}

#[test]
fn a_power_failure_loses_bytes() {
    let mut disk = disk_with(&[0; 16]);
    disk.write("a", 0, &[1; 16]).unwrap();
    assert!(outcomes(&disk).len() > 1);
}

#[test]
fn a_killed_process_loses_nothing() {
    let mut disk = disk();
    disk.create("a").unwrap();
    disk.write("a", 0, b"abc").unwrap();
    disk.kill();
    assert_eq!(disk.read("a").unwrap(), b"abc");
}

#[test]
fn the_lock_ends_with_the_start() {
    let mut disk = disk();
    disk.create(LOCK).unwrap();
    disk.sync_folder().unwrap();
    for ends_by_power_failure in [false, true] {
        disk.lock().unwrap();
        if ends_by_power_failure {
            power_failure(&mut disk, 0);
        } else {
            disk.kill();
        }
        disk.rival(true).unwrap();
        disk.rival(false).unwrap();
    }
}

#[test]
fn after_a_crash_every_operation_fails_and_changes_nothing() {
    let mut disk = disk_with(b"abc");
    disk.create(LOCK).unwrap();
    crash_next(&mut disk, NOTHING);
    assert!(disk.write("a", 0, b"x").is_err());
    assert!(disk.make_folder().is_err());
    assert!(disk.create("b").is_err());
    assert!(disk.write("a", 0, b"x").is_err());
    assert!(disk.set_len("a", 0).is_err());
    assert!(disk.sync("a").is_err());
    assert!(disk.sync_folder().is_err());
    assert!(disk.sync_parent().is_err());
    assert!(disk.delete("a").is_err());
    // Not `NotFound` or anything else the node could act on.
    assert_eq!(disk.read("b").unwrap_err().kind, FileErrorKind::Other);
    assert_eq!(disk.list().unwrap_err().kind, FileErrorKind::Other);
    assert_eq!(disk.lock().unwrap_err().kind, FileErrorKind::Other);
    disk.kill();
    assert_eq!(disk.read("a").unwrap(), b"abc");
    let names: Vec<String> = disk.list().unwrap().into_iter().map(|f| f.name).collect();
    assert_eq!(names, [LOCK, "a"]);
}

#[test]
fn a_crash_does_a_part_of_a_write() {
    let mut disk = disk_with(b"abcd");
    crash_next(&mut disk, HALF);
    assert!(disk.write("a", 0, b"wxyz").is_err());
    disk.kill();
    assert_eq!(disk.read("a").unwrap(), b"wxcd");
    // A sync that is done before the process ends has made everything durable.
    crash_next(&mut disk, ALL);
    assert!(disk.sync("a").is_err());
    disk.kill();
    assert_eq!(outcomes(&disk), BTreeSet::from([Some(b"wxcd".to_vec())]));
}

#[test]
fn an_abandoned_cut_does_not_cut_what_was_synced_later() {
    let mut disk = disk_with(b"abcd");
    fail_next(&mut disk, ALL);
    assert!(disk.set_len("a", 0).is_err());
    fail_next(&mut disk, ALL);
    assert!(disk.sync("a").is_err());
    disk.write("a", 0, b"xy").unwrap();
    disk.sync("a").unwrap();
    assert_eq!(
        outcomes(&disk),
        BTreeSet::from([Some(b"xy".to_vec()), Some(b"xycd".to_vec())])
    );
}

#[test]
fn the_same_choices_give_the_same_bytes() {
    let mut disk = disk_with(&[0; 64]);
    disk.write("a", 0, &[1; 64]).unwrap();
    disk.create("b").unwrap();
    let result = |number| {
        let mut disk = disk.clone();
        power_failure(&mut disk, number);
        (disk.list(), disk.read("a"))
    };
    for number in 0..FAILURES {
        assert_eq!(result(number), result(number));
    }
    assert!((1..FAILURES).any(|number| result(number) != result(0)));
}

#[test]
fn a_deletion_without_a_folder_sync_can_be_undone() {
    let mut disk = disk_with(b"abc");
    disk.delete("a").unwrap();
    assert_eq!(
        outcomes(&disk),
        BTreeSet::from([None, Some(b"abc".to_vec())])
    );
    disk.sync_folder().unwrap();
    assert_eq!(outcomes(&disk), BTreeSet::from([None]));
}

#[test]
fn a_lost_folder_is_empty_when_it_is_made_again() {
    let mut disk = Disk::new(Rules::Posix);
    disk.make_folder().unwrap();
    disk.create("a").unwrap();
    disk.write("a", 0, b"abc").unwrap();
    disk.sync("a").unwrap();
    disk.sync_folder().unwrap();
    let mut lost = 0;
    for number in 0..FAILURES {
        let mut disk = disk.clone();
        power_failure(&mut disk, number);
        if disk.list().is_err() {
            lost += 1;
            disk.make_folder().unwrap();
            assert_eq!(disk.list().unwrap(), [], "power failure {number}");
        }
    }
    assert!(lost > 0);
}

#[test]
fn a_failed_parent_sync_is_never_made_up_for() {
    let mut disk = Disk::new(Rules::Posix);
    disk.make_folder().unwrap();
    fail_next(&mut disk, ALL);
    assert!(disk.sync_parent().is_err());
    assert_eq!(disk.sync_parent(), Ok(FolderSync::Done));
    let gone: BTreeSet<bool> = (0..FAILURES)
        .map(|number| {
            let mut disk = disk.clone();
            power_failure(&mut disk, number);
            disk.list().is_err()
        })
        .collect();
    assert_eq!(gone, BTreeSet::from([false, true]));
}

#[test]
fn a_crash_at_a_deletion_deletes_or_not() {
    for (part, left) in [(NOTHING, true), (ALL, false)] {
        let mut disk = disk_with(b"abc");
        crash_next(&mut disk, part);
        assert!(disk.delete("a").is_err());
        disk.kill();
        assert_eq!(disk.read("a").is_ok(), left, "{part}");
    }
}

/// The power fails and takes these choices, in the order in which they are asked for.
fn power_failure_with(disk: &mut Disk, choices: &[u64]) -> Survived {
    let mut choices = choices.iter();
    let survived = disk.power_failure(&mut |_| *choices.next().expect("another choice"));
    assert_eq!(choices.next(), None, "a choice that nothing asked for");
    survived
}

#[test]
fn a_power_failure_says_what_it_did() {
    let nothing = Survived::default();
    let lost = Survived {
        lost: true,
        ..nothing
    };
    let appended = || {
        let mut disk = disk_with(b"old");
        disk.write("a", 3, b"new").unwrap();
        disk
    };
    // Longer or not, the number of cuts, each cut, and then each piece.
    let whole = power_failure_with(&mut appended(), &[1, 0, 1]);
    assert_eq!(whole, nothing);
    assert_eq!(power_failure_with(&mut appended(), &[0, 0, 0]), lost);
    // The new length survives and the bytes don't.
    let zeros = Survived {
        zeros: true,
        ..lost
    };
    assert_eq!(power_failure_with(&mut appended(), &[1, 0, 0]), zeros);
    let later = Survived {
        later_piece: true,
        ..zeros
    };
    assert_eq!(power_failure_with(&mut appended(), &[1, 1, 1, 0, 1]), later);
    // A lost piece inside the old content keeps its old value.
    let mut inside = disk_with(b"old");
    inside.write("a", 0, b"new").unwrap();
    assert_eq!(power_failure_with(&mut inside, &[0, 0]), lost);

    // A creation that is lost takes the file, and nothing of its content counts.
    let mut created = disk_with(b"old");
    created.create("b").unwrap();
    created.write("b", 0, b"new").unwrap();
    let removed = Survived {
        removed: true,
        ..nothing
    };
    assert_eq!(power_failure_with(&mut created, &[0, 0, 0, 0]), removed);
}

/// What recovery reads from a disk with given records is what `replay` makes of them.
#[test]
fn a_disk_with_given_records_is_read_as_replay_reads_them() {
    let identity = Identity {
        cluster: 1,
        node: NodeId(1),
        members: vec![NodeId(1), NodeId(2), NodeId(3)],
    };
    let record = |term, body| {
        let hard_state = HardState {
            term: Term(term),
            vote: None,
        };
        Record { hard_state, body }
    };
    let entries = |terms: &[u64]| {
        let entry = |(&term, index)| Entry {
            index: LogIndex(index),
            term: Term(term),
            payload: Payload::Command(vec![7]),
        };
        Body::Entries(terms.iter().zip(1..).map(entry).collect())
    };
    let snapshot = |index| Body::Snapshot {
        meta: SnapshotMeta {
            index: LogIndex(index),
            term: Term(1),
        },
        kind: SnapshotKind::Install,
    };
    // Those of the scripts, and two snapshots, each with a file of its own.
    let cases = [
        vec![],
        vec![record(4, entries(&[]))],
        vec![record(u64::MAX, entries(&[]))],
        vec![record(1, entries(&[1]))],
        vec![record(2, entries(&[1, 1, 2]))],
        vec![record(1, snapshot(1))],
        vec![record(1, snapshot(5))],
        vec![record(1, snapshot(2)), record(1, snapshot(5))],
    ];
    for records in cases {
        let mut disk = disk::holding(&identity, &records).unwrap();
        disk.power_failure(&mut |_| 0);
        let settings = LogSettings::new(4096, MOST_ENTRY_BYTES).unwrap();
        let (log, restored) = Log::open(disk, &identity, settings).unwrap();
        assert_eq!(restored, replay(&records), "{records:?}");
        assert_eq!(log.reported(), [], "{records:?}");
    }
}

//! Step two of recovery: what a restart changes, and its crash points (Raft design 13.7 and
//! 14).

use crabraft_core::Restored;
use crabraft_storage::disk::Disk;
use crabraft_storage::format::{Content, MOST_ENTRY_BYTES};
use crabraft_storage::{Files, Log, OpenError, Planned, StorageFailed};

use crate::folders::{Folder, command, entry, identity, on_disk, segment, state};
use crate::writing::{FAILURES, base, large, open, power_failure, recovered, segments, settings};

/// The base, and this many entries of term 2 behind it.
fn base_and(count: u64) -> Restored {
    let mut folder = base();
    for index in 3..3 + count {
        folder.put(
            1,
            state(2, Some(3)),
            &Content::Entries(vec![entry(index, 2)]),
        );
    }
    folder.restored()
}

fn store(log: &mut Log<Disk>, index: u64) -> Result<usize, StorageFailed> {
    log.store(state(2, Some(3)), &[entry(index, 2)])
}

/// The state is there after every power failure.
fn survives(disk: &Disk, expected: &Restored) {
    for seed in 0..FAILURES {
        let mut failed = disk.clone();
        power_failure(&mut failed, seed);
        assert_eq!(recovered(&failed), Ok(expected.clone()), "lost record");
    }
}

/// The disk after an error at the `k`-th operation of a `store`, and after the process ended.
fn failed_store(log_settings: crabraft_storage::LogSettings, k: u64) -> Disk {
    let mut log = open(base().disk(), log_settings);
    let planned = Planned {
        tag: 0,
        part: u64::MAX,
    };
    log.files_mut().process().plan_error(k, planned);
    store(&mut log, 3).unwrap_err();
    let mut disk = log.into_files();
    disk.kill();
    disk
}

#[test]
fn k3_after_a_failed_sync_at_wr2() {
    // The second operation is the sync of the record.
    let disk = failed_store(large(), 2);
    let restarted = open(disk, large()).into_files();
    survives(&restarted, &base_and(1));
    let mut log = open(restarted, large());
    assert_eq!(store(&mut log, 4), Ok(1));
    assert_eq!(store(&mut log, 5), Ok(1));
    survives(&log.into_files(), &base_and(3));
}

#[test]
fn k3_after_a_failed_sync_at_ro6() {
    // The sixth operation of a rollover is the sync of the segment with the link.
    let disk = failed_store(crate::writing::small(), 6);
    let restarted = open(disk, large()).into_files();
    assert_eq!(segments(&restarted), [1, 2].map(segment));
    survives(&restarted, &base().restored());
    let mut log = open(restarted, large());
    assert_eq!(store(&mut log, 3), Ok(1));
    assert_eq!(store(&mut log, 4), Ok(1));
    survives(&log.into_files(), &base_and(2));
}

/// The base with a torn record of 600 bytes behind it.
fn torn() -> Folder {
    let mut folder = base();
    let large = Content::Entries(vec![command(3, 1, vec![7; 700])]);
    let record = folder.record(1, 4, state(1, Some(1)), &large);
    folder.append(1, &record[..600]);
    folder
}

/// The example of the reviewed design: the sync of a cut fails, so that the cut can be lost
/// long after the node has gone on to the next segment.
#[test]
fn old_bytes_behind_a_link_after_a_lost_cut() {
    let length = base().len(1) as u64;
    let mut disk = torn().disk();
    // The cut, the record again, and the sync.
    let planned = Planned { tag: 0, part: 0 };
    disk.process().plan_error(3, planned);
    let (error, mut disk) = Log::open(disk, &identity(), large()).unwrap_err();
    assert!(matches!(error, OpenError::Failed(_)), "{error}");
    disk.kill();
    let mut log = open(disk, settings(length, MOST_ENTRY_BYTES));
    assert_eq!(store(&mut log, 3), Ok(1));
    assert_eq!(store(&mut log, 4), Ok(1));
    let disk = log.into_files();
    assert_eq!(segments(&disk), [1, 2].map(segment));
    let link_end = length + 58;
    let mut came_back = 0;
    for seed in 0..FAILURES {
        let mut failed = disk.clone();
        power_failure(&mut failed, seed);
        let first = failed.read(&segment(1)).unwrap();
        came_back += u64::from(first.len() as u64 > link_end);
        assert_eq!(recovered(&failed), Ok(base_and(2)), "lost record");
    }
    assert!(came_back > 0, "the old bytes never came back");
}

#[test]
fn a_failure_before_step_5_stops_the_node() {
    // The cut, the write of the last record, and the sync.
    for k in 1..=3 {
        let mut disk = torn().disk();
        let planned = Planned {
            tag: 0,
            part: 1 << 63,
        };
        disk.process().plan_error(k, planned);
        let (error, mut disk) = Log::open(disk, &identity(), large()).unwrap_err();
        let OpenError::Failed(failed) = error else {
            panic!("operation {k}: {error}");
        };
        assert_eq!(failed.exit_code(), 21);
        // Nothing was tried again.
        assert!(!disk.process().failed().unwrap().after.files);
    }
    let mut disk = torn().disk();
    disk.process().plan_error(4, Planned { tag: 0, part: 0 });
    drop(open(disk, large()));
}

/// Everything from the created record on is damaged. A start must not cut any of it, or the
/// folder would look like an unfinished creation (rule K11).
#[test]
fn a_used_node_with_everything_damaged_is_refused_unchanged() {
    let mut folder = Folder::six();
    for byte in &mut folder.files.get_mut(&segment(1)).unwrap()[202..] {
        *byte ^= 1;
    }
    let disk = folder.disk();
    let before = on_disk(&disk);
    let (error, disk) = Log::open(disk, &identity(), large()).unwrap_err();
    assert_eq!(on_disk(&disk), before, "outcome: bytes changed");
    let OpenError::Refused(refusal) = error else {
        panic!("{error}");
    };
    assert_eq!(refusal.reason.code(), "F4");
}

/// Behind a link, the next segment with its header and a torn first record.
#[test]
fn a_torn_first_record_behind_a_link_syncs_both_segments() {
    let mut folder = base();
    folder.roll(1);
    let entries = Content::Entries(vec![entry(3, 1)]);
    let record = folder.record(2, 6, state(1, Some(1)), &entries);
    folder.append(2, &record[..40]);
    // The cut, the link again, and the syncs of both segments.
    for k in 1..=4 {
        let mut disk = folder.disk();
        disk.process().plan_error(k, Planned { tag: 0, part: 0 });
        let (error, _) = Log::open(disk, &identity(), large()).unwrap_err();
        assert!(matches!(error, OpenError::Failed(_)), "{error}");
    }
    let disk = open(folder.disk(), large()).into_files();
    assert_eq!(disk.read(&segment(2)).unwrap().len(), 202);
    survives(&disk, &base().restored());
}

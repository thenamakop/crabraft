//! Creating a node: its fingerprint, its operations and crash points, and what it refuses
//! (Raft design 13.8 and 14).

use std::collections::BTreeSet;

use crabraft_core::{NodeId, Restored};
use crabraft_storage::disk::{Disk, Rules};
use crabraft_storage::{
    CreateError, Files, Log, Operation, Planned, RealFiles, create, decide, fingerprint,
};

use crate::folders::{Folder, empty, identity, on_disk, on_files, segment};
use crate::restart::Noted;
use crate::writing::{FAILURES, HALF, PARTS, large, power_failure};

#[test]
fn the_fingerprint_is_that_of_the_design() {
    let members = |ids: &[u64]| ids.iter().map(|&id| NodeId(id)).collect::<Vec<_>>();
    // Calculated outside this crate. The first one has a leading zero.
    for (cluster, ids, expected) in [
        (7, &[1, 2, 3][..], "0948d094"),
        (7, &[3, 1, 2], "0948d094"),
        (7, &[1], "6750c577"),
        (0x0102_0304_0506_0708, &[1, 2, 3, 4, 5], "3ee5254e"),
    ] {
        let found = format!("{:08x}", fingerprint(cluster, &members(ids)));
        assert_eq!(found, expected, "cluster {cluster}, members {ids:?}");
    }
}

/// What the next start on this disk says: `starts`, or the reason of its refusal.
fn next_start(disk: &Disk) -> &'static str {
    match decide(&mut disk.clone(), &identity()) {
        Ok(found) => {
            assert_eq!(found.restored, Restored::default());
            "starts"
        }
        Err(refusal) => refusal.reason.code(),
    }
}

/// The disk after a crash at the `nth` operation of this kind, counted from 1.
fn crash_at(before: &Disk, kind: Operation, nth: u32, part: u64) -> Disk {
    let mut seen = 0;
    for k in 1.. {
        let mut disk = before.clone();
        disk.process().plan(k, Planned { tag: 0, part });
        let _ = create(&mut disk, &identity());
        let crashed = disk.process().crashed().expect("the point never occurs");
        seen += u32::from(crashed.kind == kind);
        if crashed.kind == kind && seen == nth {
            return disk;
        }
    }
    unreachable!()
}

/// A creation that was killed before it synced the header: an unfinished segment 1, and no
/// name in the folder is durable.
fn unfinished(rules: Rules) -> Disk {
    let mut disk = crash_at(&Disk::new(rules), Operation::Sync, 1, 0);
    disk.kill();
    disk
}

/// Creating again is allowed exactly where the start says F1 or F4.
fn create_again(mut disk: Disk, found: &str) {
    let result = create(&mut disk, &identity());
    if matches!(found, "F1" | "F4") {
        result.unwrap();
        disk.kill();
        assert_eq!(next_start(&disk), "starts");
    } else {
        let used = matches!(result, Err(CreateError::Used { .. }));
        assert!(used, "{found}: {result:?}");
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Column {
    Killed,
    Posix,
    Windows,
}

const EVERY: [Column; 3] = [Column::Killed, Column::Posix, Column::Windows];

/// One row of the creation table. `allowed` says what the next start may say after a crash at
/// an operation of this kind with this part. In each column, over all parts and seeds, each of
/// these results occurs.
fn row(
    columns: &[Column],
    points: &[(Operation, u32)],
    before: fn(Rules) -> Disk,
    allowed: impl Fn(Column, Operation, u64) -> Vec<&'static str>,
) {
    for &column in columns {
        let rules = match column {
            Column::Windows => Rules::Windows,
            Column::Killed | Column::Posix => Rules::Posix,
        };
        let (mut seen, mut expected) = (BTreeSet::new(), BTreeSet::new());
        let mut lost = 0;
        for &(kind, nth) in points {
            for part in PARTS {
                let mut crashed = crash_at(&before(rules), kind, nth, part);
                crashed.kill();
                let allowed = allowed(column, kind, part);
                expected.extend(allowed.iter().copied());
                let seeds = if column == Column::Killed {
                    1
                } else {
                    FAILURES
                };
                for seed in 0..seeds {
                    let mut disk = crashed.clone();
                    if column != Column::Killed {
                        power_failure(&mut disk, seed);
                        let there = |d: &Disk| (d.list().is_ok(), on_disk(d));
                        lost += u64::from(there(&disk) != there(&crashed));
                    }
                    let found = next_start(&disk);
                    let at = format!("{column:?}, {kind:?}, part {part}, seed {seed}");
                    assert!(allowed.contains(&found), "{at}: {found}");
                    seen.insert(found);
                    create_again(disk, found);
                }
            }
        }
        assert_eq!(seen, expected, "{column:?}");
        assert!(
            column == Column::Killed || lost > 0,
            "{column:?}: nothing was ever lost"
        );
    }
}

/// The row of CR3 to CR6.
fn before_the_folder_syncs(column: Column, _: Operation, _: u64) -> Vec<&'static str> {
    match column {
        Column::Killed => vec!["F4"],
        Column::Posix | Column::Windows => vec!["F1", "F4"],
    }
}

/// What a power failure under the Windows rules may leave once the created record is written.
const WINDOWS: [&str; 4] = ["F1", "F2", "F4", "starts"];

#[test]
fn cr1_make_the_folder() {
    let at = [(Operation::MakeFolder, 1)];
    row(&EVERY, &at, Disk::new, |_, _, _| vec!["F1"]);
}

#[test]
fn cr2_create_the_lock() {
    let at = [(Operation::Create, 1)];
    row(&EVERY, &at, Disk::new, |column, _, part| match column {
        Column::Killed if part < HALF => vec!["F1"],
        Column::Killed => vec!["F4"],
        Column::Posix | Column::Windows => vec!["F1", "F4"],
    });
}

#[test]
fn cr3_delete_the_unfinished_segment() {
    let at = [(Operation::Delete, 1)];
    row(&EVERY, &at, unfinished, before_the_folder_syncs);
}

#[test]
fn cr4_create_the_segment() {
    let at = [(Operation::Create, 2)];
    row(&EVERY, &at, Disk::new, before_the_folder_syncs);
}

#[test]
fn cr5_write_the_header() {
    let at = [(Operation::Write, 1)];
    row(&EVERY, &at, Disk::new, before_the_folder_syncs);
}

#[test]
fn cr6_sync_the_header() {
    let at = [(Operation::Sync, 1)];
    row(&EVERY, &at, Disk::new, before_the_folder_syncs);
}

#[test]
fn cr7_sync_the_folder_and_its_parent() {
    let at = [(Operation::SyncFolder, 1), (Operation::SyncParent, 1)];
    let columns = [Column::Killed, Column::Posix];
    row(
        &columns,
        &at,
        Disk::new,
        |column, kind, part| match column {
            Column::Killed => vec!["F4"],
            // After both syncs.
            _ if kind == Operation::SyncParent && part >= HALF => vec!["F4"],
            _ => vec!["F1", "F4"],
        },
    );
}

#[test]
fn cr8_write_the_created_record() {
    let at = [(Operation::Write, 2)];
    row(&EVERY, &at, Disk::new, |column, _, part| match column {
        Column::Killed if part == u64::MAX => vec!["starts"],
        Column::Killed => vec!["F4"],
        Column::Posix => vec!["F4", "starts"],
        Column::Windows => WINDOWS.to_vec(),
    });
}

#[test]
fn cr9_sync_the_created_record() {
    let at = [(Operation::Sync, 2)];
    row(&EVERY, &at, Disk::new, |column, _, part| match column {
        Column::Killed => vec!["starts"],
        Column::Posix if part >= HALF => vec!["starts"],
        Column::Posix => vec!["F4", "starts"],
        Column::Windows => WINDOWS.to_vec(),
    });
}

#[test]
fn after_success_a_power_failure() {
    for (rules, expected) in [(Rules::Posix, &["starts"][..]), (Rules::Windows, &WINDOWS)] {
        let mut disk = Disk::new(rules);
        create(&mut disk, &identity()).unwrap();
        let mut seen = BTreeSet::new();
        for seed in 0..FAILURES {
            let mut failed = disk.clone();
            power_failure(&mut failed, seed);
            let found = next_start(&failed);
            seen.insert(found);
            create_again(failed, found);
        }
        assert_eq!(seen, expected.iter().copied().collect(), "{rules:?}");
    }
}

#[test]
fn creation_does_its_operations_in_this_order() {
    use Operation::{Create, Delete, MakeFolder, Sync, SyncFolder, SyncParent, Write};
    let one = segment(1);
    let one = one.as_str();
    let log = [
        (Create, one),
        (Write, one),
        (Sync, one),
        (SyncFolder, ""),
        (SyncParent, ""),
        (Write, one),
        (Sync, one),
    ];
    let cases = [
        (Disk::new(Rules::Posix), (Create, "LOCK")),
        (unfinished(Rules::Posix), (Delete, one)),
    ];
    for (disk, second) in cases {
        let mut noted = Noted::new(disk);
        create(&mut noted, &identity()).unwrap();
        let expected = [(MakeFolder, ""), second].into_iter().chain(log);
        let expected: Vec<_> = expected
            .map(|(operation, name)| (operation, name.to_owned()))
            .collect();
        assert_eq!(noted.operations, expected);
    }
}

#[test]
fn a_new_node_has_these_bytes_and_starts() {
    let expected = fingerprint(7, &identity().members);
    let mut disk = Disk::new(Rules::Posix);
    assert_eq!(create(&mut disk, &identity()), Ok(expected));
    assert_eq!(on_disk(&disk), on_disk(&Folder::new().disk()));
    // In a folder that is missing, and in one that is empty.
    let missing = empty("create_missing");
    let made = empty("create_empty");
    std::fs::create_dir(&made).unwrap();
    for path in [missing, made] {
        let mut files = RealFiles::new(&path);
        assert_eq!(create(&mut files, &identity()), Ok(expected));
        drop(files);
        let found: Vec<_> = Folder::new().files.into_iter().collect();
        let on_files = on_files(&path).into_iter();
        let on_files: Vec<_> = on_files
            .map(|(name, bytes)| (name, bytes.unwrap()))
            .collect();
        assert_eq!(on_files, found);
        let started = Log::open(RealFiles::new(&path), &identity(), large());
        drop(started.map_err(|(error, _)| error).unwrap());
    }
}

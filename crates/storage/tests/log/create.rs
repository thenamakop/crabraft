//! Creating a node: its fingerprint, its operations and crash points, and what it refuses
//! (Raft design 13.8 and 14).

use std::collections::BTreeSet;

use crabraft_core::{ConfigError, NodeId, Restored};
use crabraft_storage::disk::{Disk, Rules};
use crabraft_storage::format::Content;
use crabraft_storage::{
    Cause, CreateError, Files, Identity, LOCK, Log, Operation, Planned, RealFiles, StorageFailed,
    create, decide, fingerprint,
};

use crate::folders::{
    Folder, agrees_with_creation, empty, identity, on_disk, on_files, refuses, segment, state,
};
use crate::restart::{Noted, denied};
use crate::writing::{FAILURES, HALF, PARTS, large, open, power_failure};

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
        Err(refusal) => {
            agrees_with_creation(disk, &refusal);
            refusal.reason.code()
        }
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

/// Creation on this folder is refused before any operation is tried, on the simulated disk and
/// on real files, and no byte changes.
fn refused(test: &str, folder: &Folder) -> CreateError {
    let mut disk = folder.disk();
    let before = on_disk(&disk);
    disk.process().plan(1, Planned { tag: 0, part: 0 });
    let result = create(&mut disk, &identity());
    assert!(disk.process().crashed().is_none(), "an operation was tried");
    disk.kill();
    assert_eq!(on_disk(&disk), before);
    let path = folder.real(test);
    let before = on_files(&path);
    assert_eq!(create(&mut RealFiles::new(&path), &identity()), result);
    assert_eq!(on_files(&path), before);
    result.unwrap_err()
}

fn used(found: &str) -> CreateError {
    CreateError::Used {
        found: found.to_owned(),
    }
}

/// The offsets of the header, of the created record, and the length of a new segment 1.
const HEADER: usize = 40;
const CREATED: usize = 210;
const NEW: usize = 252;

#[test]
fn a_used_folder_is_refused_unchanged() {
    let long = format!("{} with {} bytes", segment(1), Folder::six().len(1));
    assert_eq!(refused("used", &Folder::six()), used(&long));
    // Without LOCK, and none appears.
    let mut folder = Folder::six();
    folder.files.remove("LOCK");
    assert_eq!(refused("used_no_lock", &folder), used(&long));
    // A start refuses a log that is damaged everywhere, and creating again does too.
    let mut folder = Folder::six();
    for byte in folder.files.get_mut(&segment(1)).unwrap() {
        *byte ^= 1;
    }
    let refusal = decide(&mut folder.disk(), &identity()).unwrap_err();
    assert_eq!(refusal.reason.code(), "F4");
    agrees_with_creation(&folder.disk(), &refusal);
    assert_eq!(refused("used_damaged", &folder), used(&long));
}

#[test]
fn segment_1_may_be_made_again_only_up_to_252_bytes_without_a_created_record() {
    let mut folder = Folder::new();
    assert_eq!(folder.len(1), NEW);
    folder.damage(1, CREATED);
    let mut disk = folder.disk();
    create(&mut disk, &identity()).unwrap();
    assert_eq!(on_disk(&disk), on_disk(&Folder::new().disk()));
    let mut files = RealFiles::new(folder.real("again_252"));
    create(&mut files, &identity()).unwrap();

    folder.append(1, &[0]);
    let longer = format!("{} with 253 bytes", segment(1));
    assert_eq!(refused("used_253", &folder), used(&longer));

    // A valid created record counts, whatever the header looks like.
    let mut folder = Folder::new();
    folder.damage(1, HEADER);
    let created = format!("a created record in {}", segment(1));
    assert_eq!(refused("used_created", &folder), used(&created));
}

#[test]
fn a_new_node_with_a_damaged_header_is_not_told_to_run_creation_again() {
    let mut folder = Folder::new();
    folder.damage(1, HEADER);
    let refusal = refuses(
        "damaged_new",
        &folder,
        "F4",
        "the start of segment 1 is damaged or isn't a crabraft log. This node may have been \
         used, so it can't be created again",
    );
    assert_eq!(refusal.offset, Some(0));
}

#[test]
fn any_other_file_is_refused() {
    for name in [
        segment(2),
        "snapshot-0000000000000001.snap".to_owned(),
        "notes".to_owned(),
    ] {
        let mut folder = Folder::default();
        folder.files.insert(name.clone(), Vec::new());
        assert_eq!(refused(&format!("used_{name}"), &folder), used(&name));
    }
    // A folder inside, which the simulated disk doesn't have.
    let path = empty("used_folder_inside");
    std::fs::create_dir_all(path.join("inside")).unwrap();
    let result = create(&mut RealFiles::new(&path), &identity());
    assert_eq!(result, Err(used("inside")));
    assert_eq!(on_files(&path), [("inside".to_owned(), None)]);
}

#[test]
fn creation_is_refused_while_another_process_holds_the_lock() {
    let mut folder = Folder::new();
    folder.damage(1, CREATED);
    folder.rival = true;
    let mut disk = folder.disk();
    let before = on_disk(&disk);
    // The first operation makes the folder, which is there. Nothing else is tried.
    disk.process().plan(2, Planned { tag: 0, part: 0 });
    assert_eq!(create(&mut disk, &identity()), Err(CreateError::InUse));
    assert!(disk.process().crashed().is_none(), "an operation was tried");
    assert_eq!(on_disk(&disk), before);

    let path = folder.real("in_use");
    let before = on_files(&path);
    let mut other = RealFiles::new(&path);
    other.lock().unwrap();
    let result = create(&mut RealFiles::new(&path), &identity());
    assert_eq!(result, Err(CreateError::InUse));
    drop(other);
    assert_eq!(on_files(&path), before);
}

#[test]
fn a_lock_that_was_made_meanwhile_is_a_folder_in_use() {
    let mut noted = Noted::new(Disk::new(Rules::Posix));
    noted.rival_locks_first = true;
    assert_eq!(create(&mut noted, &identity()), Err(CreateError::InUse));
}

/// Another creation finishes between the first look at the folder and the lock.
#[test]
fn the_folder_is_looked_at_again_under_the_lock() {
    let mut noted = Noted::new(Disk::new(Rules::Posix));
    noted.rival = Some(Folder::new());
    let result = create(&mut noted, &identity());
    let created = format!("a created record in {}", segment(1));
    assert_eq!(result, Err(used(&created)));
    noted.disk.kill();
    assert_eq!(on_disk(&noted.disk), on_disk(&Folder::new().disk()));
}

/// What creation says when it couldn't look, and it must not have touched anything.
fn could_not_look(mut noted: Noted, file: &str) {
    let before = on_disk(&noted.disk);
    let failed = StorageFailed {
        file: file.to_owned(),
        cause: Cause::Read(denied()),
    };
    assert_eq!(
        create(&mut noted, &identity()),
        Err(CreateError::Failed(failed))
    );
    assert_eq!(noted.operations, []);
    assert_eq!(on_disk(&noted.disk), before);
}

#[test]
fn a_folder_that_cannot_be_listed_is_not_taken_for_empty() {
    let mut noted = Noted::new(Folder::new().disk());
    noted.unlisted = true;
    could_not_look(noted, "");
}

#[test]
fn a_segment_that_cannot_be_read_is_not_deleted() {
    // Readable, it would be made again.
    let mut folder = Folder::new();
    folder.damage(1, CREATED);
    let mut noted = Noted::new(folder.disk());
    noted.unreadable = Some(segment(1));
    could_not_look(noted, &segment(1));
}

/// Another creation gets as far as its header between the first look and the lock, and ends.
#[test]
fn an_unfinished_segment_that_appears_before_the_lock_is_replaced() {
    let mut rival = Folder::default();
    rival.header(1);
    let mut noted = Noted::new(Disk::new(Rules::Posix));
    noted.rival = Some(rival);
    create(&mut noted, &identity()).unwrap();
    noted.disk.kill();
    assert_eq!(on_disk(&noted.disk), on_disk(&Folder::new().disk()));
}

#[test]
fn a_created_record_counts_whatever_its_number_is() {
    let mut folder = Folder::default();
    folder.files.insert(LOCK.to_owned(), Vec::new());
    folder.header(1);
    folder.number = 4;
    folder.put(1, state(0, None), &Content::Created);
    let created = format!("a created record in {}", segment(1));
    assert_eq!(refused("used_numbered", &folder), used(&created));
}

#[test]
fn a_wrong_member_list_touches_nothing() {
    let ids = |ids: &[u64]| ids.iter().map(|&id| NodeId(id)).collect::<Vec<_>>();
    for (members, error) in [
        (ids(&[2, 1]), ConfigError::UnsortedMembers),
        (ids(&[2, 2]), ConfigError::DuplicateMember),
        ((1..=10).map(NodeId).collect(), ConfigError::TooManyMembers),
        (Vec::new(), ConfigError::NoMembers),
        (ids(&[1, 3]), ConfigError::NotAMember),
    ] {
        let wrong = Identity {
            members,
            ..identity()
        };
        let mut disk = Disk::new(Rules::Posix);
        disk.process().plan(1, Planned { tag: 0, part: 0 });
        let result = create(&mut disk, &wrong);
        assert_eq!(result, Err(CreateError::Members(error)));
        assert!(disk.process().crashed().is_none(), "an operation was tried");
    }
    let path = empty("members");
    let wrong = Identity {
        members: Vec::new(),
        ..identity()
    };
    assert!(create(&mut RealFiles::new(&path), &wrong).is_err());
    assert!(!path.exists());
}

#[test]
fn the_messages_and_exit_codes_of_a_refused_creation() {
    let failed = StorageFailed {
        file: String::new(),
        cause: Cause::DoesNotFit,
    };
    for (error, code, message) in [
        (
            CreateError::InUse,
            Some(20),
            "another process is using node",
        ),
        (
            used("notes"),
            Some(20),
            "node already holds data: notes. Nothing was changed",
        ),
        (
            CreateError::Failed(failed.clone()),
            Some(21),
            "storage failed at : DoesNotFit",
        ),
        (
            CreateError::NotDurable(failed),
            Some(21),
            "couldn't make node durable. Delete the folder, then run the create command again",
        ),
        (
            CreateError::Members(ConfigError::NoMembers),
            None,
            "there is no member",
        ),
    ] {
        assert_eq!(error.exit_code(), code, "{error:?}");
        assert_eq!(error.message("node"), message, "{error:?}");
    }
}

/// The folders on which creation is run, for errors: none yet, and an unfinished one.
fn before_creation() -> [Disk; 2] {
    [Disk::new(Rules::Posix), unfinished(Rules::Posix)]
}

fn is_folder_sync(kind: Operation) -> bool {
    matches!(kind, Operation::SyncFolder | Operation::SyncParent)
}

#[test]
fn an_error_at_each_operation_of_creation() {
    let mut kinds = BTreeSet::new();
    for before in before_creation() {
        for k in 1.. {
            let mut over = false;
            for part in PARTS {
                let mut disk = before.clone();
                disk.process().plan_error(k, Planned { tag: 0, part });
                let result = create(&mut disk, &identity());
                let Some(failed) = disk.process().failed() else {
                    over = true;
                    break;
                };
                kinds.insert(format!("{:?}", failed.kind));
                assert!(!failed.after.files, "{:?}: tried again", failed.kind);
                let error = result.unwrap_err();
                assert_eq!(error.exit_code(), Some(21), "{error:?}");
                let advised = error.message("node").contains("Delete the folder");
                assert_eq!(advised, is_folder_sync(failed.kind), "{:?}", failed.kind);
            }
            if over {
                break;
            }
        }
    }
    let every = [
        "Create",
        "Delete",
        "MakeFolder",
        "Sync",
        "SyncFolder",
        "SyncParent",
        "Write",
    ];
    assert_eq!(kinds.into_iter().collect::<Vec<_>>(), every);
}

/// After any error the process ends, the message is followed, and what comes out survives every
/// power failure.
#[test]
fn the_advice_leads_to_a_node_that_survives() {
    for before in before_creation() {
        // How many operations a creation has on this folder.
        let mut noted = Noted::new(before.clone());
        create(&mut noted, &identity()).unwrap();
        let count = noted.operations.len() as u64;
        // The errors after which creating again is refused: the node is there.
        let mut already = Vec::new();
        for k in 1..=count {
            for part in PARTS {
                let mut disk = before.clone();
                disk.process().plan_error(k, Planned { tag: 0, part });
                let error = create(&mut disk, &identity()).unwrap_err();
                disk.kill();
                if matches!(error, CreateError::NotDurable(_)) {
                    // The folder is deleted.
                    disk = Disk::new(Rules::Posix);
                }
                match create(&mut disk, &identity()) {
                    Ok(_) => {}
                    // The created record can be read. A start writes it again (rule K3).
                    Err(CreateError::Used { .. }) => {
                        already.push((k, part));
                        disk = open(disk, large()).into_files();
                    }
                    Err(other) => panic!("operation {k}, part {part}: {other:?}"),
                }
                for seed in 0..FAILURES {
                    let mut failed = disk.clone();
                    power_failure(&mut failed, seed);
                    let found = next_start(&failed);
                    assert_eq!(found, "starts", "operation {k}, part {part}, seed {seed}");
                }
            }
        }
        // Only the write of the created record, done in full, and its sync.
        let expected = [
            (count - 1, u64::MAX),
            (count, 0),
            (count, HALF),
            (count, u64::MAX),
        ];
        assert_eq!(already, expected);
    }
}

/// Raft 15.1: during creation, what is durable gives F1, then F4, then a log. So the simulator,
/// which starts to look behind creation, needs no exception for any of them.
#[test]
fn the_image_during_creation_is_f1_then_f4_then_a_log() {
    for k in 1..=9 {
        let mut disk = Disk::new(Rules::Posix);
        let done = Planned {
            tag: 0,
            part: u64::MAX,
        };
        disk.process().plan(k, done);
        let _ = create(&mut disk, &identity());
        let crashed = disk.process().crashed().map(|crashed| crashed.operation);
        assert_eq!(crashed, Some(k));
        disk.power_failure(&mut |_| 0);
        let expected = match k {
            1..=6 => "F1",
            7 | 8 => "F4",
            _ => "starts",
        };
        assert_eq!(next_start(&disk), expected, "after operation {k}");
    }
}

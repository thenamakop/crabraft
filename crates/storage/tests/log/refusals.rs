//! One test for each refusal F1 to F12 (Raft design 13.9 and 13.10). `refuses` compares all
//! bytes before and after, on the simulated disk and on real files.

use std::fs;
use std::path::Path;

use crabraft_core::{LogIndex, NodeId, Term};
use crabraft_storage::disk::{Disk, Rules};
use crabraft_storage::format::{Content, Header, SnapshotRef};
use crabraft_storage::{
    Cause, Files, LOCK, Planned, RealFiles, Refusal, SnapshotKind, StorageFailed, decide,
};

use crate::folders::{
    Folder, SNAPSHOT, SNAPSHOT_BYTES, decide_on_files, decide_unchanged, empty, entries, identity,
    on_files, outcome, reference, refuses, segment, starts, state,
};

const F1: &str = "no data in node. If the create command never reported success for this node, \
                  run it. If it ever did, this node's data is gone: don't create it again";
const UNFINISHED: &str = "creation didn't finish. If the create command never reported success, \
                          run it again. If it ever did, this node's data is gone: don't create \
                          it again";
const DAMAGED_START: &str = "the start of segment 1 is damaged or isn't a crabraft log. This \
                             node may have been used, so it can't be created again";

fn missing(id: u64) -> String {
    format!("segment {id} is missing or its header is damaged")
}

fn damaged(record: u64) -> String {
    format!("record {record} is damaged, but valid data follows it")
}

fn unknown(record: u64) -> String {
    format!("record {record} has a right checksum but an unknown type or content")
}

fn contradicts(record: u64, rule: &str) -> String {
    format!("record {record} doesn't follow from the records before it: {rule}")
}

#[test]
fn f1_no_folder() {
    let disk = decide_unchanged(&mut Disk::new(Rules::Posix));
    assert_eq!(outcome(&disk), "outcome: refused with F1");
    let folder = empty("f1_no_folder");
    let real = decide(&mut RealFiles::new(&folder), &identity()).map(|found| found.restored);
    assert_eq!(outcome(&real), "outcome: refused with F1");
    assert!(!folder.exists(), "outcome: bytes changed");
    assert_eq!(real.unwrap_err().first_line("node"), F1);
}

#[test]
fn f1_an_empty_folder() {
    refuses("f1_an_empty_folder", &Folder::default(), "F1", F1);
}

#[test]
fn f2_lock_was_deleted() {
    let mut folder = Folder::six();
    folder.files.remove(LOCK);
    let line = "LOCK is missing but the log is complete. Make sure that no process uses this \
                folder, then create an empty file named LOCK";
    let refusal = refuses("f2_lock_was_deleted", &folder, "F2", line);
    assert_eq!(refusal.last_good, Some((LogIndex(4), Some(Term(2)))));
}

#[test]
fn f2_a_damaged_log_gives_its_own_reason() {
    let mut folder = Folder::six();
    folder.files.remove(LOCK);
    folder.damage(1, Folder::new().len(1) + 8);
    refuses("f2_damaged", &folder, "F8", &damaged(3));
}

#[test]
fn f3_the_node_was_started_twice() {
    let mut folder = Folder::six();
    folder.rival = true;
    refuses("f3_twice", &folder, "F3", "another process is using node");
}

#[test]
fn f4_creation_did_not_finish() {
    let mut only_lock = Folder::default();
    only_lock.files.insert(LOCK.to_owned(), Vec::new());
    refuses("f4_only_lock", &only_lock, "F4", UNFINISHED);

    let new = Folder::new();
    for (test, junk) in [("f4_header", 0), ("f4_252", 50)] {
        let mut folder = new.clone();
        let file = folder.files.get_mut(&segment(1)).unwrap();
        file.truncate(202);
        file.extend(vec![0; junk]);
        refuses(test, &folder, "F4", UNFINISHED);
    }
}

#[test]
fn f4_the_start_is_damaged() {
    for (test, at) in [("f4_damaged_header", 60), ("f4_damaged_created", 230)] {
        let mut folder = Folder::six();
        folder.damage(1, at);
        refuses(test, &folder, "F4", DAMAGED_START);
    }
    // One byte more than a new log, and no valid created record.
    let mut longer = Folder::new();
    longer.damage(1, 230);
    longer.append(1, &[0]);
    refuses("f4_253", &longer, "F4", DAMAGED_START);
    // A file of another program.
    let mut foreign = Folder::new();
    foreign.files.insert(segment(1), vec![b'x'; 300]);
    refuses("f4_foreign", &foreign, "F4", DAMAGED_START);
}

/// A full log whose first header has other bytes, with a checksum that fits.
fn with_header(change: impl FnOnce(&mut [u8])) -> Folder {
    let mut folder = Folder::six();
    folder.reseal(1, 0, change);
    folder
}

#[test]
fn f5_another_version() {
    let folder = with_header(|record| record[58] = 2);
    let line = "segment-0000000000000001.wal has format crabraft 2, this program needs crabraft 1";
    refuses("f5_version", &folder, "F5", line);
}

#[test]
fn f5_another_magic_number() {
    let folder = with_header(|record| record[50] = b'x');
    let line = "segment-0000000000000001.wal has format xrabraft 1, this program needs crabraft 1";
    refuses("f5_magic", &folder, "F5", line);
}

#[test]
fn f6_a_folder_of_another_node() {
    // In a header, the cluster id is at 60, the node id at 68 and the second member at 85.
    for (test, offset, found) in [
        ("f6_cluster", 60, "node 2 of cluster 9 with members 1,2,3"),
        ("f6_node", 68, "node 9 of cluster 7 with members 1,2,3"),
        ("f6_members", 85, "node 2 of cluster 7 with members 1,9,3"),
    ] {
        let folder = with_header(|record| record[offset] = 9);
        let line = format!(
            "this folder belongs to {found}, but the configuration says node 2 of cluster 7 \
             with members 1,2,3"
        );
        refuses(test, &folder, "F6", &line);
    }
}

/// Records 1 to 6, the link 7, the header 8 and one record in segment 2.
fn linked() -> Folder {
    let mut folder = Folder::six();
    folder.roll(1);
    folder.put(2, state(2, Some(3)), &entries(&[(5, 2)]));
    folder
}

#[test]
fn f7_the_last_segment_is_missing() {
    let mut folder = linked();
    folder.files.remove(&segment(2));
    refuses("f7_last", &folder, "F7", &missing(2));
}

#[test]
fn f7_a_later_header_is_damaged() {
    let mut folder = linked();
    folder.damage(2, 60);
    refuses("f7_header", &folder, "F7", &missing(2));
}

#[test]
fn f7_a_renamed_segment() {
    let mut folder = linked();
    // Under the name of segment 2, but its header says 3.
    let other = Folder::six().header_numbered(3, 8);
    folder.files.insert(segment(2), other);
    refuses("f7_renamed", &folder, "F7", &missing(2));
}

#[test]
fn f7_a_foreign_file_behind_a_link() {
    let mut folder = linked();
    folder.files.insert(segment(2), b"another program".to_vec());
    refuses("f7_foreign", &folder, "F7", &missing(2));
}

#[test]
fn f7_the_first_header_above_1_is_damaged() {
    let mut folder = linked();
    folder.files.remove(&segment(1));
    folder.damage(2, 60);
    refuses("f7_first", &folder, "F7", &missing(2));
}

#[test]
fn f7_a_segment_in_the_middle_is_missing() {
    let mut folder = linked();
    folder.roll(2);
    folder.files.remove(&segment(2));
    refuses("f7_middle", &folder, "F7", &missing(2));
}

#[test]
fn f7_a_hole_that_no_snapshot_covers() {
    let mut folder = linked();
    folder.files.remove(&segment(1));
    refuses("f7_hole", &folder, "F7", &missing(1));
}

#[test]
fn f8_a_synced_record_is_damaged() {
    let mut folder = Folder::six();
    folder.damage(1, Folder::new().len(1) + 40);
    let refusal = refuses("f8_record", &folder, "F8", &damaged(3));
    assert_eq!(refusal.offset, Some(252));
    assert_eq!(refusal.last_good, Some((LogIndex(0), Some(Term(0)))));
}

#[test]
fn f8_a_link_is_damaged() {
    let mut folder = linked();
    let at = Folder::six().len(1);
    folder.damage(1, at + 40);
    refuses("f8_link", &folder, "F8", &damaged(7));
}

#[test]
fn f8_a_foreign_file_without_a_link() {
    let mut folder = Folder::six();
    folder.files.insert(segment(2), vec![b'x'; 203]);
    refuses("f8_foreign", &folder, "F8", &damaged(7));
}

#[test]
fn a_small_foreign_file_is_a_leftover() {
    let mut folder = Folder::six();
    folder.files.insert(segment(2), vec![b'x'; 202]);
    assert_eq!(starts(&folder), folder.restored());
}

/// Records 1 to 6 with another byte in record 3, or in record 6, and a checksum that fits.
fn with_byte(last: bool, offset: usize, value: u8) -> Folder {
    let mut folder = Folder::six();
    let mut before = Folder::new();
    let third = before.len(1);
    before.put(1, state(1, Some(1)), &entries(&[(1, 1), (2, 1)]));
    before.put(1, state(1, Some(1)), &entries(&[(3, 1)]));
    before.put(1, state(2, Some(3)), &entries(&[]));
    let at = if last { before.len(1) } else { third };
    folder.reseal(1, at, |record| record[offset] = value);
    folder
}

#[test]
fn f9_an_unknown_type() {
    refuses("f9_type", &with_byte(false, 32, 9), "F9", &unknown(3));
    refuses("f9_type_last", &with_byte(true, 32, 9), "F9", &unknown(6));
}

#[test]
fn f9_unknown_content() {
    refuses("f9_voted", &with_byte(false, 41, 2), "F9", &unknown(3));
    refuses("f9_voted_last", &with_byte(true, 41, 2), "F9", &unknown(6));
}

/// Records 1 to 6 and one more in segment 1, which contradicts them.
fn after_six(test: &str, hard_state: (u64, Option<u64>), content: &Content, rule: &str) {
    let mut folder = Folder::six();
    let bytes = folder.record(1, 7, state(hard_state.0, hard_state.1), content);
    folder.append(1, &bytes);
    refuses(test, &folder, "F10", &contradicts(7, rule));
}

const GAP: &str = "an entry leaves a gap after the last index";
const TERM_DOWN: &str = "an entry's term is below the term of the entry before it";
const TERM_ABOVE: &str = "an entry's term is above the record's term";
const RECORD_DOWN: &str = "the term goes down";
const VOTE: &str = "the vote changes or disappears within one term";
const HEADER: &str = "the header disagrees with the records before it";
const PLACE: &str = "a record of this type doesn't belong here";
const LINK: &str = "the link names another segment than the next one";
const ORDER: &str = "the entries don't have consecutive indexes";
const BELOW: &str = "an entry has index 0, or an index at or below the snapshot position";
const POSITION: &str = "a snapshot is above the last index, or below the snapshot position";

#[test]
fn f10_a_gap() {
    after_six("f10_gap", (2, Some(3)), &entries(&[(6, 2)]), GAP);
}

#[test]
fn f10_an_entry_term_goes_down() {
    after_six("f10_down", (2, Some(3)), &entries(&[(5, 1)]), TERM_DOWN);
}

#[test]
fn f10_an_entry_term_above_the_record() {
    after_six(
        "f10_entry_above",
        (2, Some(3)),
        &entries(&[(5, 3)]),
        TERM_ABOVE,
    );
}

#[test]
fn f10_a_record_term_goes_down() {
    after_six("f10_record", (1, Some(3)), &entries(&[]), RECORD_DOWN);
}

#[test]
fn f10_a_vote_changes() {
    after_six("f10_vote", (2, Some(1)), &entries(&[]), VOTE);
    after_six("f10_no_vote", (2, None), &entries(&[]), VOTE);
}

#[test]
fn f10_a_vote_after_none_is_allowed() {
    let mut folder = Folder::six();
    folder.put(1, state(3, None), &entries(&[]));
    folder.put(1, state(3, Some(1)), &entries(&[]));
    assert_eq!(starts(&folder), folder.restored());
}

#[test]
fn f10_a_header_disagrees() {
    /// The case, the term and vote of the header, and what else is changed in it.
    type Case = (&'static str, (u64, Option<u64>), fn(&mut Header));
    let cases: [Case; 6] = [
        ("term", (3, Some(3)), |_| {}),
        ("vote", (2, Some(1)), |_| {}),
        ("snapshot", (2, Some(3)), |header| {
            header.snapshot = Some(reference(1, 1));
        }),
        ("index", (2, Some(3)), |header| {
            header.last_index = LogIndex(5);
        }),
        ("last_term", (2, Some(3)), |header| {
            header.last_term = Term(1);
        }),
        ("identity", (2, Some(3)), |header| header.node = NodeId(1)),
    ];
    for (case, (term, vote), change) in cases {
        let mut folder = Folder::six();
        let hard_state = folder.hard_state();
        folder.put(1, hard_state, &Content::Link { next: 2 });
        let mut header = folder.header_content();
        change(&mut header);
        let bytes = folder.record(2, 8, state(term, vote), &Content::Header(header));
        folder.append(2, &bytes);
        let test = format!("f10_header_{case}");
        refuses(&test, &folder, "F10", &contradicts(8, HEADER));
    }
}

#[test]
fn f10_the_first_header_names_its_own_number() {
    // Only segment 3 is left. Its header has number 57, and says that the last entry is at 0
    // with term 5, but index 0 has term 0.
    let mut folder = Folder::default();
    folder.files.insert(LOCK.to_owned(), Vec::new());
    folder.number = 56;
    let mut header = folder.header_content();
    header.last_term = Term(5);
    folder.put(3, state(5, None), &Content::Header(header));
    refuses("f10_first_header", &folder, "F10", &contradicts(57, HEADER));
}

/// A link to nowhere, under a name that isn't ours, as some editors leave one behind.
#[cfg(unix)]
#[test]
fn a_dangling_link_of_another_name_does_not_matter() {
    let folder = Folder::six();
    let real = folder.real("dangling_link");
    std::os::unix::fs::symlink("nowhere", real.join(".#notes")).unwrap();
    let result = decide_on_files(&real, false);
    assert_eq!(outcome(&result), "outcome: started");
    assert_eq!(result.unwrap(), folder.restored());
}

#[test]
fn f10_a_record_in_a_wrong_place() {
    after_six("f10_created", (2, Some(3)), &Content::Created, PLACE);
    let header = Content::Header(Folder::six().header_content());
    after_six("f10_second_header", (2, Some(3)), &header, PLACE);
    after_six("f10_link", (2, Some(3)), &Content::Link { next: 3 }, LINK);
}

#[test]
fn f10_entries_out_of_order() {
    after_six(
        "f10_twice",
        (2, Some(3)),
        &entries(&[(5, 2), (5, 2)]),
        ORDER,
    );
    after_six("f10_back", (2, Some(3)), &entries(&[(5, 2), (4, 2)]), ORDER);
}

#[test]
fn f10_an_entry_below_the_snapshot() {
    after_six("f10_zero", (2, Some(3)), &entries(&[(0, 2)]), BELOW);
    let mut folder = Folder::six();
    folder.compact(1, 3, 1);
    let bytes = folder.record(1, 8, state(2, Some(3)), &entries(&[(3, 1)]));
    folder.append(1, &bytes);
    refuses("f10_below", &folder, "F10", &contradicts(8, BELOW));
}

fn compact(index: u64) -> Content {
    Content::Snapshot {
        kind: SnapshotKind::Compact,
        file: reference(index, 2),
    }
}

#[test]
fn f10_an_impossible_snapshot_position() {
    after_six("f10_far", (2, Some(3)), &compact(10), POSITION);
    let mut folder = Folder::six();
    folder.compact(1, 3, 1);
    let bytes = folder.record(1, 8, state(2, Some(3)), &compact(2));
    folder.append(1, &bytes);
    refuses(
        "f10_back_snapshot",
        &folder,
        "F10",
        &contradicts(8, POSITION),
    );
}

/// A log whose compact record refers to the snapshot file.
fn compacted() -> Folder {
    let mut folder = Folder::six();
    folder.compact(1, 3, 1);
    folder
}

const NO_SNAPSHOT: &str = "snapshot 1 is missing or damaged";

#[test]
fn f11_no_snapshot_file() {
    assert_eq!(starts(&compacted()), compacted().restored());
    let mut folder = compacted();
    folder.files.remove(SNAPSHOT);
    refuses("f11_none", &folder, "F11", NO_SNAPSHOT);
}

#[test]
fn f11_another_length() {
    let mut folder = compacted();
    folder.files.get_mut(SNAPSHOT).unwrap().push(0);
    refuses("f11_length", &folder, "F11", NO_SNAPSHOT);
}

#[test]
fn f11_another_checksum() {
    let mut folder = compacted();
    folder.files.get_mut(SNAPSHOT).unwrap()[0] ^= 1;
    refuses("f11_checksum", &folder, "F11", NO_SNAPSHOT);
}

/// A real folder that a test prepared: the start is refused with F12, and no byte changes.
fn unreadable(folder: &Path, file: &str) {
    let result = decide_on_files(folder, false);
    assert_eq!(outcome(&result), "outcome: refused with F12");
    let refusal = result.unwrap_err();
    assert_eq!(refusal.file, file);
    let line = refusal.first_line("node");
    assert!(line.starts_with("reading "), "{line}");
}

#[test]
fn f12_a_segment_cannot_be_read() {
    let folder = Folder::six().real("f12_segment");
    fs::remove_file(folder.join(segment(1))).unwrap();
    fs::create_dir(folder.join(segment(1))).unwrap();
    unreadable(&folder, &segment(1));
}

#[test]
fn f12_the_folder_cannot_be_listed() {
    let folder = empty("f12_folder");
    fs::write(&folder, b"a file").unwrap();
    // Linux already fails at the lock, Windows at the list.
    let file = if cfg!(windows) { "" } else { LOCK };
    unreadable(&folder, file);
    assert_eq!(on_files(&folder).len(), 1);
}

#[test]
fn f12_the_lock_cannot_be_opened() {
    let folder = Folder::six().real("f12_lock");
    fs::remove_file(folder.join(LOCK)).unwrap();
    fs::create_dir(folder.join(LOCK)).unwrap();
    unreadable(&folder, LOCK);
}

#[test]
fn f12_nothing_can_be_read() {
    let mut disk = Folder::six().disk();
    disk.process().plan(1, Planned { tag: 0, part: 0 });
    assert!(disk.sync(LOCK).is_err());
    let result = decide(&mut disk, &identity()).map(|found| found.restored);
    assert_eq!(outcome(&result), "outcome: refused with F12");
}

#[test]
fn the_exit_codes_tell_refused_from_failed() {
    let refusal: Refusal = decide_unchanged(&mut Disk::new(Rules::Posix)).unwrap_err();
    let failed = StorageFailed {
        file: segment(1),
        cause: Cause::DoesNotFit,
    };
    assert_eq!((refusal.exit_code(), failed.exit_code()), (20, 21));
}

#[test]
fn a_report_has_every_part() {
    let mut folder = Folder::six();
    let at = Folder::new().len(1);
    folder.damage(1, at + 40);
    let refusal = decide_unchanged(&mut folder.disk()).unwrap_err();
    // The checksum that is stored at the damaged record, and the start of the one behind it.
    let stored = &folder.files[&segment(1)][at + 4..at + 8];
    let stored = u32::from_le_bytes(stored.try_into().unwrap());
    let third = Folder::new().record(1, 3, state(1, Some(1)), &entries(&[(1, 1), (2, 1)]));
    let behind = at + third.len();
    let expected = format!(
        "record 3 is damaged, but valid data follows it\n\
         reason: F8\n\
         file: node/segment-0000000000000001.wal\n\
         byte offset: 252\n\
         record number: 3\n\
         expected: a checksum that fits\n\
         found: checksum {stored}; record 4 is valid at offset {behind}\n\
         last good index and term: 0 0\n\
         why the node doesn't go on: it may have promised something that it can no longer prove\n\
         next steps: keep the folder; check that a majority of the cluster runs; never start this \
         node id with an empty or copied folder\n"
    );
    assert_eq!(refusal.report("node"), expected);
}

#[test]
fn f11_only_the_length_differs() {
    let mut folder = Folder::six();
    let longer = SnapshotRef {
        len: reference(3, 1).len + 1,
        ..reference(3, 1)
    };
    let content = Content::Snapshot {
        kind: SnapshotKind::Compact,
        file: longer,
    };
    folder.put(1, folder.hard_state(), &content);
    folder
        .files
        .insert(SNAPSHOT.to_owned(), SNAPSHOT_BYTES.to_vec());
    refuses("f11_only_length", &folder, "F11", NO_SNAPSHOT);
}

/// Records 1 to 6, and these bytes as segment 2 without a link to it.
fn leftover_of(content: &Content, number: u64) -> Folder {
    let mut folder = Folder::six();
    let bytes = folder.record(2, number, folder.hard_state(), content);
    folder.files.insert(segment(2), bytes);
    folder
}

#[test]
fn f9_a_leftover_header_of_another_format() {
    let header = Content::Header(Folder::six().header_content());
    let mut folder = leftover_of(&header, 8);
    folder.reseal(2, 0, |record| record[58] = 2);
    refuses("f9_leftover", &folder, "F9", &unknown(8));
}

#[test]
fn f10_a_leftover_that_is_no_header() {
    let folder = leftover_of(&Content::Link { next: 3 }, 7);
    refuses("f10_leftover", &folder, "F10", &contradicts(7, PLACE));
}

#[test]
fn f9_a_later_header_of_another_format() {
    let mut folder = Folder::six();
    folder.roll(1);
    folder.reseal(2, 0, |record| record[58] = 2);
    refuses("f9_later_header", &folder, "F9", &unknown(8));
}

const COMPACT_TERM: &str = "a compact record gives another term than the log has at its index";
const SNAPSHOT_TERM: &str = "the term of a snapshot is above the term of its record, or below the \
                             term of the snapshot before it";
const ITSELF: &str = "the header contradicts itself";

fn install(index: u64, term: u64) -> Content {
    Content::Snapshot {
        kind: SnapshotKind::Install,
        file: reference(index, term),
    }
}

/// Only a compact record is compared with our log: an installed snapshot replaces it.
#[test]
fn an_installed_snapshot_may_have_another_term_than_our_entry() {
    // Our entry 3 has term 1, the snapshot at index 3 has term 2.
    let with = |content: &Content| {
        let mut folder = Folder::six();
        folder.put(1, state(2, Some(3)), content);
        folder
            .files
            .insert(SNAPSHOT.to_owned(), SNAPSHOT_BYTES.to_vec());
        folder
    };
    let folder = with(&install(3, 2));
    let restored = starts(&folder);
    assert_eq!(restored, folder.restored());
    assert_eq!(restored.snapshot.term, Term(2));
    assert_eq!(restored.entries, []);
    let line = contradicts(7, COMPACT_TERM);
    refuses("f10_not_installed", &with(&compact(3)), "F10", &line);
}

#[test]
fn f10_a_compact_record_with_another_term() {
    let mut folder = Folder::new();
    folder.put(1, state(2, Some(1)), &entries(&[(1, 1), (2, 1)]));
    folder.compact(1, 2, 2);
    refuses("f10_compact", &folder, "F10", &contradicts(4, COMPACT_TERM));
}

#[test]
fn f10_a_snapshot_term_above_the_record() {
    let mut folder = Folder::new();
    folder.put(1, state(2, None), &install(5, 3));
    folder
        .files
        .insert(SNAPSHOT.to_owned(), SNAPSHOT_BYTES.to_vec());
    refuses(
        "f10_snapshot_above",
        &folder,
        "F10",
        &contradicts(3, SNAPSHOT_TERM),
    );
}

#[test]
fn f10_a_snapshot_term_that_goes_down() {
    let mut folder = Folder::new();
    folder.put(1, state(3, None), &install(2, 2));
    folder.put(1, state(3, None), &install(5, 1));
    folder
        .files
        .insert(SNAPSHOT.to_owned(), SNAPSHOT_BYTES.to_vec());
    refuses("f10_lower", &folder, "F10", &contradicts(4, SNAPSHOT_TERM));
}

/// Only segment 3 is left, and its header, number 57, has these values. An entry that replaces
/// what is in front of the last index may follow.
fn first_header(
    test: &str,
    term: u64,
    snapshot: (u64, u64),
    last: (u64, u64),
    then: Option<(u64, u64)>,
) {
    let mut folder = Folder::default();
    folder.files.insert(LOCK.to_owned(), Vec::new());
    folder
        .files
        .insert(SNAPSHOT.to_owned(), SNAPSHOT_BYTES.to_vec());
    folder.number = 56;
    let mut header = folder.header_content();
    header.snapshot = Some(reference(snapshot.0, snapshot.1));
    header.last_index = LogIndex(last.0);
    header.last_term = Term(last.1);
    folder.put(3, state(term, None), &Content::Header(header));
    if let Some(entry) = then {
        folder.put(3, state(term, None), &entries(&[entry]));
    }
    refuses(test, &folder, "F10", &contradicts(57, ITSELF));
}

#[test]
fn f10_a_header_with_its_snapshot_above_the_last_index() {
    first_header("f10_self_index", 2, (10, 2), (5, 2), None);
}

#[test]
fn f10_a_header_with_its_snapshot_term_above_the_last_term() {
    first_header("f10_self_snapshot_term", 3, (10, 3), (12, 2), Some((11, 3)));
}

#[test]
fn f10_a_header_with_its_last_term_above_its_term() {
    first_header("f10_self_last_term", 1, (10, 2), (10, 2), None);
}

#[test]
fn f4_a_segment_with_the_id_0_is_none() {
    let mut folder = Folder::default();
    folder.files.insert(LOCK.to_owned(), Vec::new());
    folder.files.insert(segment(0), Vec::new());
    refuses("f4_id_0", &folder, "F4", DAMAGED_START);
}

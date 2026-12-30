//! The table of the end of a segment (Raft design 13.6, point 5), and the examples of the
//! design.

use crabraft_core::{LogIndex, Restored, SnapshotMeta, Term};
use crabraft_storage::format::{Content, frame};
use crabraft_storage::{LOCK, SnapshotKind};

use crate::folders::{
    Folder, SNAPSHOT, SNAPSHOT_BYTES, command, entries, entry, reference, refuses, segment, starts,
    state,
};

/// Segment 2 with these bytes behind records 1 to 6 of segment 1.
fn with_next(next: Vec<u8>) -> Folder {
    let mut folder = Folder::six();
    folder.files.insert(segment(2), next);
    folder
}

/// The header of segment 2 with this number. The last one in segment 1 is 6.
fn header(number: u64) -> Vec<u8> {
    Folder::six().header_numbered(2, number)
}

fn torn_header() -> Vec<u8> {
    header(8)[..100].to_vec()
}

#[test]
fn row_1_an_interrupted_rollover_starts() {
    let whole = Folder::six().restored();
    let mut changed = header(8);
    changed[60] ^= 1;
    for (case, next) in [
        ("empty", Vec::new()),
        ("torn", torn_header()),
        ("one byte changed", changed),
        ("2 higher", header(8)),
        ("1 higher", header(7)),
        ("3 lower", header(3)),
    ] {
        assert_eq!(starts(&with_next(next)), whole, "{case}");
    }
}

fn damaged(record: u64) -> String {
    format!("record {record} is damaged, but valid data follows it")
}

#[test]
fn row_2_a_number_that_is_too_high_is_refused() {
    for number in [9, 10] {
        let test = format!("row_2_{number}");
        let refusal = refuses(&test, &with_next(header(number)), "F8", &damaged(7));
        assert_eq!(refusal.found, format!("a header with number {number}"));
    }
}

#[test]
fn row_3_a_missing_link_is_refused() {
    for number in [8, 9, 3] {
        // Longer than a header.
        let mut longer = header(number);
        longer.push(0);
        let test = format!("row_3_long_{number}");
        refuses(&test, &with_next(longer), "F8", &damaged(7));
        // Not the highest segment.
        let mut folder = with_next(header(number));
        folder.files.insert(segment(3), Vec::new());
        let test = format!("row_3_two_{number}");
        refuses(&test, &folder, "F8", &damaged(7));
    }
}

#[test]
fn row_4_a_link_leads_to_the_next_segment() {
    let mut folder = Folder::six();
    folder.roll(1);
    folder.put(2, state(2, Some(3)), &entries(&[(5, 2)]));
    assert_eq!(starts(&folder), folder.restored());
    assert_eq!(folder.restored().entries.len(), 5);
}

#[test]
fn row_5_a_link_to_nothing_is_refused() {
    let line = "segment 2 is missing or its header is damaged";
    let mut linked = Folder::six();
    let hard_state = linked.hard_state();
    linked.put(1, hard_state, &Content::Link { next: 2 });
    refuses("row_5_missing", &linked, "F7", line);
    // The link has number 7, so the header needs 8.
    for (case, next) in [
        ("empty", Vec::new()),
        ("torn", linked.header_numbered(2, 8)[..100].to_vec()),
        ("2_higher", linked.header_numbered(2, 10)),
        ("3_higher", linked.header_numbered(2, 11)),
        ("lower", linked.header_numbered(2, 5)),
    ] {
        let mut folder = linked.clone();
        folder.files.insert(segment(2), next);
        refuses(&format!("row_5_{case}"), &folder, "F7", line);
        // Also with records behind the header.
        folder.put(2, state(2, Some(3)), &entries(&[(5, 2)]));
        refuses(&format!("row_5_{case}_more"), &folder, "F7", line);
    }
}

#[test]
fn bytes_behind_a_link_are_ignored() {
    let mut folder = Folder::six();
    folder.roll(1);
    let whole = folder.restored();
    // What is left of an old tail, with a record that would count if it were searched.
    folder.append(1, &[7; 100]);
    let behind = folder.record(1, 50, state(2, Some(3)), &entries(&[(5, 2)]));
    folder.append(1, &behind);
    folder.append(1, &[7; 100]);
    assert_eq!(starts(&folder), whole);
}

#[test]
fn damage_in_k_with_a_torn_next_segment() {
    let mut folder = with_next(torn_header());
    // Where record 4 starts: behind the new log and one record with two entries.
    let new = Folder::new();
    let third = new.record(1, 3, state(1, Some(1)), &entries(&[(1, 1), (2, 1)]));
    folder.damage(1, new.len(1) + third.len() + 20);
    refuses("damage_in_k", &folder, "F8", &damaged(4));
}

#[test]
fn the_example_of_13_5() {
    let mut folder = Folder::new();
    let (a, b) = (1, 2);
    folder.put(1, state(1, Some(a)), &entries(&[(1, 1), (2, 1), (3, 1)]));
    folder.put(1, state(2, Some(b)), &entries(&[(4, 2), (5, 2)]));
    let before = folder.restored();
    let mut whole = folder.clone();
    let at = whole.put(1, state(3, None), &entries(&[(4, 3), (5, 3)]));
    let after = starts(&whole);
    assert_eq!((after.term, after.vote), (Term(3), None));
    let expected = [(1, 1), (2, 1), (3, 1), (4, 3), (5, 3)];
    assert_eq!(after.entries, expected.map(|(i, t)| entry(i, t)));
    // Record 5 torn: term 2, the vote for B and the old entries are back.
    let mut torn = whole.clone();
    torn.files.get_mut(&segment(1)).unwrap().truncate(at + 20);
    assert_eq!(starts(&torn), before);
    // Record 5 split, and only its first part.
    folder.put(1, state(3, None), &entries(&[(4, 3)]));
    assert_eq!(starts(&folder).entries, after.entries[..4]);
}

/// Segment 2 holds a header and one record, and segment 1 is deleted. The next record is torn,
/// and what was lost of it shows what `lost` gives for the old segment and the offset. Gives
/// the torn folder and the one before the torn record.
fn torn_behind_a_deleted_segment(lost: impl Fn(&[u8], usize) -> u8) -> (Folder, Folder) {
    let mut folder = Folder::new();
    for index in 1..=15 {
        folder.put(1, state(1, Some(1)), &entries(&[(index, 1)]));
    }
    folder.compact(1, 15, 1);
    folder.roll(1);
    let old = folder.files.remove(&segment(1)).unwrap();
    folder.put(2, state(1, Some(1)), &entries(&[(16, 1)]));
    let whole = folder.clone();

    let at = folder.len(2);
    let next = Content::Entries(vec![command(17, 1, vec![1; 400])]);
    let mut record = folder.record(2, folder.number + 1, state(1, Some(1)), &next);
    for (offset, byte) in record.iter_mut().enumerate().skip(60) {
        *byte = lost(&old, at + offset);
    }
    folder.append(2, &record);
    (folder, whole)
}

#[test]
fn a_torn_record_that_shows_an_old_block() {
    let (torn, whole) = torn_behind_a_deleted_segment(|old, at| old.get(at).copied().unwrap_or(0));
    // The premise: one whole record of the old segment stands in the lost part.
    let file = &torn.files[&segment(2)];
    let lost = whole.len(2) + 60..file.len();
    let shows_one = lost
        .into_iter()
        .any(|at| frame(file, at as u64, 1, None).is_ok());
    assert!(shows_one);
    assert_eq!(starts(&torn), whole.restored());
    let (zeros, whole) = torn_behind_a_deleted_segment(|_, _| 0);
    assert_eq!(starts(&zeros), whole.restored());
}

#[test]
fn a_torn_record_that_carries_a_copy_of_a_record() {
    let mut folder = Folder::six();
    let whole = folder.restored();
    // A command whose bytes are a record of this segment, with filler behind it. The last byte
    // of the torn record is lost.
    let mut copy = folder.record(1, 3, state(1, Some(1)), &entries(&[(1, 1)]));
    copy.extend([0; 8]);
    let next = Content::Entries(vec![command(5, 2, copy)]);
    let mut record = folder.record(1, 7, state(2, Some(3)), &next);
    record.pop();
    folder.append(1, &record);
    assert_eq!(starts(&folder), whole);
}

#[test]
fn the_example_of_13_6_starts() {
    let mut folder = Folder::default();
    folder.files.insert("LOCK".to_owned(), Vec::new());
    folder.number = 20;
    let mut header = folder.header_content();
    header.last_index = LogIndex(3);
    header.last_term = Term(2);
    folder.put(2, state(3, None), &Content::Header(header));
    folder.put(2, state(3, None), &entries(&[(3, 1), (4, 3)]));
    let compact = Content::Snapshot {
        kind: SnapshotKind::Compact,
        file: reference(4, 3),
    };
    folder.put(2, state(3, None), &compact);
    folder
        .files
        .insert(SNAPSHOT.to_owned(), SNAPSHOT_BYTES.to_vec());
    let restored = starts(&folder);
    let snapshot = SnapshotMeta {
        index: LogIndex(4),
        term: Term(3),
    };
    assert_eq!(
        (restored.snapshot, restored.entries),
        (snapshot, Vec::new())
    );
}

/// Only segment 3 is left. Its header says that the entries up to `last` were stored before.
fn above_a_deletion(term: u64, last: (u64, u64)) -> Folder {
    let mut folder = Folder::default();
    folder.files.insert(LOCK.to_owned(), Vec::new());
    folder.number = 56;
    let mut header = folder.header_content();
    header.last_index = LogIndex(last.0);
    header.last_term = Term(last.1);
    folder.put(3, state(term, None), &Content::Header(header));
    folder
}

fn restored(term: u64, snapshot: (u64, u64), entries: Vec<crabraft_core::Entry>) -> Restored {
    Restored {
        term: Term(term),
        vote: None,
        snapshot: SnapshotMeta {
            index: LogIndex(snapshot.0),
            term: Term(snapshot.1),
        },
        entries,
    }
}

#[test]
fn a_replaced_entry_takes_the_old_term_with_it() {
    // Entry 5 had term 3. It is replaced twice, the second time with a term below that.
    let mut folder = above_a_deletion(3, (5, 3));
    folder.put(3, state(4, None), &entries(&[(5, 4)]));
    folder.put(3, state(4, None), &entries(&[(5, 2)]));
    folder.compact(3, 4, 2);
    assert_eq!(starts(&folder), restored(4, (4, 2), vec![entry(5, 2)]));
}

#[test]
fn an_installed_snapshot_covers_a_hole_that_ends_above_it() {
    let mut folder = above_a_deletion(3, (10, 3));
    let content = Content::Snapshot {
        kind: SnapshotKind::Install,
        file: reference(5, 2),
    };
    folder.put(3, state(3, None), &content);
    folder
        .files
        .insert(SNAPSHOT.to_owned(), SNAPSHOT_BYTES.to_vec());
    assert_eq!(starts(&folder), restored(3, (5, 2), Vec::new()));
}

#[test]
fn a_compact_record_inside_a_hole_is_not_compared() {
    // The term of entry 2 isn't known, whatever the record says is taken.
    let mut folder = above_a_deletion(3, (3, 2));
    folder.compact(3, 2, 1);
    folder.put(3, state(3, None), &entries(&[(3, 2)]));
    assert_eq!(starts(&folder), restored(3, (2, 1), vec![entry(3, 2)]));
}

#[test]
fn only_the_names_that_a_node_writes_are_segments() {
    let mut folder = Folder::six();
    folder
        .files
        .insert("segment-000000000000000A.wal".to_owned(), Vec::new());
    assert_eq!(starts(&folder), Folder::six().restored());
}

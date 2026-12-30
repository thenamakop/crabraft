//! Damage in every record (Raft design 14 and 16.3, rule K5), and random damage.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::fs;
use std::path::Path;

use crabraft_core::Restored;
use crabraft_storage::format::{Content, content, frame};
use crabraft_storage::{Refusal, recover};
use proptest::collection::vec;
use proptest::prelude::*;
use proptest::test_runner::{Config as RunnerConfig, RngAlgorithm, TestRng, TestRunner};

use crate::folders::{Folder, agrees_with_creation, entries, identity, on_disk, segment, state};

/// A log, and the numbers of its records that a sync has covered.
struct State {
    name: &'static str,
    folder: Folder,
    synced: Vec<u64>,
}

/// The five states of K5, and the one with an old header in the next segment.
fn states() -> Vec<State> {
    let six = Folder::six;
    let with_next = |next: Vec<u8>| {
        let mut folder = six();
        folder.files.insert(segment(2), next);
        folder
    };
    let mut link_header = six();
    link_header.roll(1);
    let mut link_used = link_header.clone();
    link_used.put(2, state(2, Some(3)), &entries(&[(5, 2)]));
    link_used.put(2, state(2, Some(3)), &entries(&[(6, 2)]));
    // A header that was written when record 3 was the last one.
    let mut three = Folder::new();
    three.put(1, state(1, Some(1)), &entries(&[(1, 1), (2, 1)]));
    let old = three.header_numbered(2, 5);
    let torn = six().header_numbered(2, 8)[..100].to_vec();
    let state = |name, folder, synced: &[u64]| State {
        name,
        folder,
        synced: synced.to_vec(),
    };
    vec![
        state("one-segment", six(), &[1, 2, 3, 4, 5, 6]),
        state(
            "leftover-valid",
            with_next(six().header_numbered(2, 8)),
            &[1, 2, 3, 4, 5, 6, 8],
        ),
        state("leftover-torn", with_next(torn), &[1, 2, 3, 4, 5, 6]),
        state("link-header", link_header, &[1, 2, 3, 4, 5, 6, 7, 8]),
        state("link-used", link_used, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
        state("leftover-old", with_next(old), &[1, 2, 3, 4, 5, 6]),
    ]
}

/// Where a record is.
#[derive(Clone, Copy)]
struct At {
    segment: u64,
    start: usize,
    len: usize,
    kind: &'static str,
}

/// Every whole record of the folder with its number, those of segment 1 first. A number can
/// stand twice: an old header in segment 2 has one that segment 1 uses too.
fn records(folder: &Folder) -> Vec<(u64, At)> {
    let mut found = Vec::new();
    for id in 1..=2 {
        let Some(file) = folder.files.get(&segment(id)) else {
            continue;
        };
        let mut start = 0;
        while let Ok(record) = frame(file, start as u64, id, None) {
            let kind = match content(&record).unwrap().1 {
                Content::Header(_) => "header",
                Content::Created => "created",
                Content::Entries(_) => "entries",
                Content::Link { .. } => "link",
                Content::Snapshot { .. } => "snapshot",
            };
            let len = usize::try_from(record.len).unwrap();
            let at = At {
                segment: id,
                start,
                len,
                kind,
            };
            found.push((record.sequence, at));
            start += len;
        }
    }
    found
}

/// What a start gave, compared with the undamaged log: `same`, `without n` (the state before
/// record n), `other state`, or the reason of a refusal.
fn word(folder: &Folder, result: &Result<Restored, Refusal>) -> String {
    let restored = match result {
        Ok(restored) => restored,
        Err(refusal) => return refusal.reason.code().to_owned(),
    };
    if *restored == folder.restored() {
        return "same".to_owned();
    }
    let cut = (1..=folder.count())
        .rev()
        .find(|&number| folder.restored_after(number - 1) == *restored);
    cut.map_or_else(
        || "other state".to_owned(),
        |number| format!("without {number}"),
    )
}

fn decided(folder: &Folder) -> Result<Restored, Refusal> {
    let disk = folder.disk();
    let result = recover(&disk, &identity()).map(|found| found.restored);
    if let Err(refusal) = &result {
        agrees_with_creation(&disk, refusal);
    }
    result
}

/// What the design demands for the damage of record `number` (13.6, derived by hand).
fn demanded(state: &str, number: u64) -> &'static str {
    match (state, number) {
        (_, 1 | 2) => "F4",
        ("one-segment" | "leftover-torn" | "leftover-old", 6) => "without 6",
        ("link-used", 10) => "without 10",
        ("link-header" | "link-used", 8) => "F7",
        ("link-header", 7) | ("leftover-valid", 8) => "same",
        _ => "F8",
    }
}

#[test]
fn every_byte_of_every_synced_record() {
    let mut lines = String::new();
    let mut wrong = Vec::new();
    for State {
        name,
        folder,
        synced,
    } in states()
    {
        let records = records(&folder);
        for number in synced {
            let (_, at) = *records.iter().find(|(n, _)| *n == number).unwrap();
            let mut results = BTreeSet::new();
            for offset in at.start..at.start + at.len {
                for change in [0x01, 0x80, 0xFF] {
                    let mut damaged = folder.clone();
                    damaged.files.get_mut(&segment(at.segment)).unwrap()[offset] ^= change;
                    results.insert(word(&folder, &decided(&damaged)));
                }
            }
            let results: Vec<String> = results.into_iter().collect();
            writeln!(
                lines,
                "{name}\t{number}\t{}\t{}",
                at.kind,
                results.join("\t")
            )
            .unwrap();
            let expected = demanded(name, number);
            if results != [expected] {
                wrong.push(format!("{name} {number}: {results:?}, demanded {expected}"));
            }
        }
    }
    // Written before anything is compared, so a wrong result is in it too.
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join("damage.txt");
    fs::write(path, lines).unwrap();
    assert_eq!(wrong, Vec::<String>::new());
}

/// One change of the files. Numbers are taken modulo what there is.
#[derive(Clone, Debug)]
enum Change {
    Cut(usize, usize),
    Replace(usize, usize, Vec<u8>),
    Flip(usize, usize, u8),
    Copy(usize, usize),
}

fn change() -> impl Strategy<Value = Change> {
    let number = any::<usize>;
    prop_oneof![
        (number(), number()).prop_map(|(file, len)| Change::Cut(file, len)),
        (number(), number(), vec(any::<u8>(), 1..40))
            .prop_map(|(file, at, bytes)| Change::Replace(file, at, bytes)),
        (number(), number(), 0..8u8).prop_map(|(file, at, bit)| Change::Flip(file, at, bit)),
        (number(), number()).prop_map(|(from, to)| Change::Copy(from, to)),
    ]
}

/// Applies a change and gives the file and the offset where it wrote, if it wrote.
fn apply(folder: &mut Folder, change: &Change) -> Option<(u64, usize)> {
    let ids: Vec<u64> = (1..=2)
        .filter(|&id| folder.files.contains_key(&segment(id)))
        .collect();
    let id = |n: usize| ids[n % ids.len()];
    match change {
        Change::Cut(file, len) => {
            let bytes = folder.files.get_mut(&segment(id(*file))).unwrap();
            bytes.truncate(len % (bytes.len() + 1));
            None
        }
        Change::Replace(file, at, new) => {
            let bytes = folder.files.get_mut(&segment(id(*file))).unwrap();
            let at = at % bytes.len().max(1);
            for (byte, new) in bytes.iter_mut().skip(at).zip(new) {
                *byte = *new;
            }
            Some((id(*file), at))
        }
        Change::Flip(file, at, bit) => {
            let bytes = folder.files.get_mut(&segment(id(*file))).unwrap();
            let at = at % bytes.len().max(1);
            *bytes.get_mut(at)? ^= 1 << bit;
            Some((id(*file), at))
        }
        Change::Copy(from, to) => {
            let bytes = folder.files[&segment(id(*from))].clone();
            folder.files.insert(segment(id(*to)), bytes);
            None
        }
    }
}

/// Makes the checksum of the record that started around `at` fit again, if the file still holds
/// a record of the length that it now says.
fn repair(folder: &mut Folder, records: &[(u64, At)], (id, at): (u64, usize)) -> bool {
    let touched = records
        .iter()
        .map(|(_, record)| record)
        .find(|r| r.segment == id && (r.start..r.start + r.len).contains(&at));
    let Some(record) = touched else {
        return false;
    };
    let file = &folder.files[&segment(id)];
    let Some(length) = file.get(record.start..record.start + 4) else {
        return false;
    };
    let length = u32::from_le_bytes(length.try_into().unwrap()) as usize;
    if length < 8 || record.start + length > file.len() {
        return false;
    }
    folder.reseal(id, record.start, |_| {});
    true
}

type Counts = BTreeMap<String, u64>;

fn run(
    base: &State,
    changes: &[Change],
    repaired: bool,
    counts: &RefCell<Counts>,
) -> Result<(), TestCaseError> {
    let count = |name: &str| *counts.borrow_mut().entry(name.to_owned()).or_insert(0) += 1;
    let records = records(&base.folder);
    let mut folder = base.folder.clone();
    let mut fitted = false;
    for change in changes {
        if let Some(touched) = apply(&mut folder, change)
            && repaired
        {
            fitted |= repair(&mut folder, &records, touched);
        }
    }
    count("cases");
    if fitted {
        count("repaired");
    }

    let disk = folder.disk();
    let before = on_disk(&disk);
    let result = recover(&disk, &identity()).map(|found| found.restored);
    prop_assert_eq!(on_disk(&disk), before, "bytes changed");
    if let Err(refusal) = &result {
        agrees_with_creation(&disk, refusal);
    }
    match result {
        Ok(restored) => {
            count("started");
            // Without a repaired checksum, damage can only cut records off.
            if !fitted {
                let known = (0..=base.folder.count())
                    .any(|number| base.folder.restored_after(number) == restored);
                prop_assert!(known, "an unknown state: {:?}", restored);
            }
        }
        Err(refusal) => {
            count("refused");
            count(refusal.reason.code());
        }
    }
    Ok(())
}

#[test]
fn any_damage_is_a_known_state_or_a_refusal() {
    let config = RunnerConfig {
        cases: 10_000,
        failure_persistence: None,
        ..RunnerConfig::default()
    };
    let rng = TestRng::from_seed(RngAlgorithm::ChaCha, &[7; 32]);
    let mut runner = TestRunner::new_with_rng(config, rng);
    let counts = RefCell::new(Counts::new());
    let bases = states();
    let case = (0..bases.len(), vec(change(), 1..4), any::<bool>());
    runner
        .run(&case, |(base, changes, repaired)| {
            run(&bases[base], &changes, repaired, &counts)
        })
        .unwrap();
    let counts = counts.into_inner();
    println!("{counts:?}");
    for name in ["started", "refused", "repaired"] {
        assert!(counts.contains_key(name), "{name}: {counts:?}");
    }
}

//! Folders built byte by byte, on the simulated disk and on real files.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crabraft_core::{Entry, HardState, LogIndex, NodeId, Payload, Restored, SnapshotMeta, Term};
use crabraft_storage::disk::{Disk, Rules};
use crabraft_storage::format::{Content, Header, Place, SnapshotRef, encode};
use crabraft_storage::{
    Body, CreateError, Files, Identity, LOCK, Planned, RealFiles, Record, Refusal, SnapshotKind,
    create, decide, replay,
};

pub fn identity() -> Identity {
    Identity {
        cluster: 7,
        node: NodeId(2),
        members: vec![NodeId(1), NodeId(2), NodeId(3)],
    }
}

pub fn state(term: u64, vote: Option<u64>) -> HardState {
    HardState {
        term: Term(term),
        vote: vote.map(NodeId),
    }
}

pub fn entry(index: u64, term: u64) -> Entry {
    Entry {
        index: LogIndex(index),
        term: Term(term),
        payload: Payload::Noop,
    }
}

pub fn command(index: u64, term: u64, bytes: Vec<u8>) -> Entry {
    Entry {
        payload: Payload::Command(bytes),
        ..entry(index, term)
    }
}

/// The content of a record with these entries, given as (index, term).
pub fn entries(list: &[(u64, u64)]) -> Content {
    Content::Entries(
        list.iter()
            .map(|&(index, term)| entry(index, term))
            .collect(),
    )
}

pub fn segment(id: u64) -> String {
    format!("segment-{id:016x}.wal")
}

pub const SNAPSHOT_BYTES: &[u8] = b"a snapshot";

/// A reference to the snapshot file number 1 with [`SNAPSHOT_BYTES`].
pub fn reference(index: u64, term: u64) -> SnapshotRef {
    SnapshotRef {
        index: LogIndex(index),
        term: Term(term),
        file: 1,
        len: SNAPSHOT_BYTES.len() as u64,
        checksum: crc32c::crc32c(SNAPSHOT_BYTES),
    }
}

pub const SNAPSHOT: &str = "snapshot-0000000000000001.snap";

/// A node folder. It writes records as the log would, and keeps the number and the state.
#[derive(Clone, Debug, Default)]
pub struct Folder {
    pub files: BTreeMap<String, Vec<u8>>,
    /// Another user holds the lock.
    pub rival: bool,
    /// The number of the last record that was added.
    pub number: u64,
    records: Vec<Record>,
    snapshot: Option<SnapshotRef>,
}

impl Folder {
    /// A new node: `LOCK`, and segment 1 with its header and the created record.
    pub fn new() -> Self {
        let mut folder = Self::default();
        folder.files.insert(LOCK.to_owned(), Vec::new());
        folder.header(1);
        folder.put(1, state(0, None), &Content::Created);
        folder
    }

    /// The records 1 to 6 of the damage test: entries 1:1 and 2:1, then 3:1, then term 2 with a
    /// vote, then 4:2.
    pub fn six() -> Self {
        let mut folder = Self::new();
        folder.put(1, state(1, Some(1)), &entries(&[(1, 1), (2, 1)]));
        folder.put(1, state(1, Some(1)), &entries(&[(3, 1)]));
        folder.put(1, state(2, Some(3)), &entries(&[]));
        folder.put(1, state(2, Some(3)), &entries(&[(4, 2)]));
        folder
    }

    /// The state that the records give.
    pub fn restored(&self) -> Restored {
        replay(&self.records)
    }

    /// How many records were added.
    pub fn count(&self) -> usize {
        self.records.len()
    }

    /// The state that the first `count` records give.
    pub fn restored_after(&self, count: usize) -> Restored {
        replay(&self.records[..count])
    }

    /// The length of a segment, 0 if there is none.
    pub fn len(&self, id: u64) -> usize {
        self.files.get(&segment(id)).map_or(0, Vec::len)
    }

    /// The bytes of one record at the end of a segment, with this number.
    pub fn record(
        &self,
        id: u64,
        number: u64,
        hard_state: HardState,
        content: &Content,
    ) -> Vec<u8> {
        let place = Place {
            segment: id,
            position: self.len(id) as u64,
            sequence: number,
        };
        encode(place, hard_state, content).unwrap()
    }

    /// Adds bytes to the end of a segment.
    pub fn append(&mut self, id: u64, bytes: &[u8]) {
        self.files.entry(segment(id)).or_default().extend(bytes);
    }

    /// Adds a record with the next number. Gives its offset.
    pub fn put(&mut self, id: u64, hard_state: HardState, content: &Content) -> usize {
        self.number += 1;
        let at = self.len(id);
        let bytes = self.record(id, self.number, hard_state, content);
        self.append(id, &bytes);
        let body = match content {
            Content::Entries(entries) => Body::Entries(entries.clone()),
            Content::Snapshot { kind, file } => {
                self.snapshot = Some(*file);
                Body::Snapshot {
                    meta: SnapshotMeta {
                        index: file.index,
                        term: file.term,
                    },
                    kind: *kind,
                }
            }
            _ => Body::Entries(Vec::new()),
        };
        self.records.push(Record { hard_state, body });
        at
    }

    pub fn compact(&mut self, id: u64, index: u64, term: u64) {
        let hard_state = self.hard_state();
        let content = Content::Snapshot {
            kind: SnapshotKind::Compact,
            file: reference(index, term),
        };
        self.put(id, hard_state, &content);
        self.files
            .insert(SNAPSHOT.to_owned(), SNAPSHOT_BYTES.to_vec());
    }

    pub fn hard_state(&self) -> HardState {
        let restored = self.restored();
        HardState {
            term: restored.term,
            vote: restored.vote,
        }
    }

    /// The header that agrees with the records so far.
    pub fn header_content(&self) -> Header {
        let restored = self.restored();
        let last = restored
            .entries
            .last()
            .map_or((restored.snapshot.index, restored.snapshot.term), |entry| {
                (entry.index, entry.term)
            });
        let identity = identity();
        Header {
            cluster: identity.cluster,
            node: identity.node,
            members: identity.members,
            snapshot: self.snapshot,
            last_index: last.0,
            last_term: last.1,
        }
    }

    /// Adds such a header with the next number.
    pub fn header(&mut self, id: u64) {
        let header = Content::Header(self.header_content());
        let hard_state = self.hard_state();
        self.put(id, hard_state, &header);
    }

    /// The bytes of such a header with any number, as a rollover writes it. The folder doesn't
    /// count it.
    pub fn header_numbered(&self, id: u64, number: u64) -> Vec<u8> {
        let header = Content::Header(self.header_content());
        self.record(id, number, self.hard_state(), &header)
    }

    /// A rollover: the link at the end of `id`, and the header of the next segment.
    pub fn roll(&mut self, id: u64) {
        let hard_state = self.hard_state();
        self.put(id, hard_state, &Content::Link { next: id + 1 });
        self.header(id + 1);
    }

    /// Changes one byte of a segment.
    pub fn damage(&mut self, id: u64, at: usize) {
        self.files.get_mut(&segment(id)).unwrap()[at] ^= 0x01;
    }

    /// Changes a record that starts at `at` and makes its checksum fit again.
    pub fn reseal(&mut self, id: u64, at: usize, change: impl FnOnce(&mut [u8])) {
        let record = &mut self.files.get_mut(&segment(id)).unwrap()[at..];
        let length = u32::from_le_bytes(record[..4].try_into().unwrap()) as usize;
        change(&mut record[..length]);
        let checksum = crc32c::crc32c_append(crc32c::crc32c(&record[..4]), &record[8..length]);
        record[4..8].copy_from_slice(&checksum.to_le_bytes());
    }

    pub fn disk(&self) -> Disk {
        let mut disk = Disk::new(Rules::Posix);
        disk.make_folder().unwrap();
        disk.sync_parent().unwrap();
        for (name, bytes) in &self.files {
            disk.create(name).unwrap();
            disk.write(name, 0, bytes).unwrap();
            disk.sync(name).unwrap();
        }
        disk.sync_folder().unwrap();
        if self.rival {
            disk.rival(true).unwrap();
        }
        disk
    }

    /// The folder on real files, at a path of its own for this test.
    pub fn real(&self, test: &str) -> PathBuf {
        let folder = empty(test);
        fs::create_dir(&folder).unwrap();
        for (name, bytes) in &self.files {
            fs::write(folder.join(name), bytes).unwrap();
        }
        folder
    }
}

/// A path of its own for one test, at which nothing exists yet.
pub fn empty(test: &str) -> PathBuf {
    // Two tests with one name would empty and fill the same folder at the same time.
    static TAKEN: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    let new = TAKEN.lock().unwrap().insert(test.to_owned());
    assert!(new, "the folder name {test} is taken");
    let parent = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
    if let Err(error) = fs::remove_dir_all(&parent) {
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}");
    }
    fs::create_dir_all(&parent).unwrap();
    parent.join("node")
}

/// All names and bytes, `None` for a folder inside the folder.
pub type Snapshot = Vec<(String, Option<Vec<u8>>)>;

pub fn on_disk(disk: &Disk) -> Snapshot {
    let Ok(listed) = disk.list() else {
        return Vec::new();
    };
    let read = |name: &str| disk.read(name).ok();
    listed
        .iter()
        .map(|f| (f.name.clone(), read(&f.name)))
        .collect()
}

pub fn on_files(folder: &Path) -> Snapshot {
    let Ok(listed) = fs::read_dir(folder) else {
        return vec![("the folder".to_owned(), fs::read(folder).ok())];
    };
    let mut found: Snapshot = listed
        .map(|entry| {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, fs::read(entry.path()).ok())
        })
        .collect();
    found.sort();
    found
}

/// For F1 and F4, whichever test meets them: the message says to run the create command exactly
/// if the command wouldn't answer that the folder holds data.
pub fn agrees_with_creation(disk: &Disk, refusal: &Refusal) {
    if matches!(refusal.reason.code(), "F1" | "F4") {
        let mut disk = disk.clone();
        disk.kill();
        let result = create(&mut disk, &identity());
        let used = matches!(result, Err(CreateError::Used { .. }));
        let line = refusal.first_line("node");
        assert_eq!(line.contains("run it"), !used, "{line} {result:?}");
    }
}

/// Decides on the simulated disk and demands that no byte changed and no operation that
/// changes something was called.
pub fn decide_unchanged(disk: &mut Disk) -> Result<Restored, Refusal> {
    let before = on_disk(disk);
    disk.process().plan(1, Planned { tag: 0, part: 0 });
    let result = decide(disk, &identity());
    assert!(
        disk.process().crashed().is_none(),
        "outcome: bytes changed, by an operation of step one"
    );
    disk.kill();
    assert_eq!(on_disk(disk), before, "outcome: bytes changed");
    if let Err(refusal) = &result {
        agrees_with_creation(disk, refusal);
    }
    result.map(|found| found.restored)
}

/// The same on real files. The lock is free again when the folders are compared, because
/// Windows lets nobody read a locked file.
pub fn decide_on_files(folder: &Path, rival: bool) -> Result<Restored, Refusal> {
    let before = on_files(folder);
    let mut other = RealFiles::new(folder);
    if rival {
        other.lock().unwrap();
    }
    let result = decide(&mut RealFiles::new(folder), &identity());
    drop(other);
    assert_eq!(on_files(folder), before, "outcome: bytes changed");
    result.map(|found| found.restored)
}

/// What happened, in the words that a mutant list looks for.
pub fn outcome(result: &Result<Restored, Refusal>) -> String {
    match result {
        Ok(_) => "outcome: started".to_owned(),
        Err(refusal) => format!("outcome: refused with {}", refusal.reason.code()),
    }
}

/// The start is refused for this reason, with this first line, on both systems of files, and
/// no byte changes. Gives the refusal of the simulated disk.
pub fn refuses(test: &str, folder: &Folder, code: &str, line: &str) -> Refusal {
    let expected = format!("outcome: refused with {code}");
    let simulated = decide_unchanged(&mut folder.disk());
    assert_eq!(outcome(&simulated), expected);
    let real = decide_on_files(&folder.real(test), folder.rival);
    assert_eq!(outcome(&real), expected);
    let (simulated, real) = (simulated.unwrap_err(), real.unwrap_err());
    for refusal in [&simulated, &real] {
        assert_eq!(refusal.first_line("node"), line);
        assert_eq!(refusal.exit_code(), 20);
        // Only the create command ever advises that (Raft design 13.8).
        let report = refusal.report("node").to_lowercase();
        assert!(!report.contains("delete the folder"), "{report}");
    }
    assert_eq!(simulated, real);
    simulated
}

/// The node may start, and this is what it starts with. No byte changes.
pub fn starts(folder: &Folder) -> Restored {
    let result = decide_unchanged(&mut folder.disk());
    assert_eq!(outcome(&result), "outcome: started", "{result:?}");
    result.unwrap()
}

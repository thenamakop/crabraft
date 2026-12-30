//! Step two of recovery: what a restart changes, and its crash points (Raft design 13.7 and
//! 14).

use crabraft_core::Restored;
use crabraft_storage::disk::{Disk, Rules};
use crabraft_storage::format::{Content, MOST_ENTRY_BYTES};
use crabraft_storage::{
    FileError, FileErrorKind, Files, FolderSync, LOCK, Listed, Log, OpenError, Operation, Planned,
    RealFiles, StorageFailed,
};

use crate::folders::{
    Folder, agrees_with_creation, command, entry, identity, on_disk, segment, state,
};
use crate::writing::{
    FAILURES, PARTS, base, large, open, power_failure, recovered, segments, settings,
};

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
    // Also the removal of a leftover.
    for k in 1..=BEFORE_STEP_5 {
        let mut disk = everything().disk();
        disk.process().plan_error(k, Planned { tag: 0, part: 0 });
        let (error, _) = Log::open(disk, &identity(), large()).unwrap_err();
        assert!(matches!(error, OpenError::Failed(_)), "{k}: {error}");
    }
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
    agrees_with_creation(&disk, &refusal);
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

/// A folder that a start has to change at every point: two segments below a gap, segment 4
/// with a torn tail, segment 5 left by a rollover, and a snapshot file that nothing names.
pub(crate) fn everything() -> Folder {
    let mut folder = Folder::default();
    folder.files.insert(LOCK.to_owned(), Vec::new());
    folder.number = 56;
    folder.header(4);
    folder.put(
        4,
        state(1, Some(1)),
        &Content::Entries(vec![entry(1, 1), entry(2, 1)]),
    );
    let header = folder.header_numbered(5, folder.number + 2);
    folder.files.insert(segment(5), header);
    folder.append(4, &[7; 10]);
    for old in [1, 2] {
        folder.files.insert(segment(old), vec![1; 70]);
    }
    folder.files.insert(UNUSED.to_owned(), vec![1; 4]);
    folder
}

pub(crate) const UNUSED: &str = "snapshot-0000000000000009.snap";
/// How many operations steps 1 to 4 need on [`everything`], and steps 1 to 5.
const BEFORE_STEP_5: u64 = 7;
const ALL: u64 = 10;

/// A disk that notes every operation that changes something.
pub(crate) struct Noted {
    pub(crate) disk: Disk,
    pub(crate) operations: Vec<(Operation, String)>,
    /// A complete creation that another process finishes before the lock is taken.
    pub(crate) rival: Option<Folder>,
    /// Another process makes `LOCK` and takes it just before it is created here.
    pub(crate) rival_locks_first: bool,
    /// The folder can't be listed.
    pub(crate) unlisted: bool,
    /// This file can't be read.
    pub(crate) unreadable: Option<String>,
}

/// What a file system says when it won't list or read.
pub(crate) fn denied() -> FileError {
    FileError {
        kind: FileErrorKind::Other,
        message: "permission denied".to_owned(),
    }
}

impl Noted {
    pub(crate) fn new(disk: Disk) -> Self {
        Self {
            disk,
            operations: Vec::new(),
            rival: None,
            rival_locks_first: false,
            unlisted: false,
            unreadable: None,
        }
    }

    fn note(&mut self, operation: Operation, name: &str) {
        self.operations.push((operation, name.to_owned()));
    }
}

impl Files for Noted {
    fn make_folder(&mut self) -> Result<(), FileError> {
        self.note(Operation::MakeFolder, "");
        self.disk.make_folder()
    }

    fn create(&mut self, name: &str) -> Result<(), FileError> {
        self.note(Operation::Create, name);
        if name == LOCK && std::mem::take(&mut self.rival_locks_first) {
            self.disk.create(name)?;
            self.disk.rival(true)?;
        }
        self.disk.create(name)
    }

    fn write(&mut self, name: &str, at: u64, bytes: &[u8]) -> Result<(), FileError> {
        self.note(Operation::Write, name);
        self.disk.write(name, at, bytes)
    }

    fn set_len(&mut self, name: &str, len: u64) -> Result<(), FileError> {
        self.note(Operation::SetLen, name);
        self.disk.set_len(name, len)
    }

    fn sync(&mut self, name: &str) -> Result<(), FileError> {
        self.note(Operation::Sync, name);
        self.disk.sync(name)
    }

    fn sync_folder(&mut self) -> Result<FolderSync, FileError> {
        self.note(Operation::SyncFolder, "");
        self.disk.sync_folder()
    }

    fn sync_parent(&mut self) -> Result<FolderSync, FileError> {
        self.note(Operation::SyncParent, "");
        self.disk.sync_parent()
    }

    fn delete(&mut self, name: &str) -> Result<(), FileError> {
        self.note(Operation::Delete, name);
        self.disk.delete(name)
    }

    fn list(&self) -> Result<Vec<Listed>, FileError> {
        if self.unlisted {
            return Err(denied());
        }
        self.disk.list()
    }

    fn read(&self, name: &str) -> Result<Vec<u8>, FileError> {
        if self.unreadable.as_deref() == Some(name) {
            return Err(denied());
        }
        self.disk.read(name)
    }

    fn lock(&mut self) -> Result<(), FileError> {
        for (name, bytes) in self.rival.take().into_iter().flat_map(|rival| rival.files) {
            if name != LOCK {
                self.disk.create(&name)?;
                self.disk.write(&name, 0, &bytes)?;
                self.disk.sync(&name)?;
            }
        }
        self.disk.lock()
    }
}

/// What a start on this folder does, in its order.
fn operations(folder: &Folder) -> Vec<(Operation, String)> {
    let log = Log::open(Noted::new(folder.disk()), &identity(), large())
        .map_err(|(error, _)| error)
        .unwrap()
        .0;
    log.into_files().operations
}

#[test]
fn the_steps_come_in_their_order() {
    use Operation::{Delete, SetLen, Sync, SyncFolder, Write};
    let [one, two, four, five] = [1, 2, 4, 5].map(segment);
    let expected = [
        (SetLen, five.as_str()),
        (Sync, &five),
        (Delete, &five),
        (SyncFolder, ""),
        (SetLen, &four),
        (Write, &four),
        (Sync, &four),
        (Delete, &one),
        (Delete, &two),
        (Delete, UNUSED),
    ]
    .map(|(operation, name)| (operation, name.to_owned()));
    assert_eq!(operations(&everything()), expected);
    let left = open(everything().disk(), large()).into_files().list();
    let left: Vec<String> = left.unwrap().into_iter().map(|file| file.name).collect();
    assert_eq!(left, [LOCK.to_owned(), four]);
}

/// The files of a start, whether it succeeded or not.
fn after_a_start(disk: Disk) -> Disk {
    match Log::open(disk, &identity(), large()) {
        Ok((log, _)) => log.into_files(),
        Err((_, disk)) => disk,
    }
}

/// What the next start gives.
fn next_start(disk: Disk) -> Restored {
    match Log::open(disk, &identity(), large()) {
        Ok((_, restored)) => restored,
        Err((error, _)) => panic!("the next start: {error}"),
    }
}

/// One crash point of step two: the `k`-th operation of a start, with every part, once with a
/// killed process, with power failures, and with an error. The next start gives one of the
/// allowed states: the first after a killed process or an error.
fn point(disk: &Disk, k: u64, kind: Operation, allowed: &[Restored]) {
    for part in PARTS {
        let planned = Planned { tag: 0, part };
        let mut crashed = disk.clone();
        crashed.process().plan(k, planned);
        let mut crashed = after_a_start(crashed);
        let hit = crashed.process().crashed().expect("the point never occurs");
        assert_eq!(hit.kind, kind);
        let mut killed = crashed.clone();
        killed.kill();
        assert_eq!(next_start(killed), allowed[0]);
        for seed in 0..FAILURES {
            let mut failed = crashed.clone();
            power_failure(&mut failed, seed);
            let found = next_start(failed);
            assert!(allowed.contains(&found), "lost record: {found:?}");
        }
        let mut error = disk.clone();
        error.process().plan_error(k, planned);
        let mut error = after_a_start(error);
        let hit = error.process().failed().expect("the point never occurs");
        assert_eq!(hit.kind, kind);
        error.kill();
        assert_eq!(next_start(error), allowed[0]);
    }
}

fn point_of_everything(k: u64, kind: Operation) {
    let folder = everything();
    point(&folder.disk(), k, kind, &[folder.restored()]);
}

/// A record that was written and not synced: a process was killed at WR2. The operations of
/// the next start are the write of it and the sync.
fn point_with_an_unsynced_record(k: u64, kind: Operation) {
    let mut folder = base();
    let mut disk = folder.disk();
    let without = folder.restored();
    let at = folder.len(1);
    folder.put(1, state(2, Some(3)), &Content::Entries(vec![entry(3, 2)]));
    let record = &folder.files[&segment(1)][at..];
    disk.write(&segment(1), at as u64, record).unwrap();
    point(&disk, k, kind, &[folder.restored(), without]);
}

#[test]
fn re1_cut_the_leftover() {
    point_of_everything(1, Operation::SetLen);
}

#[test]
fn re2_sync_it() {
    point_of_everything(2, Operation::Sync);
}

#[test]
fn re3_delete_it() {
    point_of_everything(3, Operation::Delete);
}

#[test]
fn re4_sync_the_folder() {
    point_of_everything(4, Operation::SyncFolder);
}

#[test]
fn re5_cut_the_tail() {
    point_of_everything(5, Operation::SetLen);
}

#[test]
fn re6_write_the_last_record_again() {
    point_of_everything(6, Operation::Write);
    point_with_an_unsynced_record(1, Operation::Write);
}

#[test]
fn re7_sync_the_touched_segments() {
    point_of_everything(7, Operation::Sync);
    point_with_an_unsynced_record(2, Operation::Sync);
}

#[test]
fn re8_delete_what_is_not_needed() {
    for k in BEFORE_STEP_5 + 1..=ALL {
        point_of_everything(k, Operation::Delete);
    }
}

#[test]
fn a_failure_in_step_5_is_only_reported() {
    let names = |log: &Log<Disk>| -> Vec<String> {
        log.reported().iter().map(|f| f.file.clone()).collect()
    };
    // Which operation fails, what is reported, and what is left.
    let cases: [(u64, &str, Vec<String>); 3] = [
        // The deletion of old segments ends at the first failure.
        (8, &segment(1), vec![segment(1), segment(2)]),
        (9, &segment(2), vec![segment(2)]),
        (10, UNUSED, vec![UNUSED.to_owned()]),
    ];
    for (k, reported, left) in cases {
        let mut disk = everything().disk();
        disk.process().plan_error(k, Planned { tag: 0, part: 0 });
        let (mut log, restored) = Log::open(disk, &identity(), large()).unwrap();
        assert_eq!(restored, everything().restored());
        assert_eq!(names(&log), [reported]);
        let listed = log.files_mut().list().unwrap().into_iter();
        let mut expected = [vec![LOCK.to_owned(), segment(4)], left].concat();
        expected.sort();
        assert_eq!(listed.map(|file| file.name).collect::<Vec<_>>(), expected);
        // The log works.
        assert_eq!(log.store(state(2, None), &[]), Ok(0));
    }
}

#[test]
fn only_the_names_that_a_node_writes_are_unused_snapshots() {
    // No two of these differ only in case, so a Windows folder holds all of them.
    let look_alikes = ["snapshot-000000000000000A.snap", "snapshot-1.snap"];
    let mut folder = base();
    for name in look_alikes.into_iter().chain([UNUSED]) {
        folder.files.insert(name.to_owned(), vec![1; 4]);
    }
    let names =
        |listed: Vec<Listed>| -> Vec<String> { listed.into_iter().map(|file| file.name).collect() };
    let mut expected = vec![LOCK.to_owned(), segment(1)];
    expected.extend(look_alikes.map(str::to_owned));
    expected.sort();
    let disk = open(folder.disk(), large()).into_files();
    assert_eq!(names(disk.list().unwrap()), expected);
    let path = folder.real("look_alikes");
    let log = Log::open(RealFiles::new(&path), &identity(), large());
    drop(log.map_err(|(error, _)| error).unwrap());
    assert_eq!(names(RealFiles::new(&path).list().unwrap()), expected);
}

/// Segment 1 is full, and segment 2 is left by a rollover, with a valid header. With the
/// Windows rules the names of both are durable.
fn leftover_on_windows() -> Disk {
    let mut folder = base();
    let header = folder.header_numbered(2, folder.number + 2);
    folder.files.insert(segment(2), header);
    let mut disk = Disk::new(Rules::Windows);
    disk.make_folder().unwrap();
    for (name, bytes) in &folder.files {
        disk.create(name).unwrap();
        disk.write(name, 0, bytes).unwrap();
        disk.sync(name).unwrap();
    }
    // Everything survives this one.
    disk.power_failure(&mut |n| n - 1);
    disk
}

/// After the leftover was removed, the rollover is repeated and writes the same header again.
/// Two records are acknowledged, and the power fails. Says how often the old file was back.
fn roll_over_again(disk: Disk) -> u64 {
    let length = base().len(1) as u64;
    let mut log = open(disk, settings(length, MOST_ENTRY_BYTES));
    assert_eq!(store(&mut log, 3), Ok(1));
    assert_eq!(store(&mut log, 4), Ok(1));
    let disk = log.into_files();
    let mut old_file_back = 0;
    for seed in 0..FAILURES {
        let mut failed = disk.clone();
        power_failure(&mut failed, seed);
        old_file_back += u64::from(failed.read(&segment(2)).is_ok_and(|file| file.is_empty()));
        match recovered(&failed) {
            Ok(found) => assert_eq!(found, base_and(2), "started without acknowledged records"),
            Err(refusal) => assert_eq!(refusal.reason.code(), "F7"),
        }
    }
    old_file_back
}

#[test]
fn a_deletion_that_does_not_survive() {
    let came_back = roll_over_again(leftover_on_windows());
    assert!(came_back > 0, "the emptied old file never came back");
}

#[test]
fn a_failed_sync_of_the_emptied_file_is_repeated() {
    let mut disk = leftover_on_windows();
    // The cut, and then its sync.
    disk.process().plan_error(2, Planned { tag: 0, part: 0 });
    let (error, mut disk) = Log::open(disk, &identity(), large()).unwrap_err();
    assert!(matches!(error, OpenError::Failed(_)), "{error}");
    disk.kill();
    assert_eq!(disk.read(&segment(2)).unwrap(), Vec::<u8>::new());
    roll_over_again(disk);
}

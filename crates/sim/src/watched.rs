//! The simulated disk as a node sees it, and after every successful sync what a power failure
//! would leave of it: `durable(n)` (Raft 15.1, Sim 7.5). The node can't tell it apart from the
//! disk.

#![expect(
    clippy::result_large_err,
    reason = "the refusal of recovery, handed on as it is, ends the run"
)]

use crabraft_core::{Restored, SnapshotMeta};
use crabraft_storage::disk::Disk;
use crabraft_storage::format::{self, Content};
use crabraft_storage::{
    Body, FileError, Files, FolderSync, Identity, Listed, Record, Refusal, recover, segment_id,
};

/// The data record that was given to `write` last: it may be on the disk after a crash in its
/// sync, so a restart may find it (*Restart*, Raft 15.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Writing {
    pub segment: u64,
    pub number: u64,
    pub record: Record,
    /// A sync of its segment has succeeded.
    pub synced: bool,
}

/// What recovery would say of the disk if the power failed now.
pub type Durable = Result<Restored, Refusal>;

#[derive(Debug)]
pub struct WatchedDisk {
    disk: Disk,
    identity: Identity,
    /// One for each successful sync since [`WatchedDisk::take_synced`].
    synced: Vec<Durable>,
    writing: Option<Writing>,
    /// A start is running: what it writes is the last record again, never a new one.
    starting: bool,
}

/// The record that these bytes are, if they are one with entries or a snapshot.
fn data_record(name: &str, at: u64, bytes: &[u8]) -> Option<Writing> {
    let segment = segment_id(name)?;
    let found = format::frame_of(bytes, at, segment, None).ok()?;
    let (hard_state, content) = format::content(&found).ok()?;
    let body = match content {
        Content::Entries(entries) => Body::Entries(entries),
        Content::Snapshot { kind, file } => {
            let meta = SnapshotMeta {
                index: file.index,
                term: file.term,
            };
            Body::Snapshot { meta, kind }
        }
        Content::Header(_) | Content::Created | Content::Link { .. } => return None,
    };
    Some(Writing {
        segment,
        number: found.sequence,
        record: Record { hard_state, body },
        synced: false,
    })
}

impl WatchedDisk {
    #[must_use]
    pub fn new(disk: Disk, identity: Identity) -> Self {
        Self {
            disk,
            identity,
            synced: Vec::new(),
            writing: None,
            starting: false,
        }
    }

    #[must_use]
    pub fn disk(&self) -> &Disk {
        &self.disk
    }

    /// The disk itself, to plan a crash and to end a process.
    pub fn disk_mut(&mut self) -> &mut Disk {
        &mut self.disk
    }

    /// From here to [`WatchedDisk::end_start`] nothing that is written is a new record.
    pub fn begin_start(&mut self) {
        self.starting = true;
        self.writing = None;
    }

    pub fn end_start(&mut self) {
        self.starting = false;
    }

    /// What was durable after each successful sync since the last call.
    pub fn take_synced(&mut self) -> Vec<Durable> {
        std::mem::take(&mut self.synced)
    }

    #[must_use]
    pub fn writing(&self) -> Option<&Writing> {
        self.writing.as_ref()
    }

    /// What recovery would find if the power failed now, without waiting for a sync. It works
    /// for the disk of a node that is down too.
    ///
    /// # Errors
    /// The refusal that recovery would give.
    pub fn durable(&self) -> Durable {
        let mut image = self.disk.clone();
        image.power_failure(&mut |_| 0);
        recover(&image, &self.identity).map(|found| found.restored)
    }

    fn calculate(&mut self) {
        let durable = self.durable();
        self.synced.push(durable);
    }
}

impl Files for WatchedDisk {
    fn make_folder(&mut self) -> Result<(), FileError> {
        self.disk.make_folder()
    }

    fn create(&mut self, name: &str) -> Result<(), FileError> {
        self.disk.create(name)
    }

    fn write(&mut self, name: &str, at: u64, bytes: &[u8]) -> Result<(), FileError> {
        // Before the call and whatever it says: a write at a crash can be done in full.
        if !self.starting
            && let Some(writing) = data_record(name, at, bytes)
        {
            self.writing = Some(writing);
        }
        self.disk.write(name, at, bytes)
    }

    fn set_len(&mut self, name: &str, len: u64) -> Result<(), FileError> {
        self.disk.set_len(name, len)
    }

    fn sync(&mut self, name: &str) -> Result<(), FileError> {
        self.disk.sync(name)?;
        if let Some(writing) = &mut self.writing
            && segment_id(name) == Some(writing.segment)
        {
            writing.synced = true;
        }
        self.calculate();
        Ok(())
    }

    fn sync_folder(&mut self) -> Result<FolderSync, FileError> {
        let done = self.disk.sync_folder()?;
        self.calculate();
        Ok(done)
    }

    fn sync_parent(&mut self) -> Result<FolderSync, FileError> {
        let done = self.disk.sync_parent()?;
        self.calculate();
        Ok(done)
    }

    fn delete(&mut self, name: &str) -> Result<(), FileError> {
        self.disk.delete(name)
    }

    fn list(&self) -> Result<Vec<Listed>, FileError> {
        self.disk.list()
    }

    fn read(&self, name: &str) -> Result<Vec<u8>, FileError> {
        self.disk.read(name)
    }

    fn lock(&mut self) -> Result<(), FileError> {
        self.disk.lock()
    }
}

#[cfg(test)]
mod tests {
    use crabraft_core::{HardState, NodeId, Term};
    use crabraft_storage::disk::holding;
    use crabraft_storage::format::MOST_ENTRY_BYTES;
    use crabraft_storage::{Log, LogSettings, Planned};

    use super::*;

    fn identity() -> Identity {
        Identity {
            cluster: 1,
            node: NodeId(1),
            members: vec![NodeId(1), NodeId(2), NodeId(3)],
        }
    }

    fn term(term: u64) -> HardState {
        HardState {
            term: Term(term),
            vote: None,
        }
    }

    /// A log on a new disk, started, with a segment that is full after one record of data.
    fn log() -> Log<WatchedDisk> {
        let disk = holding(&identity(), &[]).unwrap();
        let disk = WatchedDisk::new(disk, identity());
        let settings = LogSettings::new(1, MOST_ENTRY_BYTES).unwrap();
        let (mut log, _) = Log::open(disk, &identity(), settings).unwrap();
        log.files_mut().take_synced();
        log
    }

    fn terms(synced: &[Durable]) -> Vec<u64> {
        let term = |one: &Durable| one.as_ref().unwrap().term.0;
        synced.iter().map(term).collect()
    }

    /// The new segment, the folder, the link and the record.
    #[test]
    fn a_rollover_gives_four_results() {
        let mut log = log();
        log.store(term(1), &[]).unwrap();
        assert_eq!(terms(&log.files_mut().take_synced()), [1]);
        log.store(term(2), &[]).unwrap();
        assert_eq!(terms(&log.files_mut().take_synced()), [1, 1, 1, 2]);
    }

    /// The write is the next operation of the node, and the sync the one behind it.
    fn crash(log: &mut Log<WatchedDisk>, k: u64, part: u64) {
        let process = log.files_mut().disk_mut().process();
        process.plan(k, Planned { tag: 0, part });
    }

    #[test]
    fn durable_leaves_out_what_is_only_written() {
        let mut log = log();
        log.store(term(1), &[]).unwrap();
        // The rollover takes six operations. Then the record is written, and its sync is the
        // eighth.
        crash(&mut log, 8, 0);
        log.store(term(2), &[]).unwrap_err();
        let files = log.into_files();
        assert_eq!(files.durable().unwrap().term, Term(1));
        // The record is there to read.
        let mut disk = files.disk().clone();
        disk.kill();
        assert_eq!(recover(&disk, &identity()).unwrap().restored.term, Term(2));
    }

    #[test]
    fn a_record_is_kept_from_the_moment_it_is_given_to_write() {
        let mut log = log();
        crash(&mut log, 1, 0);
        log.store(term(3), &[]).unwrap_err();
        let files = log.files_mut();
        let writing = files.writing().unwrap();
        assert_eq!((writing.segment, writing.number), (1, 3));
        assert_eq!(writing.record.hard_state, term(3));
        assert!(!writing.synced, "nothing of it was even written");
        assert_eq!(files.take_synced(), []);
        // What a start writes is the last record again, and the one from before is forgotten.
        files.begin_start();
        assert_eq!(files.writing(), None);
    }

    #[test]
    fn a_synced_record_says_so_and_a_start_writes_no_new_one() {
        let mut log = log();
        log.store(term(1), &[]).unwrap();
        assert!(log.files_mut().writing().unwrap().synced);
        let mut files = log.into_files();
        files.disk_mut().kill();
        files.begin_start();
        let settings = LogSettings::new(1, MOST_ENTRY_BYTES).unwrap();
        let (mut log, _) = Log::open(files, &identity(), settings).unwrap();
        let files = log.files_mut();
        files.end_start();
        assert_eq!(files.writing(), None);
    }
}

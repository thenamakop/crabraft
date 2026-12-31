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
    Body, FileError, Files, FolderSync, Found, Identity, Listed, Process, Record, Refusal, recover,
    segment_id,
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

/// What has changed since the last look at what is durable.
#[derive(Debug, Default)]
enum Since {
    #[default]
    Nothing,
    /// One write, and nothing else.
    Write {
        name: String,
        at: u64,
        bytes: Vec<u8>,
    },
    More,
}

/// What only the disk can see of a run (Sim 8.4).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    lost: u64,
    later_piece: u64,
    removed: u64,
    zeros: u64,
    torn: u64,
    tails_cut: u64,
    leftovers: u64,
    rewrites: u64,
    between_parts: u64,
}

impl Tally {
    /// Under the names of the counts of a run.
    #[must_use]
    pub fn counts(&self) -> [(&'static str, u64); 9] {
        [
            ("power failures that lost bytes", self.lost),
            (
                "power failures that kept a later piece and lost an earlier one",
                self.later_piece,
            ),
            ("power failures that removed a file", self.removed),
            ("power failures that showed zeros", self.zeros),
            ("torn records", self.torn),
            ("tails cut", self.tails_cut),
            ("leftover segments removed", self.leftovers),
            ("last records written again with an effect", self.rewrites),
            (
                "crashes between two parts that raise the term",
                self.between_parts,
            ),
        ]
    }
}

#[derive(Debug)]
pub struct WatchedDisk {
    disk: Disk,
    identity: Identity,
    /// One for each successful sync since [`WatchedDisk::take_synced`].
    synced: Vec<Durable>,
    writing: Option<Writing>,
    /// A start is running: what it writes is the last record again, never a new one.
    starting: bool,
    since: Since,
    /// What the last look found. `None` after anything that the next look can't build on.
    base: Option<Found>,
    /// The last write of a process that lived: file, position and bytes.
    last_write: Option<(String, u64, Vec<u8>)>,
    tally: Tally,
    /// How often only the new record was checked, and how often the whole log was read.
    #[cfg(test)]
    ways: (u64, u64),
}

/// Whether the file holds these bytes there.
fn holds(disk: &Disk, name: &str, at: u64, bytes: &[u8]) -> bool {
    let content = disk.read(name).unwrap_or_default();
    let at = usize::try_from(at).unwrap_or(usize::MAX);
    content.get(at..at.saturating_add(bytes.len())) == Some(bytes)
}

/// Whether a write at the end of a file is there in part: something of it, and not all.
fn torn(content: &[u8], at: u64, bytes: &[u8]) -> bool {
    let at = usize::try_from(at).unwrap_or(usize::MAX);
    content.len() > at && content.get(at..at.saturating_add(bytes.len())) != Some(bytes)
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
            since: Since::Nothing,
            base: None,
            last_write: None,
            tally: Tally::default(),
            #[cfg(test)]
            ways: (0, 0),
        }
    }

    #[must_use]
    pub fn disk(&self) -> &Disk {
        &self.disk
    }

    /// The operations of the current start, to plan a crash and to count what leaves.
    pub fn process(&mut self) -> &mut Process {
        self.disk.process()
    }

    /// The disk itself, to end a process.
    pub fn disk_mut(&mut self) -> &mut Disk {
        self.base = None;
        &mut self.disk
    }

    /// The process has ended: the whole log is read (Sim 7.5). The result waits with those of
    /// the syncs, so that the checks see it before a start repairs the log.
    pub fn ended(&mut self) {
        if let Some((name, at, bytes)) = self.last_write.take()
            && let Ok(content) = self.disk.read(&name)
        {
            self.tally.torn += u64::from(torn(&content, at, &bytes));
        }
        self.base = None;
        self.calculate(None);
        self.base = None;
    }

    /// The power fails, and what that did is counted.
    pub fn power_failure(&mut self, choose: &mut dyn FnMut(u64) -> u64) {
        let survived = self.disk_mut().power_failure(choose);
        self.tally.lost += u64::from(survived.lost);
        self.tally.later_piece += u64::from(survived.later_piece);
        self.tally.removed += u64::from(survived.removed);
        self.tally.zeros += u64::from(survived.zeros);
    }

    #[must_use]
    pub fn tally(&self) -> Tally {
        self.tally
    }

    /// A process ended between two records of a `Ready` that raises the term.
    pub fn ended_between_parts(&mut self) {
        self.tally.between_parts += 1;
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
        self.recovered().map(|found| found.restored)
    }

    /// What a start would find on the disk as it is read now, also what isn't synced.
    ///
    /// # Errors
    /// Why recovery refuses.
    pub fn found(&self) -> Durable {
        recover(&self.disk, &self.identity).map(|found| found.restored)
    }

    /// The disk as a power failure would certainly leave it.
    fn image(&self) -> Disk {
        let mut image = self.disk.clone();
        image.power_failure(&mut |_| 0);
        image
    }

    /// Step one of recovery on the image of what is durable.
    fn recovered(&self) -> Result<Found, Refusal> {
        recover(&self.image(), &self.identity)
    }

    /// Takes the record that was written and synced since the last look, without reading the
    /// log. `None` if something else was done, or if only the log can say what the record is.
    fn short_way(&mut self, synced: &str) -> Option<Restored> {
        let Since::Write { name, at, bytes } = &self.since else {
            return None;
        };
        if self.starting || name != synced {
            return None;
        }
        let base = self.base.as_mut()?;
        base.follow(name, *at, bytes).then(|| base.restored.clone())
    }

    /// What is durable after the sync of `file`, or of a folder.
    fn calculate(&mut self, file: Option<&str>) {
        let durable = if let Some(restored) = file.and_then(|file| self.short_way(file)) {
            #[cfg(test)]
            {
                self.ways.0 += 1;
            }
            Ok(restored)
        } else {
            #[cfg(test)]
            {
                self.ways.1 += 1;
            }
            let found = self.recovered();
            self.base = found.as_ref().ok().cloned();
            found.map(|found| found.restored)
        };
        #[cfg(test)]
        assert_eq!(durable, self.durable(), "the two ways differ");
        self.since = Since::Nothing;
        self.synced.push(durable);
    }

    /// Anything that changes the disk and isn't the one write of a record.
    fn changed(&mut self) {
        self.since = Since::More;
    }

    /// After an error nothing that was known is built on.
    fn kept<T>(&mut self, result: Result<T, FileError>) -> Result<T, FileError> {
        if result.is_err() {
            self.base = None;
        }
        result
    }
}

impl Files for WatchedDisk {
    fn make_folder(&mut self) -> Result<(), FileError> {
        self.changed();
        let done = self.disk.make_folder();
        self.kept(done)
    }

    fn create(&mut self, name: &str) -> Result<(), FileError> {
        self.changed();
        let done = self.disk.create(name);
        self.kept(done)
    }

    fn write(&mut self, name: &str, at: u64, bytes: &[u8]) -> Result<(), FileError> {
        // Before the call and whatever it says: a write at a crash can be done in full.
        if !self.starting
            && let Some(writing) = data_record(name, at, bytes)
        {
            self.writing = Some(writing);
        }
        self.since = match self.since {
            Since::Nothing => Since::Write {
                name: name.to_owned(),
                at,
                bytes: bytes.to_vec(),
            },
            _ => Since::More,
        };
        if self.disk.process().crashed().is_none() {
            self.last_write = Some((name.to_owned(), at, bytes.to_vec()));
        }
        // What a start writes is the last record again. It has an effect if a power failure
        // would not have left it.
        let effect = self.starting && !holds(&self.image(), name, at, bytes);
        let done = self.disk.write(name, at, bytes);
        self.tally.rewrites += u64::from(effect && done.is_ok());
        self.kept(done)
    }

    fn set_len(&mut self, name: &str, len: u64) -> Result<(), FileError> {
        self.changed();
        let done = self.disk.set_len(name, len);
        // A start cuts a torn tail to a length above 0, and empties a leftover segment to 0.
        self.tally.tails_cut += u64::from(self.starting && len > 0 && done.is_ok());
        self.kept(done)
    }

    fn sync(&mut self, name: &str) -> Result<(), FileError> {
        let done = self.disk.sync(name);
        self.kept(done)?;
        if let Some(writing) = &mut self.writing
            && segment_id(name) == Some(writing.segment)
        {
            writing.synced = true;
        }
        self.calculate(Some(name));
        Ok(())
    }

    fn sync_folder(&mut self) -> Result<FolderSync, FileError> {
        let done = self.disk.sync_folder();
        let done = self.kept(done)?;
        self.calculate(None);
        Ok(done)
    }

    fn sync_parent(&mut self) -> Result<FolderSync, FileError> {
        let done = self.disk.sync_parent();
        let done = self.kept(done)?;
        self.calculate(None);
        Ok(done)
    }

    fn delete(&mut self, name: &str) -> Result<(), FileError> {
        self.changed();
        let done = self.disk.delete(name);
        let leftover = self.starting && segment_id(name).is_some() && done.is_ok();
        self.tally.leftovers += u64::from(leftover);
        self.kept(done)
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
    use crabraft_core::{Entry, HardState, LogIndex, NodeId, Payload, Term};
    use crabraft_storage::disk::holding;
    use crabraft_storage::format::MOST_ENTRY_BYTES;
    use crabraft_storage::{Log, LogSettings, Planned};

    use rand_chacha::ChaCha8Rng;
    use rand_chacha::rand_core::{Rng, SeedableRng};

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

    /// A record at the end of the first segment, as a test writes it past the log. `next` is
    /// the number it gets.
    fn planted(files: &WatchedDisk, next: u64, content: &format::Content) -> (u64, Vec<u8>) {
        let name = "segment-0000000000000001.wal";
        let at = u64::try_from(files.disk().read(name).unwrap().len()).unwrap();
        let place = format::Place {
            segment: 1,
            position: at,
            sequence: next,
        };
        (at, format::encode(place, term(1), content).unwrap())
    }

    /// What only a reading of the whole log can judge is left to it: the comparison after the
    /// sync fails if the short way takes one of these.
    #[test]
    fn what_the_short_way_must_not_take() {
        let name = "segment-0000000000000001.wal";
        let entries = format::Content::Entries(Vec::new());
        let link = format::Content::Link { next: 2 };
        for (content, damage) in [(&entries, true), (&link, false)] {
            let mut log = log();
            log.store(term(1), &[]).unwrap();
            let files = log.files_mut();
            files.take_synced();
            let (at, mut bytes) = planted(files, 4, content);
            if damage {
                // A byte of the term, which the checksum covers.
                bytes[34] ^= 2;
            }
            files.write(name, at, &bytes).unwrap();
            files.sync(name).unwrap();
            let synced = files.take_synced();
            match synced.as_slice() {
                // A broken tail: the record isn't there.
                [Ok(restored)] if damage => assert_eq!(restored.term, Term(1)),
                // A link to a segment that doesn't exist.
                [Err(refusal)] if !damage => assert_eq!(refusal.reason.code(), "F7"),
                other => panic!("damage {damage}: {other:?}"),
            }
        }
    }

    fn one_entry(index: u64) -> format::Content {
        format::Content::Entries(vec![Entry {
            index: LogIndex(index),
            term: Term(1),
            payload: Payload::Noop,
        }])
    }

    /// The next sync after a failed one doesn't make the record durable (rule K2).
    #[test]
    fn a_sync_after_a_failed_one_changes_nothing() {
        let name = "segment-0000000000000001.wal";
        let mut log = log();
        log.store(term(1), &[]).unwrap();
        let files = log.files_mut();
        files.take_synced();
        let (at, bytes) = planted(files, 4, &one_entry(1));
        // The write is the next operation, and the sync the one behind it.
        files.process().plan_error(2, Planned { tag: 0, part: 0 });
        files.write(name, at, &bytes).unwrap();
        files.sync(name).unwrap_err();
        files.sync(name).unwrap();
        assert_eq!(files.take_synced()[0].as_ref().unwrap().entries, []);
    }

    /// The sync of another file says nothing about a record.
    #[test]
    fn a_sync_of_another_file_does_not_make_a_record_durable() {
        let mut log = log();
        log.store(term(1), &[]).unwrap();
        let files = log.files_mut();
        files.take_synced();
        let (at, bytes) = planted(files, 4, &one_entry(1));
        files
            .write("segment-0000000000000001.wal", at, &bytes)
            .unwrap();
        files.sync("LOCK").unwrap();
        assert_eq!(files.take_synced()[0].as_ref().unwrap().entries, []);
    }

    /// A record that leaves a gap behind the log is refused (F10).
    #[test]
    fn a_record_that_contradicts_the_log_is_refused() {
        let name = "segment-0000000000000001.wal";
        let mut log = log();
        log.store(term(1), &[]).unwrap();
        let files = log.files_mut();
        files.take_synced();
        let (at, bytes) = planted(files, 4, &one_entry(5));
        files.write(name, at, &bytes).unwrap();
        files.sync(name).unwrap();
        let synced = files.take_synced();
        assert_eq!(synced[0].as_ref().unwrap_err().reason.code(), "F10");
    }

    /// What a run of one seed has done, so that the test can't pass without its inputs.
    #[derive(Debug, Default)]
    struct Seen {
        ways: (u64, u64),
        rollovers: u64,
        split: u64,
        replaced_tails: u64,
        terms_without_entries: u64,
        after_crashes: u64,
        after_errors: u64,
    }

    /// Stores, crashes, errors and restarts by chance. After every sync the two ways are
    /// compared, inside the wrapper.
    fn random_log(seed: u64, total: &mut Seen) {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let mut below = move |n: u64| rng.next_u64() % n;
        let settings = LogSettings::new(400, 150).unwrap();
        let disk = holding(&identity(), &[]).unwrap();
        let disk = WatchedDisk::new(disk, identity());
        let (mut log, mut state) = Log::open(disk, &identity(), settings).unwrap();
        for _ in 0..30 {
            let fault = below(8);
            if fault < 2 {
                let planned = Planned {
                    tag: 0,
                    part: [0, 1 << 63, u64::MAX][usize::try_from(below(3)).unwrap()],
                };
                let (k, process) = (1 + below(6), log.files_mut().process());
                if fault == 0 {
                    process.plan(k, planned);
                } else {
                    process.plan_error(k, planned);
                }
            }
            let mut hard_state = HardState {
                term: state.term,
                vote: state.vote,
            };
            if state.term.0 == 0 || below(3) == 0 {
                hard_state = term(state.term.0 + 1);
            }
            let last = state.entries.len() as u64;
            // Append behind the last entry, or replace the log from an earlier index on.
            let replaces = last > 0 && below(3) == 0;
            let first = if replaces { 1 + below(last) } else { last + 1 };
            let entries: Vec<Entry> = (0..below(5))
                .map(|n| Entry {
                    index: LogIndex(first + n),
                    term: hard_state.term,
                    payload: Payload::Command(vec![0; usize::try_from(below(60)).unwrap()]),
                })
                .collect();
            total.replaced_tails += u64::from(replaces && !entries.is_empty());
            let new_term = hard_state.term != state.term;
            total.terms_without_entries += u64::from(new_term && entries.is_empty());
            let mut taken = 0;
            let failed = loop {
                match log.store(hard_state, &entries[taken..]) {
                    Ok(n) => taken += n,
                    Err(_) => break true,
                }
                if taken == entries.len() {
                    break false;
                }
                total.split += 1;
            };
            if !failed {
                state.term = hard_state.term;
                state.vote = hard_state.vote;
                if let Some(entry) = entries.first() {
                    let kept = usize::try_from(entry.index.0 - 1).unwrap();
                    state.entries.truncate(kept);
                    state.entries.extend_from_slice(&entries);
                }
                continue;
            }
            let crashed = log.files_mut().process().crashed().is_some();
            total.after_crashes += u64::from(crashed);
            total.after_errors += u64::from(!crashed);
            let mut files = log.into_files();
            if below(2) == 0 {
                files.disk_mut().kill();
            } else {
                files.disk_mut().power_failure(&mut below);
            }
            files.begin_start();
            (log, state) = Log::open(files, &identity(), settings).unwrap();
            log.files_mut().end_start();
        }
        let files = log.files_mut();
        let segments = files.disk().list().unwrap().len() as u64;
        total.rollovers += segments.saturating_sub(2);
        total.ways.0 += files.ways.0;
        total.ways.1 += files.ways.1;
    }

    #[test]
    fn both_ways_give_the_same_after_every_sync() {
        let mut seen = Seen::default();
        for seed in 0..100 {
            random_log(seed, &mut seen);
        }
        let Seen {
            ways: (short, full),
            rollovers,
            split,
            replaced_tails,
            terms_without_entries,
            after_crashes,
            after_errors,
        } = seen;
        println!("{seen:?}");
        for count in [
            short,
            full,
            rollovers,
            split,
            replaced_tails,
            terms_without_entries,
            after_crashes,
            after_errors,
        ] {
            assert!(count > 0, "{seen:?}");
        }
    }
}

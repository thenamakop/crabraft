//! The simulated disk (Sim 7.2 to 7.4). The simulator and the crash-point tests use it, the
//! server never does.
//!
//! It keeps what is durable and, on top of it, every change that isn't yet: of the content of
//! each file, of the names in the folder, and of the folder's own name. A read applies them
//! all. A power failure lets each of them survive or not.

use std::collections::BTreeMap;

use crate::files::{FileError, FileErrorKind, Files, FolderSync, LOCK, Listed};
use crate::process::{Operation, Process, Turn, part_of};

/// What a sync of a folder does (Sim 7.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rules {
    /// It makes the names durable.
    Posix,
    /// There is no such sync: a name stays pending until a power failure decides.
    Windows,
}

/// From this part on, a creation is done.
const HALF: u64 = 1 << 63;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Pending,
    /// A sync of it failed. No later sync covers it (rule K2).
    Abandoned,
    /// Durable, but behind a change that isn't, so it can't be folded in yet.
    Synced,
}

trait Change<T> {
    fn apply(&self, to: &mut T);

    /// What a power failure leaves of a change that isn't durable.
    fn survive(&self, to: &mut T, choose: &mut dyn FnMut(u64) -> u64) {
        if choose(2) == 1 {
            self.apply(to);
        }
    }
}

#[derive(Clone, Debug)]
struct Layers<T, C> {
    durable: T,
    changes: Vec<(C, State)>,
}

impl<T: Default, C> Default for Layers<T, C> {
    fn default() -> Self {
        Self {
            durable: T::default(),
            changes: Vec::new(),
        }
    }
}

impl<T: Clone, C: Change<T>> Layers<T, C> {
    fn push(&mut self, change: C) {
        self.changes.push((change, State::Pending));
    }

    /// What a read shows.
    fn now(&self) -> T {
        let mut now = self.durable.clone();
        for (change, _) in &self.changes {
            change.apply(&mut now);
        }
        now
    }

    fn sync(&mut self) {
        for (_, state) in &mut self.changes {
            if *state == State::Pending {
                *state = State::Synced;
            }
        }
        let synced = self.changes.iter();
        let first = synced
            .take_while(|(_, state)| *state == State::Synced)
            .count();
        for (change, _) in self.changes.drain(..first) {
            change.apply(&mut self.durable);
        }
    }

    fn abandon(&mut self) {
        for (_, state) in &mut self.changes {
            if *state == State::Pending {
                *state = State::Abandoned;
            }
        }
    }

    fn power_failure(&mut self, choose: &mut dyn FnMut(u64) -> u64) {
        for (change, state) in std::mem::take(&mut self.changes) {
            if state == State::Synced {
                change.apply(&mut self.durable);
            } else {
                change.survive(&mut self.durable, choose);
            }
        }
    }
}

/// A change of the content of a file.
#[derive(Clone, Debug)]
enum Content {
    Write { at: u64, bytes: Vec<u8> },
    SetLen(u64),
}

fn size(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

fn wide(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

fn put(file: &mut Vec<u8>, at: usize, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    let end = at.saturating_add(bytes.len());
    if end > file.len() {
        file.resize(end, 0);
    }
    if let Some(place) = file.get_mut(at..end) {
        place.copy_from_slice(bytes);
    }
}

impl Change<Vec<u8>> for Content {
    fn apply(&self, file: &mut Vec<u8>) {
        match self {
            Self::Write { at, bytes } => put(file, size(*at), bytes),
            Self::SetLen(len) => file.resize(size(*len), 0),
        }
    }

    /// A write is cut into up to four pieces, and each survives or not. A lost byte inside the
    /// file keeps its old value, and beyond the old end it reads as zero.
    // TODO: old blocks of deleted files beyond the old end (Sim 7.2), for Phase 8.
    fn survive(&self, file: &mut Vec<u8>, choose: &mut dyn FnMut(u64) -> u64) {
        let Self::Write { at, bytes } = self else {
            if choose(2) == 1 {
                self.apply(file);
            }
            return;
        };
        let at = size(*at);
        let end = at.saturating_add(bytes.len());
        // Judged on its own: the new length can survive while the last piece is lost.
        let longer = end > file.len() && choose(2) == 1;
        let mut ends: Vec<usize> = (0..choose(4))
            .map(|_| size(choose(wide(bytes.len()))))
            .collect();
        ends.push(bytes.len());
        ends.sort_unstable();
        let mut from = 0;
        for to in ends {
            if choose(2) == 1 {
                let piece = bytes.get(from..to).unwrap_or_default();
                put(file, at.saturating_add(from), piece);
            }
            from = to;
        }
        if longer && file.len() < end {
            file.resize(end, 0);
        }
    }
}

/// A change of the names in the folder. A file is known by a number, so that a name that is
/// created again is another file.
#[derive(Clone, Debug)]
enum Name {
    Created(String, u64),
    Deleted(String),
}

impl Change<BTreeMap<String, u64>> for Name {
    fn apply(&self, names: &mut BTreeMap<String, u64>) {
        match self {
            Self::Created(name, file) => {
                names.insert(name.clone(), *file);
            }
            Self::Deleted(name) => {
                names.remove(name);
            }
        }
    }
}

/// The folder itself was made.
#[derive(Clone, Debug)]
struct Made;

impl Change<bool> for Made {
    fn apply(&self, exists: &mut bool) {
        *exists = true;
    }
}

/// One node folder on the simulated disk.
#[derive(Clone, Debug)]
pub struct Disk {
    rules: Rules,
    folder: Layers<bool, Made>,
    names: Layers<BTreeMap<String, u64>, Name>,
    files: BTreeMap<u64, Layers<Vec<u8>, Content>>,
    next_file: u64,
    locked: bool,
    rival: bool,
    process: Process,
}

/// What a node is told after a crash or an injected error. It can't tell that it is simulated.
fn broken() -> FileError {
    FileError {
        kind: FileErrorKind::Other,
        message: "input/output error".to_owned(),
    }
}

fn error(kind: FileErrorKind, message: &str) -> FileError {
    FileError {
        kind,
        message: message.to_owned(),
    }
}

fn not_found() -> FileError {
    error(FileErrorKind::NotFound, "no such file or folder")
}

fn exists_already() -> FileError {
    error(FileErrorKind::AlreadyExists, "the name exists already")
}

fn lock_held() -> FileError {
    error(FileErrorKind::LockHeld, "the lock is held")
}

fn finish(turn: Turn) -> Result<(), FileError> {
    if turn == Turn::Run {
        Ok(())
    } else {
        Err(broken())
    }
}

/// How much of a write or a new length is done, `None` if all of it and nothing fails.
fn part(turn: Turn) -> Option<u64> {
    match turn {
        Turn::Run => None,
        Turn::Crash(part) | Turn::Fail(part) => Some(part),
        Turn::Dead => Some(0),
    }
}

/// Whether a creation is done. It can't be done in part (Sim 7.3).
fn creates(turn: Turn) -> bool {
    part(turn).is_none_or(|part| part >= HALF)
}

impl Disk {
    /// A disk on which the node folder doesn't exist yet.
    #[must_use]
    pub fn new(rules: Rules) -> Self {
        Self {
            rules,
            folder: Layers::default(),
            names: Layers::default(),
            files: BTreeMap::new(),
            next_file: 0,
            locked: false,
            rival: false,
            process: Process::default(),
        }
    }

    /// The operations of the current start of the node.
    pub fn process(&mut self) -> &mut Process {
        &mut self.process
    }

    /// The process is killed. Nothing on the disk changes, the lock is free, and the next
    /// start counts its operations from 1.
    pub fn kill(&mut self) {
        self.locked = false;
        self.process = Process::default();
    }

    /// The power fails. `choose(n)` gives a number from 0 to `n - 1`.
    pub fn power_failure(&mut self, choose: &mut dyn FnMut(u64) -> u64) {
        for file in self.files.values_mut() {
            file.power_failure(choose);
        }
        self.names.power_failure(choose);
        self.folder.power_failure(choose);
        if !self.folder.durable {
            self.names = Layers::default();
        }
        let named = &self.names.durable;
        self.files
            .retain(|file, _| named.values().any(|named| named == file));
        self.rival = false;
        self.kill();
    }

    /// Another user of the folder takes the lock, or gives it back.
    ///
    /// # Errors
    /// `LockHeld` if the node has it.
    pub fn rival(&mut self, locks: bool) -> Result<(), FileError> {
        if locks && self.locked {
            return Err(lock_held());
        }
        self.rival = locks;
        Ok(())
    }

    fn count(&mut self, operation: Operation) -> Result<Turn, FileError> {
        match self.process.operate(operation) {
            Turn::Dead => Err(broken()),
            turn => Ok(turn),
        }
    }

    /// Reads, lists and the lock aren't counted, but a process that has ended does none.
    fn alive(&self) -> Result<(), FileError> {
        match self.process.crashed() {
            Some(_) => Err(broken()),
            None => Ok(()),
        }
    }

    fn names(&self) -> Result<BTreeMap<String, u64>, FileError> {
        if self.folder.now() {
            Ok(self.names.now())
        } else {
            Err(not_found())
        }
    }

    fn file(&mut self, name: &str) -> Result<&mut Layers<Vec<u8>, Content>, FileError> {
        let file = *self.names()?.get(name).ok_or_else(not_found)?;
        self.files.get_mut(&file).ok_or_else(not_found)
    }

    fn content(&self, file: u64) -> Vec<u8> {
        self.files.get(&file).map(Layers::now).unwrap_or_default()
    }
}

impl Files for Disk {
    fn make_folder(&mut self) -> Result<(), FileError> {
        let turn = self.count(Operation::MakeFolder)?;
        if self.folder.now() {
            // A planned error still fails: a creation takes `AlreadyExists` for success.
            finish(turn)?;
            return Err(exists_already());
        }
        if creates(turn) {
            self.folder.push(Made);
        }
        finish(turn)
    }

    fn create(&mut self, name: &str) -> Result<(), FileError> {
        let turn = self.count(Operation::Create)?;
        if self.names()?.contains_key(name) {
            return Err(exists_already());
        }
        if creates(turn) {
            let file = self.next_file;
            self.next_file = file.saturating_add(1);
            self.files.insert(file, Layers::default());
            self.names.push(Name::Created(name.to_owned(), file));
        }
        finish(turn)
    }

    fn write(&mut self, name: &str, at: u64, bytes: &[u8]) -> Result<(), FileError> {
        let turn = self.count(Operation::Write)?;
        let done = part(turn).map_or(bytes.len(), |part| size(part_of(wide(bytes.len()), part)));
        let bytes = bytes.get(..done).unwrap_or(bytes);
        let file = self.file(name)?;
        if !bytes.is_empty() {
            let bytes = bytes.to_vec();
            file.push(Content::Write { at, bytes });
        }
        finish(turn)
    }

    fn set_len(&mut self, name: &str, len: u64) -> Result<(), FileError> {
        let turn = self.count(Operation::SetLen)?;
        let file = self.file(name)?;
        match part(turn) {
            None => file.push(Content::SetLen(len)),
            Some(part) => {
                let old = wide(file.now().len());
                let step = part_of(old.abs_diff(len), part);
                if step > 0 {
                    let to = if len > old {
                        old.saturating_add(step)
                    } else {
                        old.saturating_sub(step)
                    };
                    file.push(Content::SetLen(to));
                }
            }
        }
        finish(turn)
    }

    fn sync(&mut self, name: &str) -> Result<(), FileError> {
        let turn = self.count(Operation::Sync)?;
        let file = self.file(name)?;
        if let Turn::Fail(_) = turn {
            file.abandon();
        } else if turn.done() {
            file.sync();
        }
        finish(turn)
    }

    fn sync_folder(&mut self) -> Result<FolderSync, FileError> {
        if self.rules == Rules::Windows {
            self.alive()?;
            return Ok(FolderSync::NotSupported);
        }
        let turn = self.count(Operation::SyncFolder)?;
        self.names()?;
        if let Turn::Fail(_) = turn {
            self.names.abandon();
        } else if turn.done() {
            self.names.sync();
        }
        finish(turn).map(|()| FolderSync::Done)
    }

    fn sync_parent(&mut self) -> Result<FolderSync, FileError> {
        if self.rules == Rules::Windows {
            self.alive()?;
            return Ok(FolderSync::NotSupported);
        }
        let turn = self.count(Operation::SyncParent)?;
        self.names()?;
        if let Turn::Fail(_) = turn {
            self.folder.abandon();
        } else if turn.done() {
            self.folder.sync();
        }
        finish(turn).map(|()| FolderSync::Done)
    }

    fn delete(&mut self, name: &str) -> Result<(), FileError> {
        let turn = self.count(Operation::Delete)?;
        if !self.names()?.contains_key(name) {
            return Err(not_found());
        }
        if turn.done() {
            self.names.push(Name::Deleted(name.to_owned()));
        }
        finish(turn)
    }

    fn list(&self) -> Result<Vec<Listed>, FileError> {
        self.alive()?;
        let names = self.names()?.into_iter();
        let listed = names.map(|(name, file)| Listed {
            name,
            len: wide(self.content(file).len()),
        });
        Ok(listed.collect())
    }

    fn read(&self, name: &str) -> Result<Vec<u8>, FileError> {
        self.alive()?;
        let file = *self.names()?.get(name).ok_or_else(not_found)?;
        Ok(self.content(file))
    }

    fn lock(&mut self) -> Result<(), FileError> {
        self.alive()?;
        if self.locked {
            return Ok(());
        }
        if !self.names()?.contains_key(LOCK) {
            return Err(not_found());
        }
        if self.rival {
            return Err(lock_held());
        }
        self.locked = true;
        Ok(())
    }
}

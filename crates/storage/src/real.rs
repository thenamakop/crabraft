//! The file operations on real files. This is the only module of the crate that touches them.

#![expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "this module is where the real files are"
)]

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::files::{FileError, FileErrorKind, Files, FolderSync, LOCK, Listed};

/// One node folder on a real file system.
#[derive(Debug)]
pub struct RealFiles {
    folder: PathBuf,
    /// The files with a change that no sync has covered yet. A file stays open from its first
    /// change until its sync has succeeded: Linux promises to report a failed write-back only
    /// to descriptors that were open when the data was written (`fsync(2)`). Closing and
    /// opening again could hide the failure from rule K2.
    changed: BTreeMap<String, File>,
    /// The open `LOCK`, once the lock is taken. Closing it ends the lock.
    lock: Option<File>,
}

impl RealFiles {
    #[must_use]
    pub fn new(folder: impl Into<PathBuf>) -> Self {
        Self {
            folder: folder.into(),
            changed: BTreeMap::new(),
            lock: None,
        }
    }

    /// The open handle of a file that exists, with write access, which Windows also needs for
    /// a sync.
    fn open(&mut self, name: &str) -> Result<&mut File, FileError> {
        match self.changed.entry(name.to_owned()) {
            Entry::Occupied(open) => Ok(open.into_mut()),
            Entry::Vacant(closed) => {
                let file = OpenOptions::new().write(true).open(self.folder.join(name));
                Ok(closed.insert(file.map_err(FileError::from)?))
            }
        }
    }
}

impl Files for RealFiles {
    fn make_folder(&mut self) -> Result<(), FileError> {
        fs::create_dir(&self.folder).map_err(FileError::from)
    }

    fn create(&mut self, name: &str) -> Result<(), FileError> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.folder.join(name))
            .map_err(FileError::from)?;
        self.changed.insert(name.to_owned(), file);
        Ok(())
    }

    fn write(&mut self, name: &str, at: u64, bytes: &[u8]) -> Result<(), FileError> {
        let file = self.open(name)?;
        if bytes.is_empty() {
            return Ok(());
        }
        file.seek(SeekFrom::Start(at)).map_err(FileError::from)?;
        file.write_all(bytes).map_err(FileError::from)
    }

    fn set_len(&mut self, name: &str, len: u64) -> Result<(), FileError> {
        self.open(name)?.set_len(len).map_err(FileError::from)
    }

    fn sync(&mut self, name: &str) -> Result<(), FileError> {
        self.open(name)?.sync_all().map_err(FileError::from)?;
        self.changed.remove(name);
        Ok(())
    }

    fn sync_folder(&mut self) -> Result<FolderSync, FileError> {
        sync_names(&self.folder)
    }

    fn sync_parent(&mut self) -> Result<FolderSync, FileError> {
        sync_names(&parent_of(&self.folder))
    }

    fn delete(&mut self, name: &str) -> Result<(), FileError> {
        self.changed.remove(name);
        fs::remove_file(self.folder.join(name)).map_err(FileError::from)
    }

    fn list(&self) -> Result<Vec<Listed>, FileError> {
        let mut listed = Vec::new();
        for entry in fs::read_dir(&self.folder).map_err(FileError::from)? {
            let entry = entry.map_err(FileError::from)?;
            // Not `entry.metadata()`: on Windows it keeps an old length while a file is open.
            let found = fs::metadata(entry.path())
                // A link to nowhere. An error here would read as "there is no folder".
                .or_else(|error| match error.kind() {
                    std::io::ErrorKind::NotFound => entry.metadata(),
                    _ => Err(error),
                })
                .map_err(FileError::from)?;
            listed.push(Listed {
                name: entry.file_name().to_string_lossy().into_owned(),
                len: if found.is_dir() { 0 } else { found.len() },
            });
        }
        listed.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(listed)
    }

    fn read(&self, name: &str) -> Result<Vec<u8>, FileError> {
        fs::read(self.folder.join(name)).map_err(FileError::from)
    }

    fn lock(&mut self) -> Result<(), FileError> {
        if self.lock.is_some() {
            return Ok(());
        }
        let file = OpenOptions::new()
            .write(true)
            .open(self.folder.join(LOCK))?;
        match file.try_lock() {
            Ok(()) => {
                self.lock = Some(file);
                Ok(())
            }
            Err(TryLockError::WouldBlock) => Err(FileError {
                kind: FileErrorKind::LockHeld,
                message: "the lock is held".to_owned(),
            }),
            Err(TryLockError::Error(error)) => Err(error.into()),
        }
    }
}

/// The folder that holds `folder`. The system resolves it, so this is also right for a bare
/// name, for `.` and for `..`.
fn parent_of(folder: &Path) -> PathBuf {
    folder.join("..")
}

/// Windows has no way to sync a folder, and says nothing about its durability.
fn sync_names(folder: &Path) -> Result<FolderSync, FileError> {
    if cfg!(windows) {
        return Ok(FolderSync::NotSupported);
    }
    File::open(folder)?.sync_all()?;
    Ok(FolderSync::Done)
}

impl From<io::Error> for FileError {
    fn from(error: io::Error) -> Self {
        let kind = match error.kind() {
            io::ErrorKind::NotFound => FileErrorKind::NotFound,
            io::ErrorKind::AlreadyExists => FileErrorKind::AlreadyExists,
            _ => FileErrorKind::Other,
        };
        Self {
            kind,
            message: error.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_parent_of_a_bare_name_is_the_current_folder() {
        let here = fs::canonicalize(".").unwrap();
        assert_eq!(fs::canonicalize(parent_of(Path::new("src"))).unwrap(), here);
    }
}

//! One list of steps for the file operations (Sim 7.6). What it shows must be the same on
//! both systems, on real files and on the simulated disk.

#![expect(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    reason = "tests assert, and the real folders need to be cleared and prepared"
)]

use std::fmt::Debug;
use std::fs;
use std::path::{Path, PathBuf};

use crabraft_storage::disk::{Disk, Rules};
use crabraft_storage::{FileError, FileErrorKind, Files, FolderSync, LOCK, RealFiles};

use FileErrorKind::{AlreadyExists, LockHeld, NotFound};

/// What another user of the same folder does with the lock.
#[derive(Clone, Copy)]
enum Other {
    Locks,
    Leaves,
}

/// A folder of its own for one test, which doesn't exist yet.
fn folder(test: &str) -> PathBuf {
    let parent = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
    if let Err(error) = fs::remove_dir_all(&parent) {
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}");
    }
    fs::create_dir_all(&parent).unwrap();
    parent.join("node")
}

fn taken(files: &mut RealFiles) -> Result<(), FileErrorKind> {
    files.lock().map_err(|error| error.kind)
}

fn names(files: &impl Files) -> Vec<(String, u64)> {
    let listed = files.list().unwrap().into_iter();
    listed.map(|file| (file.name, file.len)).collect()
}

fn kind<T: Debug>(result: Result<T, FileError>) -> FileErrorKind {
    result.unwrap_err().kind
}

fn named(list: &[(&str, u64)]) -> Vec<(String, u64)> {
    let owned = list.iter().map(|&(name, len)| (name.to_owned(), len));
    owned.collect()
}

fn list_of_steps<F: Files>(
    files: &mut F,
    mut other: impl FnMut(&mut F, Other) -> Result<(), FileError>,
) {
    // There is no folder yet.
    assert_eq!(kind(files.list()), NotFound);
    assert_eq!(kind(files.create("a")), NotFound);
    files.make_folder().unwrap();
    assert_eq!(kind(files.make_folder()), AlreadyExists);
    assert_eq!(names(files), []);

    // A missing file.
    assert_eq!(kind(files.read("a")), NotFound);
    assert_eq!(kind(files.write("a", 0, b"x")), NotFound);
    assert_eq!(kind(files.set_len("a", 1)), NotFound);
    assert_eq!(kind(files.sync("a")), NotFound);
    assert_eq!(kind(files.delete("a")), NotFound);

    files.create("a").unwrap();
    assert_eq!(kind(files.create("a")), AlreadyExists);

    // Writing behind the end leaves zeros between. The length shows before a sync.
    files.write("a", 0, b"abc").unwrap();
    files.write("a", 5, b"de").unwrap();
    assert_eq!(files.read("a").unwrap(), b"abc\0\0de");
    assert_eq!(names(files), named(&[("a", 7)]));
    files.write("a", 20, b"").unwrap();
    assert_eq!(names(files), named(&[("a", 7)]));

    // What was cut off doesn't come back when the file grows.
    files.write("a", 1, b"XY").unwrap();
    files.set_len("a", 2).unwrap();
    files.set_len("a", 4).unwrap();
    assert_eq!(files.read("a").unwrap(), b"aX\0\0");

    // A sync without a change is fine, and so is a write after a sync.
    files.sync("a").unwrap();
    files.sync("a").unwrap();
    files.write("a", 4, b"f").unwrap();
    files.sync_folder().unwrap();
    files.sync_parent().unwrap();

    files.create("c").unwrap();
    files.create("b").unwrap();
    assert_eq!(names(files), named(&[("a", 5), ("b", 0), ("c", 0)]));

    // Deleted, and the same name created again.
    files.delete("a").unwrap();
    assert_eq!(kind(files.read("a")), NotFound);
    assert_eq!(names(files), named(&[("b", 0), ("c", 0)]));
    files.create("a").unwrap();
    assert_eq!(files.read("a").unwrap(), b"");

    // Taking the lock never creates its file.
    assert_eq!(kind(files.lock()), NotFound);
    assert_eq!(names(files), named(&[("a", 0), ("b", 0), ("c", 0)]));
    files.create(LOCK).unwrap();
    // While another user holds it, we don't get it.
    other(files, Other::Locks).unwrap();
    assert_eq!(kind(files.lock()), LockHeld);
    other(files, Other::Leaves).unwrap();
    // We get it, a second call is fine, and now the other one doesn't.
    files.lock().unwrap();
    files.lock().unwrap();
    assert_eq!(kind(other(files, Other::Locks)), LockHeld);
}

#[test]
fn real_files_follow_the_list() {
    let folder = folder("real_files_follow_the_list");
    let mut second = None;
    list_of_steps(&mut RealFiles::new(&folder), |_, what| match what {
        Other::Locks => {
            let mut files = RealFiles::new(&folder);
            let locked = files.lock();
            second = Some(files);
            locked
        }
        Other::Leaves => {
            second = None;
            Ok(())
        }
    });
}

#[test]
fn the_simulated_disk_follows_the_list() {
    let rules = if cfg!(windows) {
        Rules::Windows
    } else {
        Rules::Posix
    };
    list_of_steps(&mut Disk::new(rules), |disk, what| {
        disk.rival(matches!(what, Other::Locks))
    });
}

#[test]
fn a_folder_sync_is_not_supported_on_windows() {
    let mut files = RealFiles::new(folder("a_folder_sync_is_not_supported_on_windows"));
    files.make_folder().unwrap();
    let expected = if cfg!(windows) {
        FolderSync::NotSupported
    } else {
        FolderSync::Done
    };
    assert_eq!(files.sync_folder(), Ok(expected));
    assert_eq!(files.sync_parent(), Ok(expected));
}

#[test]
fn a_folder_inside_the_folder_has_length_0() {
    let folder = folder("a_folder_inside_the_folder_has_length_0");
    let mut files = RealFiles::new(&folder);
    files.make_folder().unwrap();
    fs::create_dir(folder.join("inner")).unwrap();
    assert_eq!(names(&files), named(&[("inner", 0)]));
}

#[test]
fn the_lock_ends_when_the_object_is_dropped() {
    let folder = folder("the_lock_ends_when_the_object_is_dropped");
    let mut first = RealFiles::new(&folder);
    first.make_folder().unwrap();
    first.create(LOCK).unwrap();
    assert_eq!(taken(&mut first), Ok(()));
    let mut second = RealFiles::new(&folder);
    assert_eq!(taken(&mut second), Err(FileErrorKind::LockHeld));
    drop(first);
    assert_eq!(taken(&mut second), Ok(()));
}

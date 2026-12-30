//! The lock on the folder of a node, on real files (rule K10).

#![expect(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests assert, prepare real folders, and wait for a real lock"
)]

use std::fs::{self, File};
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use crabraft_storage::{FileErrorKind, Files, LOCK, RealFiles};

/// Set for the second process, which then holds the lock of this folder.
const FOLDER: &str = "CRABRAFT_LOCK_FOLDER";
const HOLDS: &str = "the child holds the lock";
const TWO_PROCESSES: &str = "a_second_process_gets_the_lock_only_after_the_first_was_killed";

/// A folder of its own for one test, which doesn't exist yet.
fn folder(test: &str) -> PathBuf {
    let parent = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
    if let Err(error) = fs::remove_dir_all(&parent) {
        assert_eq!(error.kind(), io::ErrorKind::NotFound, "{error}");
    }
    fs::create_dir_all(&parent).unwrap();
    parent.join("node")
}

fn taken(files: &mut RealFiles) -> Result<(), FileErrorKind> {
    files.lock().map_err(|error| error.kind)
}

/// Kills the second process, also when an assertion fails.
struct Holder(Child);

impl Drop for Holder {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// What the second process does: it takes the lock, says so, and waits to be killed. If the
/// first process goes away instead, its input ends.
fn hold(folder: &Path) {
    let mut files = RealFiles::new(folder);
    files.lock().unwrap();
    println!("{HOLDS}");
    io::stdin().read_line(&mut String::new()).unwrap();
}

#[test]
fn a_second_process_gets_the_lock_only_after_the_first_was_killed() {
    if let Some(folder) = std::env::var_os(FOLDER) {
        hold(Path::new(&folder));
        return;
    }
    let folder = folder(TWO_PROCESSES);
    let mut files = RealFiles::new(&folder);
    files.make_folder().unwrap();
    files.create(LOCK).unwrap();

    let child = Command::new(std::env::current_exe().unwrap())
        .args([TWO_PROCESSES, "--exact", "--nocapture"])
        .env(FOLDER, &folder)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut child = Holder(child);
    let mut lines = BufReader::new(child.0.stdout.take().unwrap()).lines();
    assert!(
        lines.any(|line| line.unwrap().contains(HOLDS)),
        "the second process never said that it holds the lock"
    );
    assert_eq!(taken(&mut files), Err(FileErrorKind::LockHeld));

    drop(child);
    // Windows frees the locks of a process some time after it has ended.
    let lock = File::options().write(true).open(folder.join(LOCK)).unwrap();
    lock.lock().unwrap();
    drop(lock);
    assert_eq!(taken(&mut files), Ok(()));
}

#[test]
fn taking_the_lock_never_creates_the_file() {
    let mut files = RealFiles::new(folder("taking_the_lock_never_creates_the_file"));
    files.make_folder().unwrap();
    assert_eq!(taken(&mut files), Err(FileErrorKind::NotFound));
    assert_eq!(files.list(), Ok(Vec::new()));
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

//! Write-ahead log, recovery and snapshots.

// The server runs this crate, so it never panics on purpose.
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::todo,
        clippy::unimplemented,
        clippy::unreachable,
        clippy::unwrap_used
    )
)]
#![cfg_attr(test, allow(clippy::disallowed_macros))]

mod create;
pub mod disk;
mod files;
pub mod format;
mod log;
mod mem;
mod process;
mod real;
mod record;
mod recovery;
mod refusal;

pub use create::{create, fingerprint};
pub use files::{FileError, FileErrorKind, Files, FolderSync, LOCK, Listed};
pub use log::{BadSettings, Log, LogSettings};
pub use mem::{LogOp, MemLog, StorageError};
pub use process::{After, Crashed, Failed, Operation, Planned, Process, Turn, part_of};
pub use real::RealFiles;
pub use record::{Body, Record, Rule, SnapshotKind, replay};
pub use recovery::{Found, Identity, decide, recover, segment_id};
pub use refusal::{Cause, CreateError, OpenError, Reason, Refusal, StorageFailed};

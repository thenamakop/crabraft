//! Write-ahead log, recovery and snapshots.

mod mem;
mod record;

pub use mem::{LogOp, MemLog, StorageError};
pub use record::{Body, Record, SnapshotKind, replay};

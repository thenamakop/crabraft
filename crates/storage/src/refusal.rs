//! Why a node doesn't start, or stops (Raft design 13.9).

use std::fmt;

use crabraft_core::{ConfigError, LogIndex, Term};

use crate::files::FileError;
use crate::process::Operation;
use crate::record::Rule;
use crate::recovery::Identity;

/// The reasons F1 to F12, with what their first line needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reason {
    /// F1.
    NoData,
    /// F2.
    LockMissing,
    /// F3.
    InUse,
    /// F4, when nothing can have been promised.
    Unfinished,
    /// F4, when the node may have been used.
    StartDamaged,
    /// F5.
    Format { magic: [u8; 8], version: u16 },
    /// F6.
    OtherNode {
        found: Identity,
        configured: Identity,
    },
    /// F7.
    SegmentMissing(u64),
    /// F8, with the number of the damaged record.
    Damaged(u64),
    /// F9.
    Undecodable(u64),
    /// F10.
    Contradiction(u64, Rule),
    /// F11, with the number of the snapshot file.
    Snapshot(u64),
    /// F12.
    Unreadable(FileError),
}

impl Reason {
    /// The number of the reason in the design, such as `F8`.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::NoData => "F1",
            Self::LockMissing => "F2",
            Self::InUse => "F3",
            Self::Unfinished | Self::StartDamaged => "F4",
            Self::Format { .. } => "F5",
            Self::OtherNode { .. } => "F6",
            Self::SegmentMissing(_) => "F7",
            Self::Damaged(_) => "F8",
            Self::Undecodable(_) => "F9",
            Self::Contradiction(..) => "F10",
            Self::Snapshot(_) => "F11",
            Self::Unreadable(_) => "F12",
        }
    }
}

/// A node that doesn't start. Nothing in its folder was changed (rule K11).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub reason: Reason,
    /// The name inside the folder, empty for the folder itself.
    pub file: String,
    pub offset: Option<u64>,
    /// The number that the record has or should have.
    pub record: Option<u64>,
    pub expected: String,
    pub found: String,
    /// The last index and term of what was read, `None` if nothing was. The term is not known
    /// if the entries below the first segment were deleted.
    pub last_good: Option<(LogIndex, Option<Term>)>,
}

impl Refusal {
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        20
    }

    /// The first line of the message, as in the table of Raft design 13.9.
    #[must_use]
    pub fn first_line(&self, folder: &str) -> String {
        match &self.reason {
            Reason::NoData => format!(
                "no data in {folder}. If the create command never reported success for this \
                 node, run it. If it ever did, this node's data is gone: don't create it again"
            ),
            Reason::LockMissing => "LOCK is missing but the log is complete. Make sure that no \
                                    process uses this folder, then create an empty file named \
                                    LOCK"
                .to_owned(),
            Reason::InUse => format!("another process is using {folder}"),
            Reason::Unfinished => "creation didn't finish. If the create command never reported \
                                   success, run it again. If it ever did, this node's data is \
                                   gone: don't create it again"
                .to_owned(),
            Reason::StartDamaged => "the start of segment 1 is damaged or isn't a crabraft log. \
                                     This node may have been used, so it can't be created again"
                .to_owned(),
            Reason::Format { magic, version } => format!(
                "{} has format {} {version}, this program needs crabraft 1",
                self.file,
                String::from_utf8_lossy(magic)
            ),
            Reason::OtherNode { found, configured } => {
                format!("this folder belongs to {found}, but the configuration says {configured}")
            }
            Reason::SegmentMissing(segment) => {
                format!("segment {segment} is missing or its header is damaged")
            }
            Reason::Damaged(record) => {
                format!("record {record} is damaged, but valid data follows it")
            }
            Reason::Undecodable(record) => {
                format!("record {record} has a right checksum but an unknown type or content")
            }
            Reason::Contradiction(record, rule) => {
                format!("record {record} doesn't follow from the records before it: {rule}")
            }
            Reason::Snapshot(number) => format!("snapshot {number} is missing or damaged"),
            Reason::Unreadable(error) => {
                let file = if self.file.is_empty() {
                    folder
                } else {
                    &self.file
                };
                format!("reading {file} failed: {error}")
            }
        }
    }

    /// Everything that a refused start prints.
    #[must_use]
    pub fn report(&self, folder: &str) -> String {
        fn or_none(value: Option<u64>) -> String {
            value.map_or_else(|| "none".to_owned(), |value| value.to_string())
        }
        let file = if self.file.is_empty() {
            folder.to_owned()
        } else {
            format!("{folder}/{}", self.file)
        };
        let last_good = self.last_good.map_or_else(
            || "none".to_owned(),
            |(index, term)| {
                let term = term.map_or_else(|| "unknown".to_owned(), |term| term.0.to_string());
                format!("{} {term}", index.0)
            },
        );
        format!(
            "{}\n\
             reason: {}\n\
             file: {file}\n\
             byte offset: {}\n\
             record number: {}\n\
             expected: {}\n\
             found: {}\n\
             last good index and term: {last_good}\n\
             why the node doesn't go on: it may have promised something that it can no longer \
             prove\n\
             next steps: keep the folder; check that a majority of the cluster runs; never start \
             this node id with an empty or copied folder\n",
            self.first_line(folder),
            self.reason.code(),
            or_none(self.offset),
            or_none(self.record),
            self.expected,
            self.found,
        )
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let members: Vec<String> = self.members.iter().map(|id| id.0.to_string()).collect();
        write!(
            f,
            "node {} of cluster {} with members {}",
            self.node.0,
            self.cluster,
            members.join(",")
        )
    }
}

/// Why storage failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cause {
    Operation(Operation, FileError),
    /// The folder couldn't be listed, or a file couldn't be read.
    Read(FileError),
    /// The lock couldn't be taken, and nobody holds it.
    Lock(FileError),
    /// The content is larger than a record.
    DoesNotFit,
    /// A record number, a segment id or a length would be above the largest number.
    Overflow,
}

/// Why a node doesn't start.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OpenError {
    /// Nothing was changed.
    #[error("the node can't start: {0:?}")]
    Refused(Box<Refusal>),
    /// The repair of a start failed. The node stops as after any failed write (rule K2).
    #[error(transparent)]
    Failed(StorageFailed),
}

/// Storage failed. The node stops, and nothing is tried again (rule K2).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("storage failed at {file}: {cause:?}")]
pub struct StorageFailed {
    pub file: String,
    pub cause: Cause,
}

impl StorageFailed {
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        21
    }
}

/// Why a node wasn't created.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CreateError {
    /// The member list is wrong. Nothing was touched.
    #[error(transparent)]
    Members(ConfigError),
    /// Another process holds the lock.
    #[error("another process is using the folder")]
    InUse,
    /// The folder may have held a vote (rule N3). Nothing was changed.
    #[error("the folder already holds data: {found}")]
    Used { found: String },
    /// An operation failed. Creating again is safe: it is refused only if the created record
    /// can be read.
    #[error(transparent)]
    Failed(#[from] StorageFailed),
    /// A sync of the folder or of its parent failed. The folder has to be deleted before
    /// creating again (Raft design 13.8).
    #[error(transparent)]
    NotDurable(StorageFailed),
}

impl CreateError {
    /// The exit code of the create command, `None` for a wrong member list.
    // TODO: Phase 7 gives a wrong member list the code of other configuration errors.
    #[must_use]
    pub fn exit_code(&self) -> Option<u8> {
        match self {
            Self::Members(_) => None,
            Self::InUse | Self::Used { .. } => Some(20),
            Self::Failed(failed) | Self::NotDurable(failed) => Some(failed.exit_code()),
        }
    }

    /// What the create command prints. Only it ever advises deleting a folder.
    #[must_use]
    pub fn message(&self, folder: &str) -> String {
        match self {
            Self::Members(error) => error.to_string(),
            Self::InUse => format!("another process is using {folder}"),
            Self::Used { found } => {
                format!("{folder} already holds data: {found}. Nothing was changed")
            }
            Self::Failed(failed) => failed.to_string(),
            Self::NotDurable(_) => format!(
                "couldn't make {folder} durable. Delete the folder, then run the create command \
                 again"
            ),
        }
    }
}

//! Sans-IO Raft consensus core.

#![no_std]
// The core never panics on purpose (Raft design 7.1).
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

extern crate alloc;

mod config;
mod error;
mod message;
mod node;
mod step;
mod types;

pub use config::{Config, ConfigError, check_members};
pub use error::{Error, StopReason};
pub use message::{AppendOutcome, Body, Message, Round};
pub use node::{Node, Progress, Ready, Role, Status};
pub use step::{Reason, Stepped};
pub use types::{
    ENTRY_OVERHEAD, ENVELOPE_OVERHEAD, Entry, HardState, Log, LogIndex, MAX_COMMAND_BYTES,
    MAX_FRAME_BYTES, MAX_MEMBERS, NodeId, Payload, Restored, SnapshotMeta, Term,
};

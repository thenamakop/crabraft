//! The log: what a start decides (Raft design 13.6), on folders that are built byte by byte.

#![expect(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::result_large_err,
    reason = "tests assert, the real folders need to be cleared, built and read, and a refusal is large"
)]

mod chains;
mod create;
mod damage;
mod folders;
mod recovery;
mod refusals;
mod restart;
mod walk;
mod writing;

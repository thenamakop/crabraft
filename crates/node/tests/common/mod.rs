//! An exit that keeps what leaves the node, and nodes on simulated disks.

use crabraft_core::{Config, Message};
use crabraft_node::{Answer, Exit, Node, RequestId, StartFailed};
use crabraft_storage::disk::{Disk, holding};
use crabraft_storage::format::MOST_ENTRY_BYTES;
use crabraft_storage::{Identity, LogSettings, Record};

#[derive(Debug, Default)]
pub struct Sink {
    pub sent: Vec<Message>,
    pub answers: Vec<(RequestId, Answer)>,
}

impl Exit for Sink {
    fn send(&mut self, message: Message) {
        self.sent.push(message);
    }

    fn answer(&mut self, request: RequestId, answer: Answer) {
        self.answers.push((request, answer));
    }
}

fn identity(config: &Config) -> Identity {
    Identity {
        cluster: 1,
        node: config.id,
        members: config.members.clone(),
    }
}

/// The disk of a node that was never started.
pub fn fresh(config: &Config) -> Disk {
    with(config, &[])
}

/// The disk of a node whose log holds these records.
pub fn with(config: &Config, records: &[Record]) -> Disk {
    holding(&identity(config), records).unwrap()
}

/// Nothing rolls over, and no `Ready` of these tests is split.
#[expect(
    clippy::result_large_err,
    reason = "the disk comes back with the error"
)]
pub fn try_start(disk: Disk, config: Config) -> Result<Node<Disk>, StartFailed<Disk>> {
    let settings = LogSettings::new(u64::MAX, MOST_ENTRY_BYTES).unwrap();
    let seed = config.id.0;
    Node::start(disk, &identity(&config), settings, config, seed)
}

pub fn start(disk: Disk, config: Config) -> Node<Disk> {
    try_start(disk, config).unwrap()
}

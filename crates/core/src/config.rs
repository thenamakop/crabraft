//! The configuration of the core and its limits (Raft design 4).

use alloc::vec::Vec;

use crate::types::{
    ENTRY_OVERHEAD, ENVELOPE_OVERHEAD, MAX_COMMAND_BYTES, MAX_FRAME_BYTES, MAX_MEMBERS, NodeId,
};

/// Checked when a node is built.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub id: NodeId,
    /// All node ids, sorted.
    pub members: Vec<NodeId>,
    /// The election timeout is drawn from this value up to twice it, minus 1.
    pub election_ticks: u64,
    pub heartbeat_ticks: u64,
    /// The switch for `PreVote` and `CheckQuorum`.
    pub stability_checks: bool,
    pub max_batch_bytes: u64,
    pub max_batch_entries: u64,
}

/// Which limit a configuration breaks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("there is no member")]
    NoMembers,
    #[error("there are more than 9 members")]
    TooManyMembers,
    #[error("a member appears twice")]
    DuplicateMember,
    #[error("the members are not sorted")]
    UnsortedMembers,
    #[error("the node's id is not a member")]
    NotAMember,
    #[error("heartbeat_ticks is 0")]
    HeartbeatTicks,
    #[error("election_ticks is not more than twice heartbeat_ticks")]
    ElectionTicks,
    #[error("max_batch_bytes can't hold one entry with the largest command")]
    BatchBytesTooSmall,
    #[error("max_batch_bytes doesn't fit in a frame")]
    BatchBytesTooLarge,
    #[error("max_batch_entries is 0")]
    BatchEntries,
}

/// The limits on a member list and on the node's own id. Creating a node checks them too.
///
/// # Errors
/// The first limit that is broken.
pub fn check_members(id: NodeId, members: &[NodeId]) -> Result<(), ConfigError> {
    let pairs = || members.iter().zip(members.iter().skip(1));
    first_broken(&[
        (members.is_empty(), ConfigError::NoMembers),
        (members.len() > MAX_MEMBERS, ConfigError::TooManyMembers),
        (pairs().any(|(a, b)| a == b), ConfigError::DuplicateMember),
        (pairs().any(|(a, b)| a > b), ConfigError::UnsortedMembers),
        (!members.contains(&id), ConfigError::NotAMember),
    ])
}

fn first_broken(limits: &[(bool, ConfigError)]) -> Result<(), ConfigError> {
    limits
        .iter()
        .find(|(is_broken, _)| *is_broken)
        .map_or(Ok(()), |&(_, error)| Err(error))
}

impl Config {
    pub(crate) fn check(&self) -> Result<(), ConfigError> {
        check_members(self.id, &self.members)?;
        let smallest = MAX_COMMAND_BYTES.saturating_add(ENTRY_OVERHEAD);
        let largest = MAX_FRAME_BYTES.saturating_sub(ENVELOPE_OVERHEAD);
        first_broken(&[
            (self.heartbeat_ticks == 0, ConfigError::HeartbeatTicks),
            (
                self.election_ticks <= self.heartbeat_ticks.saturating_mul(2),
                ConfigError::ElectionTicks,
            ),
            (
                self.max_batch_bytes < smallest,
                ConfigError::BatchBytesTooSmall,
            ),
            (
                self.max_batch_bytes > largest,
                ConfigError::BatchBytesTooLarge,
            ),
            (self.max_batch_entries == 0, ConfigError::BatchEntries),
        ])
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use super::*;

    fn valid() -> Config {
        Config {
            id: NodeId(1),
            members: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_ticks: 3,
            heartbeat_ticks: 1,
            stability_checks: true,
            max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
            max_batch_entries: 1,
        }
    }

    fn refused(change: impl FnOnce(&mut Config), error: ConfigError) {
        let mut config = valid();
        change(&mut config);
        assert_eq!(config.check(), Err(error));
    }

    fn members(count: u64) -> Vec<NodeId> {
        (1..=count).map(NodeId).collect()
    }

    #[test]
    fn the_limits_themselves_are_allowed() {
        assert_eq!(valid().check(), Ok(()));
        let mut config = valid();
        config.members = members(9);
        config.max_batch_bytes = MAX_FRAME_BYTES - ENVELOPE_OVERHEAD;
        assert_eq!(config.check(), Ok(()));
    }

    #[test]
    fn no_members() {
        refused(|c| c.members.clear(), ConfigError::NoMembers);
    }

    #[test]
    fn ten_members() {
        refused(|c| c.members = members(10), ConfigError::TooManyMembers);
    }

    #[test]
    fn a_duplicate_member() {
        refused(
            |c| c.members = vec![NodeId(1), NodeId(1)],
            ConfigError::DuplicateMember,
        );
    }

    #[test]
    fn unsorted_members() {
        refused(
            |c| c.members = vec![NodeId(2), NodeId(1)],
            ConfigError::UnsortedMembers,
        );
    }

    #[test]
    fn an_id_that_is_no_member() {
        refused(|c| c.id = NodeId(4), ConfigError::NotAMember);
    }

    #[test]
    fn no_heartbeat_ticks() {
        refused(|c| c.heartbeat_ticks = 0, ConfigError::HeartbeatTicks);
    }

    #[test]
    fn an_election_timeout_of_two_heartbeats() {
        refused(|c| c.election_ticks = 2, ConfigError::ElectionTicks);
    }

    #[test]
    fn a_batch_smaller_than_the_largest_entry() {
        refused(|c| c.max_batch_bytes -= 1, ConfigError::BatchBytesTooSmall);
    }

    #[test]
    fn a_batch_that_does_not_fit_in_a_frame() {
        let too_large = MAX_FRAME_BYTES - ENVELOPE_OVERHEAD + 1;
        refused(
            |c| c.max_batch_bytes = too_large,
            ConfigError::BatchBytesTooLarge,
        );
    }

    #[test]
    fn a_batch_of_no_entries() {
        refused(|c| c.max_batch_entries = 0, ConfigError::BatchEntries);
    }
}

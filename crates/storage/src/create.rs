//! Creating a node, and its identity (Raft design 13.8).

use crabraft_core::NodeId;

use crate::format::VERSION;

/// The fingerprint of a cluster, shown as 8 hex digits (N1). The order of the members doesn't
/// matter.
#[must_use]
pub fn fingerprint(cluster: u64, members: &[NodeId]) -> u32 {
    let mut sorted = members.to_vec();
    sorted.sort_unstable();
    let mut bytes = cluster.to_le_bytes().to_vec();
    bytes.extend(VERSION.to_le_bytes());
    bytes.extend(sorted.iter().flat_map(|id| id.0.to_le_bytes()));
    crc32c::crc32c(&bytes)
}

//! Creating a node: its fingerprint, its operations and crash points, and what it refuses
//! (Raft design 13.8 and 14).

use crabraft_core::NodeId;
use crabraft_storage::fingerprint;

#[test]
fn the_fingerprint_is_that_of_the_design() {
    let members = |ids: &[u64]| ids.iter().map(|&id| NodeId(id)).collect::<Vec<_>>();
    // Calculated outside this crate. The first one has a leading zero.
    for (cluster, ids, expected) in [
        (7, &[1, 2, 3][..], "0948d094"),
        (7, &[3, 1, 2], "0948d094"),
        (7, &[1], "6750c577"),
        (0x0102_0304_0506_0708, &[1, 2, 3, 4, 5], "3ee5254e"),
    ] {
        let found = format!("{:08x}", fingerprint(cluster, &members(ids)));
        assert_eq!(found, expected, "cluster {cluster}, members {ids:?}");
    }
}

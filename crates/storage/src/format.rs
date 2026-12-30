//! The bytes of a record (Raft design 13.1 to 13.3). All fixed fields are little-endian.

use crabraft_core::{
    ENTRY_OVERHEAD, ENVELOPE_OVERHEAD, Entry, HardState, LogIndex, MAX_COMMAND_BYTES, MAX_MEMBERS,
    NodeId, Term,
};

use crate::record::SnapshotKind;

/// The largest record.
pub const MAX_RECORD_BYTES: u64 = 4 << 20;
/// The most that the entries of one record can be, the value for `max_batch_bytes`.
pub const MOST_ENTRY_BYTES: u64 = MAX_RECORD_BYTES - ENVELOPE_OVERHEAD;
#[expect(
    clippy::disallowed_macros,
    reason = "checked when the crate is compiled"
)]
const _: () = assert!(MAX_COMMAND_BYTES + ENTRY_OVERHEAD <= MOST_ENTRY_BYTES);

/// The length of the fields that every record starts with.
const FIXED: usize = 50;
const MAGIC: [u8; 8] = *b"crabraft";
const VERSION: u16 = 1;

/// Where a record is. It is stored in the record and covered by its checksum (rule K7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Place {
    pub segment: u64,
    /// The offset of the record in the file of its segment.
    pub position: u64,
    /// One higher than the record before it, across segments.
    pub sequence: u64,
}

/// A snapshot file and the last entry that it covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotRef {
    pub index: LogIndex,
    pub term: Term,
    /// The number of the file.
    pub file: u64,
    pub len: u64,
    /// The CRC32C of the file.
    pub checksum: u32,
}

/// The first record of every segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub cluster: u64,
    pub node: NodeId,
    pub members: Vec<NodeId>,
    pub snapshot: Option<SnapshotRef>,
    pub last_index: LogIndex,
    pub last_term: Term,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Content {
    Header(Header),
    Created,
    /// New entries, or none if only the term or the vote changed.
    Entries(Vec<Entry>),
    /// The last record of a full segment.
    Link {
        next: u64,
    },
    Snapshot {
        kind: SnapshotKind,
        file: SnapshotRef,
    },
}

/// The content is larger than a record, or has more members than a cluster can.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the content doesn't fit in a record")]
pub struct DoesNotFit;

/// The bytes of one record, with the term and the vote of the moment it is written.
///
/// # Errors
/// [`DoesNotFit`].
pub fn encode(
    place: Place,
    hard_state: HardState,
    content: &Content,
) -> Result<Vec<u8>, DoesNotFit> {
    let (kind, body) = body(content)?;
    let length = u32::try_from(FIXED.saturating_add(body.len()))
        .ok()
        .filter(|&length| u64::from(length) <= MAX_RECORD_BYTES)
        .ok_or(DoesNotFit)?
        .to_le_bytes();
    // Everything behind the checksum.
    let after = [
        &place.segment.to_le_bytes()[..],
        &place.position.to_le_bytes(),
        &place.sequence.to_le_bytes(),
        &[kind],
        &hard_state.term.0.to_le_bytes(),
        &[u8::from(hard_state.vote.is_some())],
        &hard_state.vote.map_or(0, |node| node.0).to_le_bytes(),
        &body,
    ]
    .concat();
    let checksum = checksum(&length, &after).to_le_bytes();
    Ok([&length[..], &checksum, &after].concat())
}

/// CRC32C over the length field and everything behind the checksum (rule K6).
fn checksum(length: &[u8], after: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(length), after)
}

fn body(content: &Content) -> Result<(u8, Vec<u8>), DoesNotFit> {
    Ok(match content {
        Content::Header(header) => (1, header_body(header)?),
        Content::Created => (2, Vec::new()),
        Content::Entries(entries) => {
            let list = postcard::to_allocvec(entries).map_err(|_| DoesNotFit)?;
            (3, list)
        }
        Content::Link { next } => (4, next.to_le_bytes().to_vec()),
        Content::Snapshot { kind, file } => {
            let kind = match kind {
                SnapshotKind::Install => 1,
                SnapshotKind::Compact => 2,
            };
            (5, [&[kind][..], &reference(file)].concat())
        }
    })
}

/// The 36 bytes of a snapshot reference.
fn reference(snapshot: &SnapshotRef) -> Vec<u8> {
    [
        &snapshot.index.0.to_le_bytes()[..],
        &snapshot.term.0.to_le_bytes(),
        &snapshot.file.to_le_bytes(),
        &snapshot.len.to_le_bytes(),
        &snapshot.checksum.to_le_bytes(),
    ]
    .concat()
}

fn header_body(header: &Header) -> Result<Vec<u8>, DoesNotFit> {
    let members = u8::try_from(header.members.len())
        .ok()
        .filter(|&members| usize::from(members) <= MAX_MEMBERS)
        .ok_or(DoesNotFit)?;
    let mut body = [
        &MAGIC[..],
        &VERSION.to_le_bytes(),
        &header.cluster.to_le_bytes(),
        &header.node.0.to_le_bytes(),
        &[members],
    ]
    .concat();
    for slot in 0..MAX_MEMBERS {
        let member = header.members.get(slot).map_or(0, |node| node.0);
        body.extend(member.to_le_bytes());
    }
    match &header.snapshot {
        Some(snapshot) => {
            body.push(1);
            body.extend(reference(snapshot));
        }
        // No snapshot: the byte and the 36 behind it are zero.
        None => body.extend([0; 37]),
    }
    body.extend(header.last_index.0.to_le_bytes());
    body.extend(header.last_term.0.to_le_bytes());
    Ok(body)
}

#[cfg(test)]
mod tests {
    use std::fmt::Write;

    use crabraft_core::Payload;

    use super::*;

    const CLUSTER: u64 = 0x0102_0304_0506_0708;
    const SNAPSHOT: SnapshotRef = SnapshotRef {
        index: LogIndex(7),
        term: Term(2),
        file: 1,
        len: 9,
        checksum: 0xE306_9283,
    };

    // The expected bytes come from a second implementation of Raft 13.2 that doesn't use
    // this code.
    const HEADER: &str = "ca000000be515a5c0100000000000000000000000000000001000000000000000100000000000000000000000000000000006372616272616674010008070605040302010200000000000000030100000000000000020000000000000003000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";
    const HEADER_WITH_SNAPSHOT: &str = "ca00000090e762fa030000000000000000000000000000001500000000000000010500000000000000010300000000000000637261627261667401000807060504030201020000000000000003010000000000000002000000000000000300000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010700000000000000020000000000000001000000000000000900000000000000839206e309000000000000000400000000000000";
    const CREATED: &str = "32000000cb99d61e0100000000000000ca000000000000000200000000000000020000000000000000000000000000000000";
    const ENTRIES: &str = "3f000000640f4fa10100000000000000fc00000000000000030000000000000003030000000000000001020000000000000002ac020200ad02030103616263";
    const NO_ENTRIES: &str = "330000003c3d8b610100000000000000fc00000000000000030000000000000003040000000000000000000000000000000000";
    const LINK: &str = "3a000000d860d7b00100000000000000fc0000000000000003000000000000000403000000000000000102000000000000000200000000000000";
    const COMPACT: &str = "570000009d66e9850100000000000000fc000000000000000300000000000000050300000000000000010200000000000000020700000000000000020000000000000001000000000000000900000000000000839206e3";
    const INSTALL: &str = "570000008a82aa810100000000000000fc000000000000000300000000000000050300000000000000010200000000000000010700000000000000020000000000000001000000000000000900000000000000839206e3";

    fn hex(bytes: &[u8]) -> String {
        let mut hex = String::new();
        for byte in bytes {
            write!(hex, "{byte:02x}").unwrap();
        }
        hex
    }

    fn place(segment: u64, position: u64, sequence: u64) -> Place {
        Place {
            segment,
            position,
            sequence,
        }
    }

    fn state(term: u64, vote: Option<u64>) -> HardState {
        HardState {
            term: Term(term),
            vote: vote.map(NodeId),
        }
    }

    fn header(snapshot: Option<SnapshotRef>, last_index: u64, last_term: u64) -> Content {
        Content::Header(Header {
            cluster: CLUSTER,
            node: NodeId(2),
            members: vec![NodeId(1), NodeId(2), NodeId(3)],
            snapshot,
            last_index: LogIndex(last_index),
            last_term: Term(last_term),
        })
    }

    fn entry(index: u64, term: u64, payload: Payload) -> Entry {
        Entry {
            index: LogIndex(index),
            term: Term(term),
            payload,
        }
    }

    /// The record at position 252, the third one, in term 3 with a vote for node 2.
    fn third(content: &Content) -> String {
        let bytes = encode(place(1, 252, 3), state(3, Some(2)), content);
        hex(&bytes.unwrap())
    }

    #[test]
    fn the_bytes_of_a_header() {
        let new = encode(place(1, 0, 1), state(0, None), &header(None, 0, 0)).unwrap();
        assert_eq!(new.len(), 202);
        assert_eq!(hex(&new), HEADER);
        let later = header(Some(SNAPSHOT), 9, 4);
        let later = encode(place(3, 0, 21), state(5, Some(3)), &later).unwrap();
        assert_eq!(later.len(), 202);
        assert_eq!(hex(&later), HEADER_WITH_SNAPSHOT);
    }

    #[test]
    fn the_bytes_of_the_created_record() {
        let bytes = encode(place(1, 202, 2), state(0, None), &Content::Created).unwrap();
        assert_eq!(bytes.len(), 50);
        assert_eq!(hex(&bytes), CREATED);
    }

    #[test]
    fn the_bytes_of_entries() {
        let entries = Content::Entries(vec![
            entry(300, 2, Payload::Noop),
            entry(301, 3, Payload::Command(b"abc".to_vec())),
        ]);
        assert_eq!(third(&entries), ENTRIES);
        let none = Content::Entries(Vec::new());
        let bytes = encode(place(1, 252, 3), state(4, None), &none).unwrap();
        assert_eq!(hex(&bytes), NO_ENTRIES);
    }

    #[test]
    fn the_bytes_of_a_link() {
        assert_eq!(third(&Content::Link { next: 2 }), LINK);
    }

    #[test]
    fn the_bytes_of_a_snapshot() {
        for (kind, bytes) in [
            (SnapshotKind::Compact, COMPACT),
            (SnapshotKind::Install, INSTALL),
        ] {
            let file = SNAPSHOT;
            let found = third(&Content::Snapshot { kind, file });
            assert_eq!(found, bytes, "{kind:?}");
            assert_eq!(found.len(), 2 * 87);
        }
    }

    #[test]
    fn a_new_segment_1_has_252_bytes() {
        let first = encode(place(1, 0, 1), state(0, None), &header(None, 0, 0)).unwrap();
        let second = encode(place(1, 202, 2), state(0, None), &Content::Created).unwrap();
        assert_eq!(first.len() + second.len(), 252);
    }

    #[test]
    fn the_largest_entry_keeps_to_its_overhead() {
        let command = vec![0; usize::try_from(MAX_COMMAND_BYTES).unwrap()];
        let largest = entry(u64::MAX, u64::MAX, Payload::Command(command));
        let counted = largest.counted_bytes();
        let entries = Content::Entries(vec![largest]);
        let record = encode(place(1, 252, 3), state(3, Some(2)), &entries).unwrap();
        // The list of one entry adds its length, one byte.
        let entry = u64::try_from(record.len() - FIXED - 1).unwrap();
        assert!(entry <= counted, "{entry} bytes, counted as {counted}");
        assert!(entry > MAX_COMMAND_BYTES);
    }

    #[test]
    fn what_does_not_fit_is_refused() {
        let large = vec![0; usize::try_from(MAX_RECORD_BYTES).unwrap()];
        let entries = Content::Entries(vec![entry(1, 1, Payload::Command(large))]);
        assert_eq!(
            encode(place(1, 252, 3), state(1, None), &entries),
            Err(DoesNotFit)
        );
        let Content::Header(mut header) = header(None, 0, 0) else {
            unreachable!()
        };
        header.members = (1..=10).map(NodeId).collect();
        let header = Content::Header(header);
        assert_eq!(
            encode(place(1, 0, 1), state(0, None), &header),
            Err(DoesNotFit)
        );
    }
}

//! The bytes of a record (Raft design 13.1 to 13.3). All fixed fields are little-endian.

use crabraft_core::{
    ENTRY_OVERHEAD, ENVELOPE_OVERHEAD, Entry, HardState, LogIndex, MAX_COMMAND_BYTES, MAX_MEMBERS,
    NodeId, Term,
};

use crate::record::SnapshotKind;

/// The largest record.
pub const MAX_RECORD_BYTES: u64 = 4 << 20;
/// The most that the entries of one record can count, and the largest `record_bytes`.
pub const MOST_ENTRY_BYTES: u64 = MAX_RECORD_BYTES - ENVELOPE_OVERHEAD;
#[expect(
    clippy::disallowed_macros,
    reason = "checked when the crate is compiled"
)]
const _: () = assert!(MAX_COMMAND_BYTES + ENTRY_OVERHEAD <= MOST_ENTRY_BYTES);

/// The length of the fields that every record starts with.
const FIXED: usize = 50;
const MAGIC: [u8; 8] = *b"crabraft";
pub(crate) const VERSION: u16 = 1;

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

/// Why the bytes at an offset are no record of this log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Broken {
    /// Below 50, above [`MAX_RECORD_BYTES`], or more than the file holds (rule K6).
    Length,
    Checksum,
    /// A record of another segment (rule K7, as the next two).
    Segment,
    Position,
    Sequence,
}

/// A record whose length, checksum, place and number are right. See [`content`] for the rest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    pub len: u64,
    pub sequence: u64,
    kind: u8,
    term: u64,
    voted: u8,
    vote: u64,
    body: &'a [u8],
}

/// Why a record with a right checksum can't be read. Such a record is no damage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Undecodable {
    /// A header of another format. The magic number and the version keep their positions.
    OtherFormat { magic: [u8; 8], version: u16 },
    /// A type or a content that this version doesn't know.
    Unknown,
}

/// Reads fields from the front of a slice.
struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn bytes<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*head)
    }

    fn u8(&mut self) -> Option<u8> {
        self.bytes().map(|[byte]| byte)
    }

    fn u64(&mut self) -> Option<u64> {
        self.bytes().map(u64::from_le_bytes)
    }
}

/// The record at the offset `at` of the file of `segment`. `sequence` is the number that it
/// has to have, `None` for the first record that is read.
///
/// # Errors
/// The first condition that fails, in the order of [`Broken`].
pub fn frame(
    file: &[u8],
    at: u64,
    segment: u64,
    sequence: Option<u64>,
) -> Result<Frame<'_>, Broken> {
    let start = usize::try_from(at).ok();
    let rest = start.and_then(|at| file.get(at..)).unwrap_or_default();
    frame_of(rest, at, segment, sequence)
}

/// Like [`frame`], for bytes that stand, or are to stand, at the offset `at`, without the
/// file in front of them.
///
/// # Errors
/// As [`frame`].
pub fn frame_of(
    rest: &[u8],
    at: u64,
    segment: u64,
    sequence: Option<u64>,
) -> Result<Frame<'_>, Broken> {
    let fixed = rest.first_chunk::<FIXED>().ok_or(Broken::Length)?;
    // All fields are inside the fixed bytes, so none of the reads comes up short.
    let mut fields = Reader(fixed);
    let length = fields.bytes::<4>().unwrap_or_default();
    let stored = u32::from_le_bytes(fields.bytes().unwrap_or_default());
    let found_segment = fields.u64().unwrap_or_default();
    let position = fields.u64().unwrap_or_default();
    let number = fields.u64().unwrap_or_default();
    let kind = fields.u8().unwrap_or_default();
    let term = fields.u64().unwrap_or_default();
    let voted = fields.u8().unwrap_or_default();
    let vote = fields.u64().unwrap_or_default();

    let len = u32::from_le_bytes(length);
    let len_fits = usize::try_from(len)
        .ok()
        .filter(|&len| len >= FIXED && u64::try_from(len).is_ok_and(|len| len <= MAX_RECORD_BYTES));
    let record = len_fits
        .and_then(|len| rest.get(..len))
        .ok_or(Broken::Length)?;
    if checksum(&length, record.get(8..).unwrap_or_default()) != stored {
        return Err(Broken::Checksum);
    }
    if found_segment != segment {
        return Err(Broken::Segment);
    }
    if position != at {
        return Err(Broken::Position);
    }
    if sequence.is_some_and(|sequence| sequence != number) {
        return Err(Broken::Sequence);
    }
    Ok(Frame {
        len: u64::from(len),
        sequence: number,
        kind,
        term,
        voted,
        vote,
        body: record.get(FIXED..).unwrap_or_default(),
    })
}

/// The term and the vote that a record carries, and what it says.
///
/// # Errors
/// [`Undecodable`].
pub fn content(frame: &Frame<'_>) -> Result<(HardState, Content), Undecodable> {
    let mut body = Reader(frame.body);
    // Checked first: another format may have other fields behind these two.
    if frame.kind == 1 {
        let magic = body.bytes().ok_or(Undecodable::Unknown)?;
        let version = u16::from_le_bytes(body.bytes().ok_or(Undecodable::Unknown)?);
        if magic != MAGIC || version != VERSION {
            return Err(Undecodable::OtherFormat { magic, version });
        }
    }
    let vote = match (frame.voted, frame.vote) {
        (0, 0) => None,
        (1, node) => Some(NodeId(node)),
        _ => return Err(Undecodable::Unknown),
    };
    let content = match frame.kind {
        1 => header(&mut body).map(Content::Header),
        2 => Some(Content::Created),
        3 => postcard::take_from_bytes(body.0)
            .ok()
            .map(|(entries, rest)| {
                body.0 = rest;
                Content::Entries(entries)
            }),
        4 => body.u64().map(|next| Content::Link { next }),
        5 => snapshot(&mut body),
        _ => None,
    };
    // Bytes that are left over are an error too.
    let content = content
        .filter(|_| body.0.is_empty())
        .ok_or(Undecodable::Unknown)?;
    let hard_state = HardState {
        term: Term(frame.term),
        vote,
    };
    Ok((hard_state, content))
}

/// The body of a header behind the magic number and the version.
fn header(body: &mut Reader<'_>) -> Option<Header> {
    let cluster = body.u64()?;
    let node = NodeId(body.u64()?);
    let count = usize::from(body.u8()?);
    if !(1..=MAX_MEMBERS).contains(&count) {
        return None;
    }
    let mut members = Vec::with_capacity(count);
    for slot in 0..MAX_MEMBERS {
        let member = body.u64()?;
        if slot < count {
            members.push(NodeId(member));
        } else if member != 0 {
            return None;
        }
    }
    let snapshot = match body.u8()? {
        0 if body.bytes::<36>()? == [0; 36] => None,
        1 => Some(snapshot_ref(body)?),
        _ => return None,
    };
    Some(Header {
        cluster,
        node,
        members,
        snapshot,
        last_index: LogIndex(body.u64()?),
        last_term: Term(body.u64()?),
    })
}

fn snapshot_ref(body: &mut Reader<'_>) -> Option<SnapshotRef> {
    Some(SnapshotRef {
        index: LogIndex(body.u64()?),
        term: Term(body.u64()?),
        file: body.u64()?,
        len: body.u64()?,
        checksum: u32::from_le_bytes(body.bytes()?),
    })
}

/// The body of a snapshot record.
fn snapshot(body: &mut Reader<'_>) -> Option<Content> {
    let kind = match body.u8()? {
        1 => SnapshotKind::Install,
        2 => SnapshotKind::Compact,
        _ => return None,
    };
    let file = snapshot_ref(body)?;
    Some(Content::Snapshot { kind, file })
}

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

    /// Raft design 4: a record whose entries count exactly [`MOST_ENTRY_BYTES`] fits, with a few
    /// large entries and with very many small ones.
    #[test]
    fn a_record_full_of_entries_fits() {
        const MIB: usize = 1 << 20;
        let few = [vec![MIB; 3], vec![1_047_296]].concat();
        for sizes in [few, vec![1; 64_512]] {
            let entries: Vec<Entry> = sizes
                .iter()
                .map(|&size| entry(u64::MAX, u64::MAX, Payload::Command(vec![0; size])))
                .collect();
            let counted: u64 = entries.iter().map(Entry::counted_bytes).sum();
            assert_eq!(counted, MOST_ENTRY_BYTES);
            let alone: usize = entries
                .iter()
                .map(|entry| postcard::to_allocvec(entry).unwrap().len())
                .sum();
            let largest = place(u64::MAX, u64::MAX, u64::MAX);
            let hard_state = state(u64::MAX, Some(u64::MAX));
            let record = encode(largest, hard_state, &Content::Entries(entries)).unwrap();
            let envelope = u64::try_from(record.len() - alone).unwrap();
            assert!(
                envelope <= ENVELOPE_OVERHEAD,
                "{envelope} bytes of envelope"
            );
        }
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

    /// The created record as the first record of segment 1.
    fn small() -> Vec<u8> {
        encode(place(1, 0, 1), state(0, None), &Content::Created).unwrap()
    }

    /// Makes the length field and the checksum fit the first `length` bytes.
    fn seal(record: &mut [u8], length: u32) {
        let field = length.to_le_bytes();
        record[..4].copy_from_slice(&field);
        let after = record.get(8..length as usize).unwrap_or_default();
        let checksum = crc32c::crc32c_append(crc32c::crc32c(&field), after);
        record[4..8].copy_from_slice(&checksum.to_le_bytes());
    }

    /// A record with this length field and a checksum that fits it, in a file that is large
    /// enough.
    fn of_length(length: u64) -> Vec<u8> {
        let mut file = small();
        let size = usize::try_from(length).unwrap().max(file.len());
        file.resize(size, 0);
        seal(&mut file, u32::try_from(length).unwrap());
        file
    }

    fn broken(file: &[u8]) -> Option<Broken> {
        frame(file, 0, 1, Some(1)).err()
    }

    /// What `content` says about a record after `change`, with a checksum that fits again.
    fn changed(record: &[u8], change: impl FnOnce(&mut Vec<u8>)) -> Result<(), Undecodable> {
        let mut record = record.to_vec();
        change(&mut record);
        let length = u32::try_from(record.len()).unwrap();
        seal(&mut record, length);
        let number = u64::from_le_bytes(record[24..32].try_into().unwrap());
        let found = frame(&record, 0, 1, Some(number)).unwrap();
        content(&found).map(|_| ())
    }

    fn at_the_start(content: &Content) -> Vec<u8> {
        encode(place(1, 0, 1), state(3, Some(2)), content).unwrap()
    }

    #[test]
    fn every_record_reads_back_as_it_was_written() {
        let kind = SnapshotKind::Compact;
        let contents = [
            header(None, 0, 0),
            header(Some(SNAPSHOT), 9, 4),
            Content::Created,
            Content::Entries(Vec::new()),
            Content::Entries(vec![
                entry(300, 2, Payload::Noop),
                entry(301, 3, Payload::Command(b"abc".to_vec())),
            ]),
            Content::Link { next: 2 },
            Content::Snapshot {
                kind,
                file: SNAPSHOT,
            },
            Content::Snapshot {
                kind: SnapshotKind::Install,
                file: SNAPSHOT,
            },
        ];
        for written in contents {
            for hard_state in [state(0, None), state(3, Some(2))] {
                let mut file = vec![0; 100];
                file.extend(encode(place(7, 100, 9), hard_state, &written).unwrap());
                let found = frame(&file, 100, 7, Some(9)).unwrap();
                assert_eq!((found.len, found.sequence), (file.len() as u64 - 100, 9));
                assert_eq!(frame(&file, 100, 7, None), Ok(found));
                assert_eq!(content(&found), Ok((hard_state, written.clone())));
            }
        }
    }

    #[test]
    fn zeros_at_the_end_are_no_record() {
        let mut file = small();
        file.resize(200, 0);
        assert_eq!(frame(&file, 50, 1, None), Err(Broken::Length));
    }

    #[test]
    fn a_length_of_0() {
        assert_eq!(broken(&of_length(0)), Some(Broken::Length));
    }

    #[test]
    fn a_length_of_49() {
        assert_eq!(broken(&of_length(50)), None);
        assert_eq!(broken(&of_length(49)), Some(Broken::Length));
    }

    #[test]
    fn a_length_above_the_maximum() {
        assert_eq!(broken(&of_length(MAX_RECORD_BYTES)), None);
        let above = of_length(MAX_RECORD_BYTES + 1);
        assert_eq!(broken(&above), Some(Broken::Length));
    }

    #[test]
    fn a_record_that_the_file_does_not_hold() {
        let file = small();
        assert_eq!(broken(&file[..49]), Some(Broken::Length));
        assert_eq!(frame(&file, 1000, 1, None), Err(Broken::Length));
        let longer = encode(place(1, 0, 1), state(0, None), &Content::Link { next: 2 }).unwrap();
        assert_eq!(broken(&longer[..57]), Some(Broken::Length));
    }

    #[test]
    fn the_checksum_covers_the_length() {
        let mut file = small();
        let without_the_length = crc32c::crc32c(&file[8..]).to_le_bytes();
        file[4..8].copy_from_slice(&without_the_length);
        assert_eq!(broken(&file), Some(Broken::Checksum));
    }

    #[test]
    fn a_record_of_another_segment() {
        assert_eq!(frame(&small(), 0, 2, Some(1)), Err(Broken::Segment));
    }

    #[test]
    fn a_record_at_another_position() {
        let mut file = vec![0; 10];
        file.extend(small());
        assert_eq!(frame(&file, 10, 1, Some(1)), Err(Broken::Position));
    }

    #[test]
    fn a_record_with_another_number() {
        assert_eq!(frame(&small(), 0, 1, Some(2)), Err(Broken::Sequence));
    }

    #[test]
    fn every_changed_byte_makes_a_record_invalid() {
        let file = at_the_start(&Content::Entries(vec![entry(1, 1, Payload::Noop)]));
        assert_eq!(broken(&file), None);
        for offset in 0..file.len() {
            for change in 1..=u8::MAX {
                let mut file = file.clone();
                file[offset] ^= change;
                assert!(broken(&file).is_some(), "byte {offset} ^ {change}");
            }
        }
    }

    #[test]
    fn bytes_left_over_after_the_entries_are_an_error() {
        let entries = at_the_start(&Content::Entries(vec![entry(1, 1, Payload::Noop)]));
        assert_eq!(changed(&entries, |_| {}), Ok(()));
        assert_eq!(
            changed(&entries, |record| record.push(0)),
            Err(Undecodable::Unknown)
        );
    }

    #[test]
    fn another_format_is_named() {
        let record = at_the_start(&header(None, 0, 0));
        assert_eq!(
            changed(&record, |record| record[50] = b'x'),
            Err(Undecodable::OtherFormat {
                magic: *b"xrabraft",
                version: 1
            })
        );
        // A newer format may have a longer header.
        let newer = changed(&record, |record| {
            record[58] = 2;
            record.push(9);
        });
        assert_eq!(
            newer,
            Err(Undecodable::OtherFormat {
                magic: MAGIC,
                version: 2
            })
        );
    }

    #[test]
    fn unknown_content_with_a_right_checksum() {
        let header_record = at_the_start(&header(None, 0, 0));
        let created = at_the_start(&Content::Created);
        let link = at_the_start(&Content::Link { next: 2 });
        let snapshot = at_the_start(&Content::Snapshot {
            kind: SnapshotKind::Install,
            file: SNAPSHOT,
        });
        // Offsets: 32 type, 41 voted, 42 vote. In a header: 76 number of members, 77 their
        // ids, 149 whether there is a snapshot, 150 its reference.
        for (name, record, offset, value) in [
            ("type 0", &created, 32, 0),
            ("type 6", &created, 32, 6),
            ("voted 2", &created, 41, 2),
            ("a vote without voted", &created, 41, 0),
            ("no members", &header_record, 76, 0),
            ("ten members", &header_record, 76, 10),
            ("an unused member id", &header_record, 77 + 3 * 8, 1),
            ("a snapshot flag of 2", &header_record, 149, 2),
            ("a reference without a flag", &header_record, 150, 1),
            ("snapshot kind 3", &snapshot, 50, 3),
        ] {
            let found = changed(record, |record| record[offset] = value);
            assert_eq!(found, Err(Undecodable::Unknown), "{name}");
        }
        for (name, record) in [
            ("header", &header_record),
            ("created", &created),
            ("link", &link),
            ("snapshot", &snapshot),
        ] {
            let longer = changed(record, |record| record.push(0));
            assert_eq!(longer, Err(Undecodable::Unknown), "{name} too long");
        }
        for (name, record) in [("link", &link), ("snapshot", &snapshot)] {
            let shorter = changed(record, |record| record.truncate(record.len() - 1));
            assert_eq!(shorter, Err(Undecodable::Unknown), "{name} too short");
        }
    }
}

//! Step one of recovery: read everything and decide, changing nothing (Raft design 13.6).

#![expect(
    clippy::result_large_err,
    reason = "a start is refused once, and boxing the refusal would save nothing"
)]

use std::collections::BTreeSet;

use crabraft_core::{LogIndex, NodeId, Restored, SnapshotMeta, Term};

use crate::create::why_used;
use crate::files::{FileError, FileErrorKind, Files, LOCK, Listed};
use crate::format::{
    Broken, Content, Frame, Header, SnapshotRef, Undecodable, content, frame, frame_of,
};
use crate::record::{Body, Rule, State};
use crate::refusal::{Reason, Refusal};

/// The length of a header record. The record behind it starts here.
pub(crate) const HEADER_LEN: u64 = 202;
/// The length of segment 1 with its header and the created record (H).
pub(crate) const NEW_LOG_LEN: u64 = 252;
/// The length of the shortest record.
const SHORTEST: u64 = 50;

/// What a node is, as its configuration says it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub cluster: u64,
    pub node: NodeId,
    /// Sorted, as the header of a segment holds them.
    pub members: Vec<NodeId>,
}

/// What a start that may go on has found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub restored: Restored,
    pub(crate) tip: Tip,
    pub(crate) repair: Repair,
    /// The index in front of the entries, and its term if it is known.
    pub(crate) before: (LogIndex, Option<Term>),
}

/// The end of the log, for the writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Tip {
    /// The segment that is written, and where its last valid record ends.
    pub segment: u64,
    pub end: u64,
    /// The number of the last record.
    pub number: u64,
    /// Whether this segment holds a record with entries or a snapshot.
    pub holds_data: bool,
    pub snapshot: Option<SnapshotRef>,
    pub last: (LogIndex, Term),
}

/// What step two has to change (Raft design 13.7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Repair {
    /// A segment behind the last one, left by a rollover that didn't finish.
    pub leftover: Option<u64>,
    /// Bytes stand behind the last record of the last segment.
    pub tail: bool,
    pub written: Written,
    /// Segments below a gap, the oldest first.
    pub old_segments: Vec<u64>,
    /// Snapshot files that the log doesn't refer to.
    pub unused_snapshots: Vec<String>,
}

/// The record that was written last, which is written again (rule K3). A header behind a link
/// was written before the link, so then it is the link.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Written {
    pub segment: u64,
    pub at: u64,
    pub bytes: Vec<u8>,
}

pub(crate) fn segment_name(segment: u64) -> String {
    format!("segment-{segment:016x}.wal")
}

pub(crate) fn snapshot_name(number: u64) -> String {
    format!("snapshot-{number:016x}.snap")
}

/// The id in the name of a segment. Other files are no segments.
#[must_use]
pub fn segment_id(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("segment-")?.strip_suffix(".wal")?;
    let id = u64::from_str_radix(digits, 16).ok()?;
    (id >= 1 && segment_name(id) == name).then_some(id)
}

fn is_snapshot(name: &str) -> bool {
    let digits = name
        .strip_prefix("snapshot-")
        .and_then(|rest| rest.strip_suffix(".snap"));
    let number = digits.and_then(|digits| u64::from_str_radix(digits, 16).ok());
    number.is_some_and(|number| snapshot_name(number) == name)
}

fn wide(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// The bytes of a record that was just read.
fn bytes_between(file: &[u8], from: u64, to: u64) -> &[u8] {
    let range = usize::try_from(from).ok().zip(usize::try_from(to).ok());
    range
        .and_then(|(from, to)| file.get(from..to))
        .unwrap_or_default()
}

/// The eight bytes at `at`, if the file holds them.
fn u64_at(file: &[u8], at: u64) -> Option<u64> {
    let from = usize::try_from(at).ok()?;
    let bytes = file.get(from..)?.first_chunk()?;
    Some(u64::from_le_bytes(*bytes))
}

/// The first record behind `at` that belongs to this segment at its place, with a number of at
/// least `least`: its offset and number. Then the record at `at` is damage and no unfinished
/// write (rules K5 and K7).
fn valid_behind(file: &[u8], at: u64, segment: u64, least: u64) -> Option<(u64, u64)> {
    let end = wide(file.len()).checked_sub(SHORTEST)?;
    (at.saturating_add(1)..=end).find_map(|offset| {
        // Almost every offset ends here, so no checksum is calculated.
        if u64_at(file, offset.saturating_add(8)) != Some(segment)
            || u64_at(file, offset.saturating_add(16)) != Some(offset)
        {
            return None;
        }
        let found = frame(file, offset, segment, None).ok()?;
        (found.sequence >= least).then_some((offset, found.sequence))
    })
}

/// What a record was expected to have where it is broken, and what it has.
fn broken_field(file: &[u8], at: u64, segment: u64, number: u64, why: Broken) -> (String, String) {
    let found = |offset| {
        u64_at(file, at.saturating_add(offset))
            .map_or_else(|| "none".to_owned(), |value| value.to_string())
    };
    let four = |offset: u64| {
        let from = usize::try_from(at.saturating_add(offset)).ok();
        let bytes = from.and_then(|from| file.get(from..)?.first_chunk());
        bytes.map_or_else(
            || "none".to_owned(),
            |bytes| u32::from_le_bytes(*bytes).to_string(),
        )
    };
    match why {
        Broken::Length => (
            "a length from 50 to 4194304 that the file holds".to_owned(),
            format!("length {}", four(0)),
        ),
        Broken::Checksum => (
            "a checksum that fits".to_owned(),
            format!("checksum {}", four(4)),
        ),
        Broken::Segment => (
            format!("segment {segment}"),
            format!("segment {}", found(8)),
        ),
        Broken::Position => (format!("position {at}"), format!("position {}", found(16))),
        Broken::Sequence => (format!("number {number}"), format!("number {}", found(24))),
    }
}

/// What the records read so far have said.
struct Reading<'a> {
    identity: &'a Identity,
    state: State,
    /// The last snapshot reference.
    snapshot: Option<SnapshotRef>,
    /// The number of the last valid record.
    number: Option<u64>,
    first: u64,
    /// Creating again is allowed (rule N3).
    unfinished: bool,
    /// Whether the segment that is read holds a record with entries or a snapshot.
    holds_data: bool,
    written: Written,
}

impl Reading<'_> {
    fn refuse(
        &self,
        reason: Reason,
        file: String,
        offset: Option<u64>,
        expected: impl Into<String>,
        found: impl Into<String>,
    ) -> Refusal {
        let record = match reason {
            Reason::Damaged(record)
            | Reason::Undecodable(record)
            | Reason::Contradiction(record, _) => Some(record),
            _ => None,
        };
        Refusal {
            reason,
            file,
            offset,
            record,
            expected: expected.into(),
            found: found.into(),
            last_good: self.number.map(|_| self.state.last()),
        }
    }

    fn next_number(&self) -> u64 {
        self.number.unwrap_or_default().saturating_add(1)
    }

    /// Where a segment has to begin with a header, and segment 1 with the created record.
    fn no_start(&self, segment: u64, at: u64, found: String) -> Refusal {
        let expected = if at == 0 {
            "a valid header"
        } else {
            "the created record"
        };
        let reason = match segment {
            1 if self.unfinished => Reason::Unfinished,
            1 => Reason::StartDamaged,
            _ => Reason::SegmentMissing(segment),
        };
        self.refuse(reason, segment_name(segment), Some(at), expected, found)
    }

    /// Reads one segment until its end, its link or a broken tail. Says whether it ends with a
    /// link, and where its last valid record ends.
    fn segment(&mut self, segment: u64, file: &[u8]) -> Result<(bool, u64), Refusal> {
        let mut at = 0;
        // Where the record written last starts and ends, of those in this segment. Its bytes
        // are copied once, at the end: only the last one of the log is written again.
        let mut written = None;
        self.holds_data = false;
        let linked = loop {
            let required = at == 0 || (segment == 1 && at == HEADER_LEN);
            if at == wide(file.len()) && !required {
                break false;
            }
            let expected = self.number.map(|_| self.next_number());
            let found = match frame(file, at, segment, expected) {
                Ok(found) => found,
                Err(why) => {
                    let number = self.next_number();
                    let (expected, mut found) = broken_field(file, at, segment, number, why);
                    if required {
                        return Err(self.no_start(segment, at, found));
                    }
                    let least = self.next_number();
                    if let Some((offset, behind)) = valid_behind(file, at, segment, least) {
                        found = format!("{found}; record {behind} is valid at offset {offset}");
                        let reason = Reason::Damaged(number);
                        let name = segment_name(segment);
                        return Err(self.refuse(reason, name, Some(at), expected, found));
                    }
                    break false;
                }
            };
            let header_behind_link = at == 0 && self.number.is_some();
            let linked = self.record(segment, at, &found)?;
            let end = at.saturating_add(found.len);
            if !header_behind_link {
                written = Some((at, end));
            }
            at = end;
            // A valid link ends its segment. What is behind it is ignored.
            if linked {
                break true;
            }
        };
        if let Some((from, to)) = written {
            self.written = Written {
                segment,
                at: from,
                bytes: bytes_between(file, from, to).to_vec(),
            };
        }
        Ok((linked, at))
    }

    /// Checks one valid record and takes it over. Says whether it is a link.
    fn record(&mut self, segment: u64, at: u64, found: &Frame<'_>) -> Result<bool, Refusal> {
        let name = segment_name(segment);
        let number = found.sequence;
        let (hard_state, content) = content(found).map_err(|error| {
            let first_header = segment == self.first && at == 0;
            match error {
                Undecodable::OtherFormat { magic, version } if first_header => {
                    let reason = Reason::Format { magic, version };
                    let found = format!("{} {version}", String::from_utf8_lossy(&magic));
                    self.refuse(reason, name.clone(), Some(at), "crabraft 1", found)
                }
                _ => self.refuse(
                    Reason::Undecodable(number),
                    name.clone(),
                    Some(at),
                    "a known type and content",
                    "content that can't be decoded",
                ),
            }
        })?;
        let contradiction = |reading: &Self, rule: Rule, expected: &str, found: String| {
            let reason = Reason::Contradiction(number, rule);
            reading.refuse(reason, name.clone(), Some(at), expected, found)
        };

        let is_header = matches!(content, Content::Header(_));
        let is_created = matches!(content, Content::Created);
        let created_here = segment == 1 && at == HEADER_LEN;
        if (at == 0 && !is_header) || (created_here && !is_created) {
            return Err(self.no_start(segment, at, "another record".to_owned()));
        }
        if (is_header && at != 0) || (is_created && !created_here) {
            let found = if is_header {
                "a header"
            } else {
                "a created record"
            };
            return Err(contradiction(
                self,
                Rule::Place,
                "another type",
                found.to_owned(),
            ));
        }

        let linked = matches!(content, Content::Link { .. });
        self.holds_data |= matches!(content, Content::Entries(_) | Content::Snapshot { .. });
        let mut snapshot = None;
        let body = match content {
            Content::Header(header) => {
                self.header(number, segment, hard_state, &header)?;
                Body::Entries(Vec::new())
            }
            Content::Link { next } if Some(next) != segment.checked_add(1) => {
                let found = format!("segment {next}");
                return Err(contradiction(self, Rule::Link, "the next segment", found));
            }
            Content::Created | Content::Link { .. } => Body::Entries(Vec::new()),
            Content::Entries(entries) => Body::Entries(entries),
            Content::Snapshot { kind, file } => {
                snapshot = Some(file);
                let meta = SnapshotMeta {
                    index: file.index,
                    term: file.term,
                };
                Body::Snapshot { meta, kind }
            }
        };
        self.state.check(hard_state, &body).map_err(|rule| {
            let found = format!("term {}, {body:?}", hard_state.term.0);
            contradiction(self, rule, &rule.to_string(), found)
        })?;
        self.state.apply(hard_state, &body);
        self.snapshot = snapshot.or(self.snapshot);
        self.number = Some(number);
        Ok(linked)
    }

    /// The identity of a header (F6), and whether it agrees with the records before it.
    fn header(
        &mut self,
        number: u64,
        segment: u64,
        hard_state: crabraft_core::HardState,
        header: &Header,
    ) -> Result<(), Refusal> {
        let name = segment_name(segment);
        let found = Identity {
            cluster: header.cluster,
            node: header.node,
            members: header.members.clone(),
        };
        if self.number.is_none() {
            if found != *self.identity {
                let reason = Reason::OtherNode {
                    found: found.clone(),
                    configured: self.identity.clone(),
                };
                let expected = self.identity.to_string();
                return Err(self.refuse(reason, name, Some(0), expected, found.to_string()));
            }
            // Segment 1 starts from nothing. A later first segment starts from its header.
            if segment > 1 {
                let meta =
                    header
                        .snapshot
                        .map_or_else(SnapshotMeta::default, |file| SnapshotMeta {
                            index: file.index,
                            term: file.term,
                        });
                self.state =
                    State::from_header(hard_state, meta, header.last_index, header.last_term);
                self.snapshot = header.snapshot;
            }
        }
        let above_its_last = header.snapshot.is_some_and(|snapshot| {
            snapshot.index > header.last_index || snapshot.term > header.last_term
        });
        if above_its_last || header.last_term > hard_state.term {
            let reason = Reason::Contradiction(number, Rule::HeaderItself);
            let found = format!("term {}, {header:?}", hard_state.term.0);
            let expected = "a header that agrees with itself";
            return Err(self.refuse(reason, name, Some(0), expected, found));
        }
        let (last_index, last_term) = self.state.last();
        let state = &self.state.restored;
        let agrees = found == *self.identity
            && hard_state.term == state.term
            && hard_state.vote == state.vote
            && header.snapshot == self.snapshot
            && header.last_index == last_index
            && last_term.is_none_or(|term| header.last_term == term);
        if agrees {
            return Ok(());
        }
        let expected = format!(
            "term {}, vote {:?}, snapshot {:?}, last index {}",
            state.term.0, state.vote, self.snapshot, last_index.0
        );
        let reason = Reason::Contradiction(number, Rule::Header);
        let found = format!(
            "term {}, vote {:?}, {header:?}",
            hard_state.term.0, hard_state.vote
        );
        Err(self.refuse(reason, name, Some(0), expected, found))
    }

    /// The segment behind one that has no link: only its header is looked at (point 5).
    fn leftover(&self, segment: u64, end: u64, highest: u64, file: &[u8]) -> Result<(), Refusal> {
        let last = self.number.unwrap_or_default();
        let missing_link = |found: String| {
            let reason = Reason::Damaged(self.next_number());
            let name = segment_name(segment.saturating_sub(1));
            self.refuse(reason, name, Some(end), "a link", found)
        };
        if segment != highest || wide(file.len()) > HEADER_LEN {
            let found = format!("segment {segment} with {} bytes", file.len());
            return Err(missing_link(found));
        }
        let Ok(found) = frame(file, 0, segment, None) else {
            return Ok(());
        };
        let name = segment_name(segment);
        match content(&found) {
            Err(_) => Err(self.refuse(
                Reason::Undecodable(found.sequence),
                name,
                Some(0),
                "a known type and content",
                "content that can't be decoded",
            )),
            Ok((_, Content::Header(_))) if found.sequence.saturating_sub(last) > 2 => {
                let found = format!("a header with number {}", found.sequence);
                Err(missing_link(found))
            }
            Ok((_, Content::Header(_))) => Ok(()),
            Ok(_) => Err(self.refuse(
                Reason::Contradiction(found.sequence, Rule::Place),
                name,
                Some(0),
                "a header",
                "another record",
            )),
        }
    }

    /// The segment behind a link begins with the header that has the next number.
    fn linked_header(&self, segment: u64, file: &[u8]) -> Result<(), Refusal> {
        let number = self.next_number();
        match frame(file, 0, segment, Some(number)) {
            Ok(_) => Ok(()),
            Err(why) => {
                let (expected, found) = broken_field(file, 0, segment, number, why);
                Err(self.no_start(segment, 0, format!("{found}; expected {expected}")))
            }
        }
    }

    /// Points 6 and 9: no entry is missing, and the snapshot file is there.
    fn finish(
        self,
        files: &impl Files,
        segment: u64,
        end: u64,
        tail: bool,
        leftover: Option<u64>,
    ) -> Result<Found, Refusal> {
        if self.state.has_hole() {
            let segment = self.first.saturating_sub(1);
            let expected = format!(
                "the entries from {} on",
                self.state.restored.snapshot.index.0.saturating_add(1)
            );
            let reason = Reason::SegmentMissing(segment);
            let name = segment_name(segment);
            return Err(self.refuse(reason, name, None, expected, "no such entries"));
        }
        if let Some(reference) = self.snapshot {
            let name = snapshot_name(reference.file);
            let expected = format!(
                "{} bytes with checksum {}",
                reference.len, reference.checksum
            );
            let damaged = |found: String| {
                let reason = Reason::Snapshot(reference.file);
                self.refuse(reason, name.clone(), None, expected.clone(), found)
            };
            let bytes = match files.read(&name) {
                Ok(bytes) => bytes,
                Err(error) if error.kind == FileErrorKind::NotFound => {
                    return Err(damaged("no file".to_owned()));
                }
                Err(error) => return Err(self.unreadable(name.clone(), error)),
            };
            let checksum = crc32c::crc32c(&bytes);
            if wide(bytes.len()) != reference.len || checksum != reference.checksum {
                let found = format!("{} bytes with checksum {checksum}", bytes.len());
                return Err(damaged(found));
            }
        }
        // Without a hole, the term of the last index is known.
        let (index, term) = self.state.last();
        let tip = Tip {
            segment,
            end,
            number: self.number.unwrap_or_default(),
            holds_data: self.holds_data,
            snapshot: self.snapshot,
            last: (index, term.unwrap_or_default()),
        };
        let repair = Repair {
            leftover,
            tail,
            written: self.written,
            old_segments: Vec::new(),
            unused_snapshots: Vec::new(),
        };
        Ok(Found {
            restored: self.state.restored,
            tip,
            repair,
            before: (self.state.before, self.state.before_term),
        })
    }

    fn unreadable(&self, file: String, error: FileError) -> Refusal {
        let found = error.message.clone();
        let reason = Reason::Unreadable(error);
        self.refuse(reason, file, None, "a file that can be read", found)
    }

    fn read(&self, files: &impl Files, segment: u64) -> Result<Vec<u8>, Refusal> {
        let name = segment_name(segment);
        files
            .read(&name)
            .map_err(|error| self.unreadable(name.clone(), error))
    }
}

impl Found {
    /// Takes into what was found the record in `bytes`, written at `at` of the file `name` and
    /// durable now, if it is the next one of the log, has entries and follows from the records
    /// before it. Then `restored` and the end of the log are what [`recover`] finds with it
    /// (Sim 7.5), and the repair stays the one from before. Anything else changes nothing, and
    /// only a reading of the whole log can say what it is.
    pub fn follow(&mut self, name: &str, at: u64, bytes: &[u8]) -> bool {
        let tip = self.tip;
        // Bytes behind the last record, or a segment behind the last one, could be read with it.
        if self.repair.tail
            || self.repair.leftover.is_some()
            || name != segment_name(tip.segment)
            || at != tip.end
        {
            return false;
        }
        let Some(number) = tip.number.checked_add(1) else {
            return false;
        };
        let Ok(found) = frame_of(bytes, at, tip.segment, Some(number)) else {
            return false;
        };
        let Ok((hard_state, Content::Entries(entries))) = content(&found) else {
            return false;
        };
        if found.len != wide(bytes.len()) {
            return false;
        }
        let body = Body::Entries(entries);
        let mut state = State {
            restored: std::mem::take(&mut self.restored),
            before: self.before.0,
            before_term: self.before.1,
        };
        let follows = state.check(hard_state, &body).is_ok();
        if follows {
            state.apply(hard_state, &body);
            let (index, term) = state.last();
            self.tip.end = at.saturating_add(found.len);
            self.tip.number = number;
            self.tip.holds_data = true;
            self.tip.last = (index, term.unwrap_or_default());
        }
        self.before = (state.before, state.before_term);
        self.restored = state.restored;
        follows
    }
}

/// Step one: reads the log and says what a start would find, or why there is none. Nothing is
/// changed (rule K11), and the lock isn't taken.
///
/// # Errors
/// A [`Refusal`].
pub fn recover(files: &impl Files, identity: &Identity) -> Result<Found, Refusal> {
    let mut reading = Reading {
        identity,
        state: State::default(),
        snapshot: None,
        number: None,
        first: 1,
        unfinished: false,
        holds_data: false,
        written: Written::default(),
    };
    let no_data = |reading: &Reading<'_>, found: &str| {
        reading.refuse(Reason::NoData, String::new(), None, "a node's log", found)
    };
    let listed: Vec<Listed> = match files.list() {
        Ok(listed) if !listed.is_empty() => listed,
        Ok(_) => return Err(no_data(&reading, "an empty folder")),
        Err(error) if error.kind == FileErrorKind::NotFound => {
            return Err(no_data(&reading, "no folder"));
        }
        Err(error) => return Err(reading.unreadable(String::new(), error)),
    };
    let segments: BTreeSet<u64> = listed
        .iter()
        .filter_map(|file| segment_id(&file.name))
        .collect();
    // The rule of the create command, so that the message of F4 agrees with what it would do.
    reading.unfinished = match why_used(files, &listed) {
        Ok(why) => why.is_none(),
        Err(error) => return Err(reading.unreadable(segment_name(1), error)),
    };
    let Some(&highest) = segments.last() else {
        return Err(reading.no_start(1, 0, "no file".to_owned()));
    };
    let mut first = highest;
    while first > 1 && segments.contains(&first.saturating_sub(1)) {
        first = first.saturating_sub(1);
    }
    reading.first = first;

    let mut segment = first;
    let mut file = reading.read(files, segment)?;
    let (end, tail, leftover) = loop {
        let (linked, end) = reading.segment(segment, &file)?;
        let next = segment.checked_add(1).filter(|&next| next <= highest);
        match (linked, next) {
            // Bytes behind the last record are a broken tail.
            (false, None) => break (end, wide(file.len()) > end, None),
            (false, Some(next)) => {
                let behind = reading.read(files, next)?;
                reading.leftover(next, end, highest, &behind)?;
                break (end, wide(file.len()) > end, Some(next));
            }
            (true, None) => {
                let missing = segment.saturating_add(1);
                return Err(reading.no_start(missing, 0, "no file".to_owned()));
            }
            (true, Some(next)) => {
                file = reading.read(files, next)?;
                reading.linked_header(next, &file)?;
                segment = next;
            }
        }
    };
    let mut found = reading.finish(files, segment, end, tail, leftover)?;
    found.repair.old_segments = segments.range(..first).copied().collect();
    let used = found
        .tip
        .snapshot
        .map(|reference| snapshot_name(reference.file));
    found.repair.unused_snapshots = listed
        .into_iter()
        .map(|file| file.name)
        .filter(|name| is_snapshot(name) && used.as_ref() != Some(name))
        .collect();
    Ok(found)
}

/// The lock, then step one (rule K10). The log is read without a lock only if `LOCK` is
/// missing, to choose the reason of the refusal.
///
/// # Errors
/// A [`Refusal`].
pub fn decide(files: &mut impl Files, identity: &Identity) -> Result<Found, Refusal> {
    let about_lock = |reason: Reason, expected: &str, found: String| Refusal {
        reason,
        file: LOCK.to_owned(),
        offset: None,
        record: None,
        expected: expected.to_owned(),
        found,
        last_good: None,
    };
    match files.lock() {
        Ok(()) => recover(files, identity),
        Err(error) if error.kind == FileErrorKind::LockHeld => Err(about_lock(
            Reason::InUse,
            "a free lock",
            "it is held".to_owned(),
        )),
        Err(error) if error.kind == FileErrorKind::NotFound => {
            let found = recover(files, identity)?;
            let state = &found.restored;
            let last = state
                .entries
                .last()
                .map_or((state.snapshot.index, state.snapshot.term), |entry| {
                    (entry.index, entry.term)
                });
            let mut refusal =
                about_lock(Reason::LockMissing, "an empty file", "no file".to_owned());
            refusal.last_good = Some((last.0, Some(last.1)));
            Err(refusal)
        }
        Err(error) => {
            let found = error.message.clone();
            let reason = Reason::Unreadable(error);
            Err(about_lock(reason, "a file that can be opened", found))
        }
    }
}

#[cfg(test)]
mod tests {
    use crabraft_core::{HardState, Term};

    use super::*;
    use crate::format::{Place, encode};

    /// A created record as it would be at `position` of segment 3, with number 7.
    fn record(segment: u64, position: u64) -> Vec<u8> {
        let place = Place {
            segment,
            position,
            sequence: 7,
        };
        let hard_state = HardState {
            term: Term(1),
            vote: None,
        };
        encode(place, hard_state, &Content::Created).unwrap()
    }

    #[test]
    fn the_search_compares_segment_position_and_number() {
        let behind = |at: usize, bytes: &[u8], least| {
            let mut file = vec![0; at];
            file.extend_from_slice(bytes);
            valid_behind(&file, 0, 3, least)
        };
        // One byte after the damage, and at the last offset where a record fits.
        assert_eq!(behind(1, &record(3, 1), 7), Some((1, 7)));
        assert_eq!(behind(300, &record(3, 300), 7), Some((300, 7)));
        assert_eq!(behind(300, &record(3, 300), 2), Some((300, 7)));
        // Another segment, another position, a number that is too low.
        assert_eq!(behind(300, &record(4, 300), 7), None);
        assert_eq!(behind(300, &record(3, 299), 7), None);
        assert_eq!(behind(300, &record(3, 300), 8), None);
        // A wrong checksum.
        let mut damaged = record(3, 300);
        damaged[40] ^= 1;
        assert_eq!(behind(300, &damaged, 7), None);
        // The record at the offset of the damage is not behind it.
        assert_eq!(behind(0, &record(3, 0), 7), None);
    }
}

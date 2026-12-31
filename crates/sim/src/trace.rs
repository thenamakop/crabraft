//! The trace of a run: every event with fixed bytes, written field by field, and the XXH64 of
//! all of them in order (Sim 10, D2). Each list of numbers for a `u8` is in this file, and a
//! number is never used again for something else.

use std::fmt::Write as _;
use std::hash::Hasher as _;

use crabraft_core::{
    AppendOutcome, Body, Entry, LogIndex, Message, NodeId, Payload, Reason, Role, StopReason, Term,
};
use crabraft_node::{Answer, Fed, Input, RequestId};
use crabraft_storage::{Body as RecordBody, Operation, Record};
use twox_hash::XxHash64;

use crate::schedule::{EndKind, Entry as Scheduled, Fault, Second, Shape, Target};
use crate::settings::Settings;

/// The version of the trace format.
pub const VERSION: u16 = 2;

/// What the trace says about a node after a step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Summary {
    pub role: Role,
    pub term: Term,
    pub vote: Option<NodeId>,
    pub commit: LogIndex,
    pub applied: LogIndex,
    pub persisted: LogIndex,
    pub last: LogIndex,
}

/// A file that the end of a process has left.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Left {
    pub name: String,
    pub len: u64,
    /// XXH64 of the content, with seed 0.
    pub hash: u64,
}

#[must_use]
pub fn left(name: String, content: &[u8]) -> Left {
    Left {
        name,
        len: content.len() as u64,
        hash: XxHash64::oneshot(0, content),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartResult {
    Started(Summary),
    /// With the number of the reason.
    Refused(u8),
    StorageError,
}

/// The parts of a run (Sim 8.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Faulty,
    Healed,
    End,
}

/// What the network did with a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Way {
    Cut,
    Lost,
    OnItsWay,
    Held,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Begin {
        seed: u64,
        settings: Box<Settings>,
        schedule: Vec<Scheduled>,
    },
    Start {
        node: NodeId,
        start: u64,
        result: StartResult,
    },
    Feed {
        node: NodeId,
        /// `None` for a tick.
        input: Option<Input>,
        result: Fed,
        summary: Summary,
    },
    Store {
        node: NodeId,
        segment: u64,
        /// The number of the record in the log, from 1.
        sequence: u64,
        record: Record,
    },
    Send {
        number: u64,
        message: Message,
        way: Way,
        arrival: Option<u64>,
        copy_arrival: Option<u64>,
    },
    Arrive {
        number: u64,
        copy: bool,
        queued: bool,
    },
    Apply {
        node: NodeId,
        index: LogIndex,
        term: Term,
        checksum: u64,
    },
    Answer {
        node: NodeId,
        client: u64,
        request: RequestId,
        answer: Answer,
    },
    Advance {
        node: NodeId,
        summary: Summary,
    },
    /// The node ended by itself.
    Ended {
        node: NodeId,
        start: u64,
        exit_code: u8,
    },
    End {
        passed: bool,
        /// The number of events before this one.
        events: u64,
    },
    EntryBegins {
        entry: u64,
        /// The node that the entry chose.
        node: Option<NodeId>,
    },
    EntryEnds {
        entry: u64,
    },
    FirstEffect {
        entry: u64,
    },
    /// A part of the run begins.
    Part {
        part: Part,
    },
    /// The process of a node ends.
    Crash {
        node: NodeId,
        start: u64,
        /// The number of the entry of the schedule, or of the crash of a script.
        entry: u64,
        /// The number of the operation within the start, and what it was. `None` between two
        /// steps.
        operation: Option<(u64, Operation)>,
        /// A power failure, and not only a killed process.
        power: bool,
        /// The second end of its entry, during the recovery.
        second: bool,
        /// What the end has left on the disk, sorted by name.
        files: Vec<Left>,
    },
    /// A file operation has returned an error that an entry asked for.
    StorageError {
        node: NodeId,
        start: u64,
        entry: u64,
        second: bool,
        operation: (u64, Operation),
    },
}

/// An event with its number and its virtual time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Traced {
    pub number: u64,
    pub time: u64,
    pub event: Event,
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

/// A yes or no, or a number from one of the lists below.
fn put_u8(out: &mut Vec<u8>, value: impl Into<u8>) {
    out.push(value.into());
}

fn put_len(out: &mut Vec<u8>, len: usize) {
    let len = u32::try_from(len).expect("a list of a trace is short");
    out.extend_from_slice(&len.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

fn put_option(out: &mut Vec<u8>, value: Option<u64>) {
    put_u8(out, value.is_some());
    if let Some(value) = value {
        put_u64(out, value);
    }
}

fn put_summary(out: &mut Vec<u8>, summary: &Summary) {
    let role: u8 = match summary.role {
        Role::Follower => 0,
        Role::Candidate => 1,
        Role::Leader => 2,
        Role::PreCandidate => 3,
    };
    put_u8(out, role);
    put_u64(out, summary.term.0);
    put_option(out, summary.vote.map(|node| node.0));
    for index in [
        summary.commit,
        summary.applied,
        summary.persisted,
        summary.last,
    ] {
        put_u64(out, index.0);
    }
}

/// An entry is its term and its payload as bytes. Its index follows from its place.
fn put_entries(out: &mut Vec<u8>, entries: &[Entry]) {
    put_len(out, entries.len());
    for entry in entries {
        put_u64(out, entry.term.0);
        match &entry.payload {
            Payload::Noop => put_bytes(out, &[0]),
            Payload::Command(command) => put_bytes(out, &[&[1][..], command].concat()),
        }
    }
}

fn put_message(out: &mut Vec<u8>, message: &Message) {
    let kind: u8 = match message.body {
        Body::RequestVote { .. } => 1,
        Body::VoteReply { .. } => 2,
        Body::AppendEntries { .. } => 3,
        Body::InstallSnapshot { .. } => 4,
        Body::AppendReply(_) => 5,
        Body::PreVote { .. } => 6,
        Body::PreVoteReply { .. } => 7,
    };
    put_u8(out, kind);
    put_u64(out, message.from.0);
    put_u64(out, message.to.0);
    put_u64(out, message.term.0);
    match &message.body {
        Body::RequestVote {
            last_index,
            last_term,
        } => {
            put_u64(out, last_index.0);
            put_u64(out, last_term.0);
        }
        Body::VoteReply { granted } => put_u8(out, *granted),
        Body::AppendEntries {
            prev_index,
            prev_term,
            entries,
            commit,
            round,
        } => {
            put_u64(out, prev_index.0);
            put_u64(out, prev_term.0);
            put_entries(out, entries);
            put_u64(out, commit.0);
            put_u64(out, round.0);
        }
        Body::InstallSnapshot {
            index,
            term_at_index,
            round,
        } => {
            put_u64(out, index.0);
            put_u64(out, term_at_index.0);
            put_u64(out, round.0);
        }
        Body::AppendReply(AppendOutcome::Accepted { match_index, round }) => {
            put_u8(out, 1);
            put_u64(out, match_index.0);
            put_u64(out, round.0);
        }
        Body::AppendReply(AppendOutcome::Rejected {
            conflict_term,
            conflict_index,
            round,
        }) => {
            put_u8(out, 2);
            put_u64(out, conflict_term.0);
            put_u64(out, conflict_index.0);
            put_u64(out, round.0);
        }
        Body::AppendReply(AppendOutcome::StaleTerm) => put_u8(out, 3),
        Body::PreVote {
            proposed_term,
            last_index,
            last_term,
        } => {
            put_u64(out, proposed_term.0);
            put_u64(out, last_index.0);
            put_u64(out, last_term.0);
        }
        Body::PreVoteReply {
            proposed_term,
            granted,
        } => {
            put_u64(out, proposed_term.0);
            put_u8(out, *granted);
        }
    }
}

/// 0 is kept for "the core wasn't called".
fn result_of(fed: Fed) -> u8 {
    match fed {
        Fed::Done => 1,
        Fed::Ignored(Reason::Misaddressed) => 2,
        Fed::Ignored(Reason::Malformed) => 3,
        Fed::Ignored(Reason::Impossible) => 4,
        Fed::Ignored(Reason::EarlierTerm) => 5,
        Fed::Ignored(Reason::NotWaiting) => 6,
        Fed::Ignored(Reason::LeaderAlive) => 12,
        Fed::NotLeader { .. } => 7,
        Fed::TooLarge => 8,
        Fed::Stopped(StopReason::Overflow) => 9,
        Fed::Stopped(StopReason::LeaderHeardAnother { .. }) => 10,
        Fed::Stopped(StopReason::TwoLeaders { .. }) => 11,
        Fed::Stopped(StopReason::CommittedConflict { .. }) => 13,
    }
}

/// An input is its kind and its content. 3 and 5 are for snapshots and transfers.
fn put_input(out: &mut Vec<u8>, input: Option<&Input>) {
    match input {
        Some(Input::Message(message)) => {
            put_u8(out, 1);
            put_message(out, message);
        }
        Some(Input::Propose { request, command }) => {
            put_u8(out, 2);
            // Before sessions there is no client.
            put_u64(out, 0);
            put_u64(out, request.0);
            put_bytes(out, command);
        }
        None => put_u8(out, 4),
    }
}

/// The entries in their order: number, time, kind and the arguments in the order of Sim 6.2.
fn put_schedule(out: &mut Vec<u8>, schedule: &[Scheduled]) {
    put_len(out, schedule.len());
    for entry in schedule {
        put_u64(out, entry.number);
        put_u64(out, entry.at);
        put_fault(out, &entry.fault);
    }
}

/// The leader is a node that isn't named.
fn put_target(out: &mut Vec<u8>, target: Target) {
    put_option(
        out,
        match target {
            Target::Leader => None,
            Target::Node(node) => Some(node.0),
        },
    );
}

fn put_nodes(out: &mut Vec<u8>, nodes: &[NodeId]) {
    put_len(out, nodes.len());
    for node in nodes {
        put_u64(out, node.0);
    }
}

fn shape_number(shape: Shape) -> u8 {
    match shape {
        Shape::Halves => 1,
        Shape::Alone => 2,
        Shape::Majority => 3,
        Shape::Bridge => 4,
        Shape::OneWay => 5,
    }
}

/// Whether there is a second end, and then its kind and operation.
fn put_second(out: &mut Vec<u8>, second: Option<Second>) {
    put_u8(out, second.is_some());
    let Some(second) = second else {
        return;
    };
    let kind: u8 = match second.kind {
        EndKind::Killed => 1,
        EndKind::PowerFailure => 2,
        EndKind::StorageError => 3,
    };
    put_u8(out, kind);
    put_u64(out, second.k);
}

/// The kinds are numbered in the order of Sim 6.2: 9 is an operation.
fn put_fault(out: &mut Vec<u8>, fault: &Fault) {
    match fault {
        Fault::Crash {
            target,
            power,
            k,
            restart_after,
            second,
        } => {
            put_u8(out, 1);
            put_target(out, *target);
            put_u8(out, *power);
            put_u64(out, *k);
            put_u64(out, *restart_after);
            put_second(out, *second);
        }
        Fault::StorageError {
            target,
            k,
            restart_after,
            second,
        } => {
            put_u8(out, 2);
            put_target(out, *target);
            put_u64(out, *k);
            put_u64(out, *restart_after);
            put_second(out, *second);
        }
        Fault::Pause { target, duration } => {
            put_u8(out, 3);
            put_target(out, *target);
            put_u64(out, *duration);
        }
        Fault::SlowDisk {
            target,
            duration,
            sync_time,
        } => {
            put_u8(out, 4);
            put_target(out, *target);
            put_u64(out, *duration);
            put_u64(out, *sync_time);
        }
        Fault::TickRate {
            target,
            duration,
            period,
        } => {
            put_u8(out, 5);
            put_target(out, *target);
            put_u64(out, *duration);
            put_u64(out, *period);
        }
        Fault::Partition {
            shape,
            flag,
            order,
            target,
            duration,
        } => {
            put_u8(out, 6);
            put_u8(out, shape_number(*shape));
            put_u8(out, *flag);
            put_nodes(out, order);
            put_target(out, *target);
            put_u64(out, *duration);
        }
        Fault::Weather {
            link,
            duration,
            loss,
            doubling,
            delay_max,
        } => {
            put_u8(out, 7);
            put_u8(out, link.is_some());
            if let Some((from, to)) = link {
                put_u64(out, from.0);
                put_u64(out, to.0);
            }
            for value in [duration, loss, doubling, delay_max] {
                put_u64(out, *value);
            }
        }
        Fault::Hold {
            from,
            to,
            duration,
            all,
        } => {
            put_u8(out, 8);
            put_u64(out, from.0);
            put_u64(out, to.0);
            put_u64(out, *duration);
            put_u8(out, *all);
        }
    }
}

/// All settings in the order of Sim 6.4.
fn put_settings(out: &mut Vec<u8>, settings: &Settings) {
    put_u64(out, settings.nodes);
    put_len(out, settings.switch.len());
    for &on in &settings.switch {
        put_u64(out, on.into());
    }
    for value in [
        settings.heartbeat_ticks,
        settings.election_ticks,
        settings.max_batch_entries,
        settings.segment_bytes,
        settings.record_bytes,
        settings.snapshot_after,
        settings.transfer_ticks,
        settings.faulty_ticks,
        settings.clients,
        settings.keys,
        settings.operations_per_key,
        settings.max_sessions,
        settings.client_wait_ticks,
        settings.client_deadline_ticks,
        settings.calm_delay,
        settings.sync_time,
    ] {
        put_u64(out, value);
    }
    put_len(out, settings.first_ticks.len());
    for &first in &settings.first_ticks {
        put_u64(out, first);
    }
}

fn put_start_result(out: &mut Vec<u8>, result: &StartResult) {
    match result {
        StartResult::Started(summary) => {
            put_u8(out, 0);
            put_summary(out, summary);
        }
        StartResult::Refused(reason) => {
            put_u8(out, 1);
            put_u8(out, *reason);
        }
        StartResult::StorageError => put_u8(out, 2),
    }
}

fn put_record(out: &mut Vec<u8>, sequence: u64, record: &Record) {
    let (kind, entries, snapshot): (u8, &[Entry], _) = match &record.body {
        RecordBody::Entries(entries) => (1, entries, None),
        RecordBody::Snapshot { meta, .. } => (2, &[], Some(*meta)),
    };
    put_u8(out, kind);
    put_u64(out, sequence);
    put_u64(out, record.hard_state.term.0);
    put_option(out, record.hard_state.vote.map(|node| node.0));
    put_u64(out, entries.first().map_or(0, |entry| entry.index.0));
    put_entries(out, entries);
    put_u8(out, snapshot.is_some());
    if let Some(meta) = snapshot {
        put_u64(out, meta.index.0);
        put_u64(out, meta.term.0);
    }
}

fn put_answer(out: &mut Vec<u8>, answer: Answer) {
    match answer {
        Answer::Applied => put_u8(out, 1),
        Answer::Unknown => put_u8(out, 2),
        Answer::NotLeader { leader } => {
            put_u8(out, 3);
            put_option(out, leader.map(|node| node.0));
        }
        Answer::TooLarge => put_u8(out, 4),
    }
}

/// The number of a message, its two ends and the message itself.
fn put_sent(out: &mut Vec<u8>, number: u64, message: &Message) {
    put_u64(out, number);
    put_u64(out, message.from.0);
    put_u64(out, message.to.0);
    put_message(out, message);
}

fn put_arrival(out: &mut Vec<u8>, number: u64, copy: bool, queued: bool) {
    put_u64(out, number);
    put_u8(out, copy);
    // 0 is queued, 1 is "the node is down".
    put_u8(out, !queued);
}

fn operation_kind(kind: Operation) -> u8 {
    match kind {
        Operation::Write => 1,
        Operation::Sync => 2,
        Operation::Message => 3,
        Operation::Answer => 4,
        Operation::Create => 5,
        Operation::SetLen => 6,
        Operation::SyncFolder => 7,
        Operation::SyncParent => 8,
        Operation::Delete => 9,
        Operation::MakeFolder => 10,
    }
}

/// The start, the entry, which of its ends, and the number and kind of the operation. A
/// crash and a storage error both begin like this.
fn put_end(out: &mut Vec<u8>, start: u64, entry: u64, second: bool, operation: (u64, u8)) {
    put_u64(out, start);
    put_u64(out, entry);
    put_u8(out, if second { 2_u8 } else { 1 });
    put_u64(out, operation.0);
    put_u8(out, operation.1);
}

fn put_fate(out: &mut Vec<u8>, way: Way, arrival: Option<u64>, copy_arrival: Option<u64>) {
    let way: u8 = match way {
        Way::Cut => 1,
        Way::Lost => 2,
        Way::OnItsWay => 3,
        Way::Held => 4,
    };
    put_u8(out, way);
    put_option(out, arrival);
    put_option(out, copy_arrival);
}

fn kind_of(event: &Event) -> u8 {
    match event {
        Event::Begin { .. } => 1,
        Event::Start { .. } => 5,
        Event::Feed { .. } => 6,
        Event::Store { .. } => 7,
        Event::Send { .. } => 8,
        Event::Arrive { .. } => 9,
        Event::Apply { .. } => 10,
        Event::Answer { .. } => 11,
        Event::Advance { .. } => 12,
        Event::Ended { .. } => 15,
        Event::End { .. } => 17,
        Event::EntryBegins { .. } => 3,
        Event::EntryEnds { .. } => 4,
        Event::FirstEffect { .. } => 18,
        Event::Crash { .. } => 13,
        Event::StorageError { .. } => 14,
        Event::Part { .. } => 2,
    }
}

fn put_begin(out: &mut Vec<u8>, seed: u64, settings: &Settings, schedule: &[Scheduled]) {
    out.extend_from_slice(&VERSION.to_le_bytes());
    put_u64(out, seed);
    put_settings(out, settings);
    put_schedule(out, schedule);
}

/// Appends the bytes of one event.
#[expect(
    clippy::too_many_lines,
    reason = "one arm for each kind of event, as in the table of Sim 10.2"
)]
pub fn encode(traced: &Traced, out: &mut Vec<u8>) {
    put_u8(out, kind_of(&traced.event));
    put_u64(out, traced.number);
    put_u64(out, traced.time);
    match &traced.event {
        Event::Begin {
            seed,
            settings,
            schedule,
        } => put_begin(out, *seed, settings, schedule),
        Event::Start {
            node,
            start,
            result,
        } => {
            put_u64(out, node.0);
            put_u64(out, *start);
            put_start_result(out, result);
        }
        Event::Feed {
            node,
            input,
            result,
            summary,
        } => {
            put_u64(out, node.0);
            put_input(out, input.as_ref());
            put_u8(out, result_of(*result));
            put_summary(out, summary);
        }
        Event::Store {
            node,
            segment,
            sequence,
            record,
        } => {
            put_u64(out, node.0);
            put_u64(out, *segment);
            put_record(out, *sequence, record);
        }
        Event::Send {
            number,
            message,
            way,
            arrival,
            copy_arrival,
        } => {
            put_sent(out, *number, message);
            put_fate(out, *way, *arrival, *copy_arrival);
        }
        Event::Arrive {
            number,
            copy,
            queued,
        } => put_arrival(out, *number, *copy, *queued),
        Event::Apply {
            node,
            index,
            term,
            checksum,
        } => {
            for value in [node.0, index.0, term.0, *checksum] {
                put_u64(out, value);
            }
        }
        Event::Answer {
            node,
            client,
            request,
            answer,
        } => {
            put_u64(out, node.0);
            put_u64(out, *client);
            put_u64(out, request.0);
            put_answer(out, *answer);
        }
        Event::Advance { node, summary } => {
            put_u64(out, node.0);
            put_summary(out, summary);
        }
        Event::Ended {
            node,
            start,
            exit_code,
        } => {
            put_u64(out, node.0);
            put_u64(out, *start);
            put_u8(out, *exit_code);
        }
        Event::End { passed, events } => {
            // 0 is passed, 1 is failed.
            put_u8(out, !*passed);
            put_u64(out, *events);
        }
        Event::EntryBegins { entry, node } => {
            put_u64(out, *entry);
            put_option(out, node.map(|node| node.0));
        }
        Event::EntryEnds { entry } | Event::FirstEffect { entry } => put_u64(out, *entry),
        Event::Part { part } => put_u8(
            out,
            match part {
                Part::Faulty => 1_u8,
                Part::Healed => 2,
                Part::End => 3,
            },
        ),
        Event::Crash {
            node,
            start,
            entry,
            operation,
            power,
            second,
            files,
        } => {
            put_u64(out, node.0);
            // 0 is between two steps.
            let operation = operation.map_or((0, 0), |(n, kind)| (n, operation_kind(kind)));
            put_end(out, *start, *entry, *second, operation);
            put_u8(out, *power);
            put_len(out, files.len());
            for file in files {
                put_len(out, file.name.len());
                out.extend_from_slice(file.name.as_bytes());
                put_u64(out, file.len);
                put_u64(out, file.hash);
            }
        }
        Event::StorageError {
            node,
            start,
            entry,
            second,
            operation: (number, kind),
        } => {
            put_u64(out, node.0);
            let operation = (*number, operation_kind(*kind));
            put_end(out, *start, *entry, *second, operation);
        }
    }
}

/// The events of one run, and the hash of their bytes so far.
pub struct Trace {
    events: Vec<Traced>,
    hasher: XxHash64,
}

impl Default for Trace {
    fn default() -> Self {
        Self {
            events: Vec::new(),
            hasher: XxHash64::with_seed(0),
        }
    }
}

impl Trace {
    /// Gives the event the next number.
    pub fn push(&mut self, time: u64, event: Event) {
        let traced = Traced {
            number: self.events.len() as u64,
            time,
            event,
        };
        let mut bytes = Vec::new();
        encode(&traced, &mut bytes);
        self.hasher.write(&bytes);
        self.events.push(traced);
    }

    #[must_use]
    pub fn events(&self) -> &[Traced] {
        &self.events
    }

    #[must_use]
    pub fn hash(&self) -> u64 {
        self.hasher.finish()
    }

    /// One line for each event, for people. It is not part of the hash.
    #[must_use]
    pub fn text(&self) -> String {
        let mut text = String::new();
        for t in &self.events {
            // Writing to a `String` can't fail.
            let _ = writeln!(text, "{} {} {:?}", t.number, t.time, t.event);
        }
        text
    }
}

/// The position of the first event that the two lists don't share.
#[must_use]
pub fn first_difference(a: &[Traced], b: &[Traced]) -> Option<usize> {
    let shared = a.iter().zip(b).position(|(a, b)| a != b);
    shared.or_else(|| (a.len() != b.len()).then(|| a.len().min(b.len())))
}

#[cfg(test)]
mod tests {
    //! The expected bytes are written by hand from the table in Sim 10.2.
    use super::*;
    use crabraft_core::{HardState, Round};

    fn n(value: u64) -> [u8; 8] {
        value.to_le_bytes()
    }

    fn len(value: u32) -> [u8; 4] {
        value.to_le_bytes()
    }

    /// Kind, event number 3, virtual time 500, and the fields.
    fn expect(event: Event, kind: u8, fields: &[&[u8]]) {
        let traced = Traced {
            number: 3,
            time: 500,
            event,
        };
        let mut bytes = Vec::new();
        encode(&traced, &mut bytes);
        let mut expected = [&[kind][..], &n(3), &n(500)].concat();
        expected.extend(fields.concat());
        assert_eq!(bytes, expected, "{:?}", traced.event);
    }

    fn summary() -> Summary {
        Summary {
            role: Role::Candidate,
            term: Term(2),
            vote: Some(NodeId(1)),
            commit: LogIndex(4),
            applied: LogIndex(5),
            persisted: LogIndex(6),
            last: LogIndex(7),
        }
    }

    /// Role 1, term 2, a vote for 1, then the four indexes.
    fn summary_bytes() -> Vec<u8> {
        [&[1][..], &n(2), &[1], &n(1), &n(4), &n(5), &n(6), &n(7)].concat()
    }

    fn request_vote() -> Message {
        Message {
            from: NodeId(2),
            to: NodeId(1),
            term: Term(5),
            body: Body::RequestVote {
                last_index: LogIndex(8),
                last_term: Term(4),
            },
        }
    }

    /// Kind 1, from 2 to 1, term 5, then the last index and the last term.
    fn request_vote_bytes() -> Vec<u8> {
        [&[1][..], &n(2), &n(1), &n(5), &n(8), &n(4)].concat()
    }

    /// Kinds 6 and 7, the role 3 and the reason 12 come with `PreVote`.
    #[test]
    fn the_bytes_of_the_pre_vote() {
        let message = |body| Message {
            from: NodeId(2),
            to: NodeId(1),
            term: Term(5),
            body,
        };
        let ask = message(Body::PreVote {
            proposed_term: Term(6),
            last_index: LogIndex(8),
            last_term: Term(4),
        });
        let reply = message(Body::PreVoteReply {
            proposed_term: Term(6),
            granted: true,
        });
        let head = [&n(2)[..], &n(1), &n(5)].concat();
        for (message, expected) in [
            (ask, [&[6][..], &head, &n(6), &n(8), &n(4)].concat()),
            (reply, [&[7][..], &head, &n(6), &[1]].concat()),
        ] {
            let mut out = Vec::new();
            put_message(&mut out, &message);
            assert_eq!(out, expected);
        }
        let mut out = Vec::new();
        put_summary(
            &mut out,
            &Summary {
                role: Role::PreCandidate,
                ..summary()
            },
        );
        assert_eq!(out[0], 3);
        assert_eq!(result_of(Fed::Ignored(Reason::LeaderAlive)), 12);
    }

    #[test]
    fn the_bytes_of_the_begin_of_a_run() {
        let mut settings = Settings::script(3);
        settings.first_ticks = vec![10, 20, 30];
        settings.switch = vec![true, false, true];
        let event = Event::Begin {
            seed: 9,
            settings: Box::new(settings),
            schedule: Vec::new(),
        };
        let row = [
            n(1),
            n(8),
            n(64),
            n(4096),
            n(4_193_280),
            n(50),
            n(1),
            n(200),
            n(1),
            n(1),
            n(10),
            n(1024),
            n(8),
            n(40),
            n(500),
            n(250),
        ]
        .concat();
        expect(
            event,
            1,
            &[
                &2u16.to_le_bytes(),
                &n(9),
                &n(3),
                &len(3),
                &n(1),
                &n(0),
                &n(1),
                &row,
                &len(3),
                &n(10),
                &n(20),
                &n(30),
                &len(0),
            ],
        );
    }

    /// One entry of each kind, numbered and timed from 0 and 100.
    fn one_of_each_fault() -> Vec<Scheduled> {
        let node = Target::Node(NodeId(2));
        let faults = [
            Fault::Crash {
                target: Target::Leader,
                power: true,
                k: 3,
                restart_after: 4000,
                second: None,
            },
            Fault::Pause {
                target: node,
                duration: 11,
            },
            Fault::SlowDisk {
                target: node,
                duration: 12,
                sync_time: 13,
            },
            Fault::TickRate {
                target: node,
                duration: 14,
                period: 15,
            },
            Fault::Partition {
                shape: Shape::OneWay,
                flag: true,
                order: vec![NodeId(3), NodeId(1)],
                target: node,
                duration: 16,
            },
            Fault::Weather {
                link: Some((NodeId(1), NodeId(3))),
                duration: 17,
                loss: 18,
                doubling: 19,
                delay_max: 20,
            },
            Fault::Hold {
                from: NodeId(3),
                to: NodeId(1),
                duration: 21,
                all: false,
            },
        ];
        faults
            .into_iter()
            .zip(0..)
            .map(|(fault, number)| Scheduled {
                number,
                at: 100 + number,
                fault,
            })
            .collect()
    }

    /// The list after the settings: number, time, kind and the arguments in the order of
    /// Sim 6.2. A target that is the leader is an absent node.
    #[test]
    fn the_bytes_of_the_schedule_in_the_begin_of_a_run() {
        let schedule = one_of_each_fault();
        let settings = Box::new(Settings::script(1));
        let mut bytes = Vec::new();
        let event = Event::Begin {
            seed: 9,
            settings,
            schedule,
        };
        encode(
            &Traced {
                number: 0,
                time: 0,
                event,
            },
            &mut bytes,
        );
        let listed = [
            &len(7)[..],
            // Crash: no node, power, k, time until restart.
            &[&n(0)[..], &n(100), &[1], &[0], &[1], &n(3), &n(4000), &[0]].concat(),
            &[&n(1)[..], &n(101), &[3], &[1], &n(2), &n(11)].concat(),
            &[&n(2)[..], &n(102), &[4], &[1], &n(2), &n(12), &n(13)].concat(),
            &[&n(3)[..], &n(103), &[5], &[1], &n(2), &n(14), &n(15)].concat(),
            // Partition: shape, flag, order, target, duration.
            &[
                &n(4)[..],
                &n(104),
                &[6],
                &[5],
                &[1],
                &len(2),
                &n(3),
                &n(1),
                &[1],
                &n(2),
                &n(16),
            ]
            .concat(),
            // Weather: the link, then duration, loss, doubling and the largest delay.
            &[
                &n(5)[..],
                &n(105),
                &[7],
                &[1],
                &n(1),
                &n(3),
                &n(17),
                &n(18),
                &n(19),
                &n(20),
            ]
            .concat(),
            &[&n(6)[..], &n(106), &[8], &n(3), &n(1), &n(21), &[0]].concat(),
        ]
        .concat();
        assert!(bytes.ends_with(&listed), "{bytes:?}");
    }

    #[test]
    fn the_bytes_of_kinds_3_4_and_18() {
        let begins = |node| Event::EntryBegins { entry: 6, node };
        expect(begins(Some(NodeId(2))), 3, &[&n(6), &[1], &n(2)]);
        expect(begins(None), 3, &[&n(6), &[0]]);
        expect(Event::EntryEnds { entry: 6 }, 4, &[&n(6)]);
        expect(Event::FirstEffect { entry: 6 }, 18, &[&n(6)]);
    }

    /// Node, start, entry, the first end, the operation and its kind, killed or not, and no
    /// files yet.
    #[test]
    fn the_bytes_of_a_crash() {
        let crash = |operation, power| Event::Crash {
            node: NodeId(2),
            start: 3,
            entry: 6,
            operation,
            power,
            second: false,
            files: Vec::new(),
        };
        let head = [&n(2)[..], &n(3), &n(6), &[1]].concat();
        let kinds = [
            (Operation::Write, 1),
            (Operation::Sync, 2),
            (Operation::Message, 3),
            (Operation::Answer, 4),
            (Operation::Create, 5),
            (Operation::SetLen, 6),
            (Operation::SyncFolder, 7),
            (Operation::SyncParent, 8),
            (Operation::Delete, 9),
            (Operation::MakeFolder, 10),
        ];
        for (kind, number) in kinds {
            let fields = [&head[..], &n(9), &[number], &[1], &len(0)];
            expect(crash(Some((9, kind)), true), 13, &fields);
        }
        let fields = [&head[..], &n(0), &[0], &[0], &len(0)];
        expect(crash(None, false), 13, &fields);
    }

    /// The bytes of an example of the design of the ticket, which were calculated outside of
    /// this code.
    fn example(event: Event, text: &str) {
        let traced = Traced {
            number: 3,
            time: 500,
            event,
        };
        let mut bytes = Vec::new();
        encode(&traced, &mut bytes);
        let digits: String = text.split_whitespace().collect();
        let expected: Vec<u8> = (0..digits.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).unwrap())
            .collect();
        assert_eq!(bytes, expected, "{:?}", traced.event);
    }

    /// Node 2, start 3, entry 4, second end, operation 2, a sync, a power failure, the lock
    /// and a segment that holds `abc`.
    #[test]
    fn the_bytes_of_a_crash_with_the_files_that_are_left() {
        let crash = Event::Crash {
            node: NodeId(2),
            start: 3,
            entry: 4,
            operation: Some((2, Operation::Sync)),
            power: true,
            second: true,
            files: vec![
                left("LOCK".to_owned(), b""),
                left("segment-0000000000000001.wal".to_owned(), b"abc"),
            ],
        };
        example(
            crash,
            "0d 0300000000000000 f401000000000000 0200000000000000 0300000000000000 \
             0400000000000000 02 0200000000000000 02 01 02000000 \
             04000000 4c4f434b 0000000000000000 99e9d85137db46ef \
             1c000000 7365676d656e742d303030303030303030303030303030312e77616c \
             0300000000000000 990977adf52cbc44",
        );
    }

    /// Node 2, start 3, entry 4, first end, operation 7, a sync. The expected bytes are those
    /// of the design of the ticket, calculated outside of this code.
    #[test]
    fn the_bytes_of_a_storage_error() {
        // The first end of an entry is 1, the second one 2.
        for (second, end) in [(false, 1), (true, 2)] {
            let error = Event::StorageError {
                node: NodeId(2),
                start: 3,
                entry: 4,
                second,
                operation: (7, Operation::Sync),
            };
            expect(error, 14, &[&n(2), &n(3), &n(4), &[end], &n(7), &[2]]);
        }
        let error = Event::StorageError {
            node: NodeId(2),
            start: 3,
            entry: 4,
            second: false,
            operation: (7, Operation::Sync),
        };
        example(
            error,
            "0e 0300000000000000 f401000000000000 0200000000000000 0300000000000000 \
             0400000000000000 01 0700000000000000 02",
        );
    }

    /// The second end of a crash, and a storage error with a second end.
    #[test]
    fn the_bytes_of_the_second_ends_in_the_schedule() {
        let crash = Fault::Crash {
            target: Target::Leader,
            power: false,
            k: 0,
            restart_after: 9,
            second: Some(Second {
                kind: EndKind::PowerFailure,
                k: 2,
            }),
        };
        let mut out = Vec::new();
        put_fault(&mut out, &crash);
        let fields = [&[1, 0, 0][..], &n(0), &n(9), &[1, 2], &n(2)].concat();
        assert_eq!(out, fields);
        for (second, end) in [
            (None, vec![0]),
            (Some(EndKind::Killed), [&[1, 1][..], &n(5)].concat()),
            (Some(EndKind::StorageError), [&[1, 3][..], &n(5)].concat()),
        ] {
            let error = Fault::StorageError {
                target: Target::Node(NodeId(2)),
                k: 4,
                restart_after: 9,
                second: second.map(|kind| Second { kind, k: 5 }),
            };
            let mut out = Vec::new();
            put_fault(&mut out, &error);
            let head = [&[2, 1][..], &n(2), &n(4), &n(9)].concat();
            assert_eq!(out, [head, end].concat());
        }
    }

    #[test]
    fn the_bytes_of_the_parts() {
        for (part, number) in [(Part::Faulty, 1), (Part::Healed, 2), (Part::End, 3)] {
            expect(Event::Part { part }, 2, &[&[number]]);
        }
    }

    #[test]
    fn the_bytes_of_a_start() {
        let started = Event::Start {
            node: NodeId(2),
            start: 1,
            result: StartResult::Started(summary()),
        };
        expect(started, 5, &[&n(2), &n(1), &[0], &summary_bytes()]);
        let refused = Event::Start {
            node: NodeId(2),
            start: 1,
            result: StartResult::Refused(4),
        };
        expect(refused, 5, &[&n(2), &n(1), &[1, 4]]);
    }

    #[test]
    fn the_bytes_of_a_feed() {
        let message = Event::Feed {
            node: NodeId(1),
            input: Some(Input::Message(request_vote())),
            result: Fed::Done,
            summary: summary(),
        };
        expect(
            message,
            6,
            &[&n(1), &[1], &request_vote_bytes(), &[1], &summary_bytes()],
        );
        let proposal = Event::Feed {
            node: NodeId(1),
            input: Some(Input::Propose {
                request: RequestId(7),
                command: vec![0xAA, 0xBB],
            }),
            result: Fed::NotLeader { leader: None },
            summary: summary(),
        };
        expect(
            proposal,
            6,
            &[
                &n(1),
                &[2],
                &n(0),
                &n(7),
                &len(2),
                &[0xAA, 0xBB],
                &[7],
                &summary_bytes(),
            ],
        );
        let tick = Event::Feed {
            node: NodeId(1),
            input: None,
            result: Fed::Stopped(StopReason::Overflow),
            summary: summary(),
        };
        expect(tick, 6, &[&n(1), &[4], &[9], &summary_bytes()]);
    }

    /// Node 1, segment 2, one no-op at index 4, number 9, term 5, a vote for node 2.
    #[test]
    fn the_bytes_of_the_example_of_a_store() {
        let record = Record {
            hard_state: HardState {
                term: Term(5),
                vote: Some(NodeId(2)),
            },
            body: RecordBody::Entries(vec![Entry {
                index: LogIndex(4),
                term: Term(5),
                payload: Payload::Noop,
            }]),
        };
        let event = Event::Store {
            node: NodeId(1),
            segment: 2,
            sequence: 9,
            record,
        };
        example(
            event,
            "07 0300000000000000 f401000000000000 0100000000000000 0200000000000000 01 \
             0900000000000000 0500000000000000 01 0200000000000000 0400000000000000 \
             01000000 0500000000000000 01000000 00 00",
        );
    }

    #[test]
    fn the_bytes_of_a_store() {
        let record = Record {
            hard_state: HardState {
                term: Term(5),
                vote: None,
            },
            body: RecordBody::Entries(vec![
                Entry {
                    index: LogIndex(3),
                    term: Term(4),
                    payload: Payload::Noop,
                },
                Entry {
                    index: LogIndex(4),
                    term: Term(5),
                    payload: Payload::Command(vec![9]),
                },
            ]),
        };
        let event = Event::Store {
            node: NodeId(1),
            segment: 2,
            sequence: 9,
            record,
        };
        expect(
            event,
            7,
            &[
                &n(1),
                &n(2),
                &[1],
                &n(9),
                &n(5),
                &[0],
                &n(3),
                &len(2),
                &n(4),
                &len(1),
                &[0],
                &n(5),
                &len(2),
                &[1, 9],
                &[0],
            ],
        );
    }

    #[test]
    fn the_bytes_of_a_message_sent() {
        let event = Event::Send {
            number: 6,
            message: request_vote(),
            way: Way::OnItsWay,
            arrival: Some(900),
            copy_arrival: None,
        };
        expect(
            event,
            8,
            &[
                &n(6),
                &n(2),
                &n(1),
                &request_vote_bytes(),
                &[3],
                &[1],
                &n(900),
                &[0],
            ],
        );
    }

    #[test]
    fn the_bytes_of_every_kind_of_message() {
        let of = |body| {
            let message = Message {
                body,
                ..request_vote()
            };
            let mut out = Vec::new();
            put_message(&mut out, &message);
            // Without the kind, sender, receiver and term.
            (out[0], out[25..].to_vec())
        };
        assert_eq!(of(Body::VoteReply { granted: true }), (2, vec![1]));
        let append = Body::AppendEntries {
            prev_index: LogIndex(1),
            prev_term: Term(2),
            entries: Vec::new(),
            commit: LogIndex(3),
            round: Round(4),
        };
        let fields = [&n(1)[..], &n(2), &len(0), &n(3), &n(4)].concat();
        assert_eq!(of(append), (3, fields));
        let snapshot = Body::InstallSnapshot {
            index: LogIndex(1),
            term_at_index: Term(2),
            round: Round(3),
        };
        assert_eq!(of(snapshot), (4, [n(1), n(2), n(3)].concat()));
        let accepted = AppendOutcome::Accepted {
            match_index: LogIndex(1),
            round: Round(2),
        };
        let fields = [&[1][..], &n(1), &n(2)].concat();
        assert_eq!(of(Body::AppendReply(accepted)), (5, fields));
        let rejected = AppendOutcome::Rejected {
            conflict_term: Term(1),
            conflict_index: LogIndex(2),
            round: Round(3),
        };
        let fields = [&[2][..], &n(1), &n(2), &n(3)].concat();
        assert_eq!(of(Body::AppendReply(rejected)), (5, fields));
        assert_eq!(
            of(Body::AppendReply(AppendOutcome::StaleTerm)),
            (5, vec![3])
        );
    }

    #[test]
    fn each_result_of_the_core_has_a_number_of_its_own() {
        let stopped = |reason| Fed::Stopped(reason);
        let all = [
            (Fed::Done, 1),
            (Fed::Ignored(Reason::Misaddressed), 2),
            (Fed::Ignored(Reason::Malformed), 3),
            (Fed::Ignored(Reason::Impossible), 4),
            (Fed::Ignored(Reason::EarlierTerm), 5),
            (Fed::Ignored(Reason::NotWaiting), 6),
            (Fed::NotLeader { leader: None }, 7),
            (Fed::TooLarge, 8),
            (stopped(StopReason::Overflow), 9),
            (
                stopped(StopReason::LeaderHeardAnother {
                    term: Term(1),
                    other: NodeId(2),
                }),
                10,
            ),
            (
                stopped(StopReason::TwoLeaders {
                    term: Term(1),
                    leader: NodeId(2),
                    other: NodeId(3),
                }),
                11,
            ),
            (Fed::Ignored(Reason::LeaderAlive), 12),
            (
                stopped(StopReason::CommittedConflict {
                    index: LogIndex(1),
                    expected: Term(1),
                    other: Term(2),
                }),
                13,
            ),
        ];
        for (fed, number) in all {
            assert_eq!(result_of(fed), number, "{fed:?}");
        }
    }

    #[test]
    fn the_bytes_of_an_arrival_and_an_apply() {
        let arrive = Event::Arrive {
            number: 6,
            copy: false,
            queued: true,
        };
        expect(arrive, 9, &[&n(6), &[0], &[0]]);
        let down = Event::Arrive {
            number: 6,
            copy: true,
            queued: false,
        };
        expect(down, 9, &[&n(6), &[1], &[1]]);
        let apply = Event::Apply {
            node: NodeId(1),
            index: LogIndex(2),
            term: Term(3),
            checksum: 4,
        };
        expect(apply, 10, &[&n(1), &n(2), &n(3), &n(4)]);
    }

    #[test]
    fn the_bytes_of_an_answer() {
        let answer = |answer| Event::Answer {
            node: NodeId(1),
            client: 0,
            request: RequestId(7),
            answer,
        };
        expect(answer(Answer::Applied), 11, &[&n(1), &n(0), &n(7), &[1]]);
        expect(answer(Answer::Unknown), 11, &[&n(1), &n(0), &n(7), &[2]]);
        let leader = Some(NodeId(3));
        let not_leader = answer(Answer::NotLeader { leader });
        expect(not_leader, 11, &[&n(1), &n(0), &n(7), &[3, 1], &n(3)]);
        expect(answer(Answer::TooLarge), 11, &[&n(1), &n(0), &n(7), &[4]]);
    }

    #[test]
    fn the_bytes_of_an_advance_an_end_of_a_node_and_the_end_of_a_run() {
        let advance = Event::Advance {
            node: NodeId(1),
            summary: summary(),
        };
        expect(advance, 12, &[&n(1), &summary_bytes()]);
        let ended = Event::Ended {
            node: NodeId(1),
            start: 2,
            exit_code: 22,
        };
        expect(ended, 15, &[&n(1), &n(2), &[22]]);
        let end = Event::End {
            passed: true,
            events: 3,
        };
        expect(end, 17, &[&[0], &n(3)]);
    }

    #[test]
    fn xxh64_gives_the_published_values() {
        assert_eq!(XxHash64::oneshot(0, b""), 0xEF46_DB37_51D8_E999);
        assert_eq!(XxHash64::oneshot(0, b"abc"), 0x44BC_2CF5_AD77_0999);
        let long = b"Nobody inspects the spammish repetition";
        assert_eq!(XxHash64::oneshot(0, long), 0xFBCE_A83C_8A37_8BF1);
    }

    fn end(events: u64) -> Event {
        Event::End {
            passed: true,
            events,
        }
    }

    #[test]
    fn the_hash_is_xxh64_over_all_bytes_in_order() {
        let mut trace = Trace::default();
        trace.push(10, end(1));
        trace.push(20, end(2));
        assert_eq!(trace.events()[1].number, 1);
        let mut bytes = Vec::new();
        for traced in trace.events() {
            encode(traced, &mut bytes);
        }
        assert_ne!(bytes, Vec::<u8>::new());
        assert_eq!(trace.hash(), XxHash64::oneshot(0, &bytes));
    }

    #[test]
    fn one_difference_is_named() {
        let list = |last| {
            let mut trace = Trace::default();
            trace.push(10, end(1));
            trace.push(20, end(last));
            trace
        };
        let (a, b) = (list(2), list(3));
        assert_eq!(first_difference(a.events(), b.events()), Some(1));
        assert_eq!(first_difference(a.events(), a.events()), None);
        assert_eq!(first_difference(a.events(), &b.events()[..1]), Some(1));
        assert_ne!(a.hash(), b.hash());
    }
}

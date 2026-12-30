//! A cluster of one node: the order of the steps, crashes and failures of the log.

// Tests assert; the ban is for the code of the node.
#![allow(clippy::disallowed_macros)]

mod common;

use common::{Sink, fresh, start, with};
use crabraft_core::{
    Config, ENTRY_OVERHEAD, HardState, LogIndex, MAX_COMMAND_BYTES, NodeId, Role, SnapshotMeta,
    StopReason, Term,
};
use crabraft_node::{Ended, Fed, Node, StartError, Step};
use crabraft_storage::disk::Disk;
use crabraft_storage::{
    Body, Cause, OpenError, Operation, Planned, Record, SnapshotKind, StorageFailed,
};

fn config() -> Config {
    Config {
        id: NodeId(1),
        members: vec![NodeId(1)],
        election_ticks: 10,
        heartbeat_ticks: 1,
        stability_checks: false,
        max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
        max_batch_entries: 1024,
    }
}

fn alone(disk: Disk) -> Node<Disk> {
    start(disk, config())
}

/// The next file operation from the `k`-th on fails, and nothing of it is done.
fn fail(disk: &mut Disk, k: u64) {
    disk.process().plan_error(k, Planned { tag: 0, part: 0 });
}

/// The operation at which a node ended because of storage.
fn failed_at(step: &Step) -> Operation {
    match step {
        Step::Ended(Ended::Storage(StorageFailed {
            cause: Cause::Operation(operation, _),
            ..
        })) => *operation,
        other => panic!("{other:?}"),
    }
}

/// Steps until the node is idle or has ended, that last step included.
fn drain(node: &mut Node<Disk>) -> Vec<Step> {
    let mut steps = Vec::new();
    loop {
        let step = node.step(&mut Sink::default());
        let last = matches!(step, Step::Idle | Step::Ended(_));
        steps.push(step);
        if last {
            return steps;
        }
    }
}

/// Ticks until the election begins. Returns after its *Feed*, before anything else.
fn tick_until_election(node: &mut Node<Disk>) {
    for _ in 0..20 {
        node.tick();
        assert_eq!(node.step(&mut Sink::default()), Step::Feed(Fed::Done));
        if node.status().role == Role::Candidate {
            return;
        }
        assert_eq!(node.step(&mut Sink::default()), Step::Idle);
    }
    panic!("no election within twice the timeout");
}

#[test]
fn one_node_becomes_leader_and_commits_its_noop() {
    use Step::{Advance, Answer, Apply, Feed, Idle, Send, Store};
    let mut node = alone(fresh(&config()));
    let mut steps = Vec::new();
    for _ in 0..20 {
        node.tick();
        steps = drain(&mut node);
        if steps.len() > 2 {
            break;
        }
        assert_eq!(steps, [Feed(Fed::Done), Idle]);
    }
    assert_eq!(
        steps,
        [
            Feed(Fed::Done),
            // The vote.
            Store { first: true },
            Send,
            Answer,
            Advance,
            // The no-op: this advance commits it.
            Store { first: true },
            Send,
            Answer,
            Advance,
            // Nothing to write.
            Send,
            Apply,
            Answer,
            Advance,
            Idle,
        ]
    );
    let status = node.status();
    assert_eq!((status.role, status.term), (Role::Leader, Term(1)));
    assert_eq!((status.commit, status.applied), (LogIndex(1), LogIndex(1)));
    assert_eq!(node.state().applied(), LogIndex(1));
}

#[test]
fn a_crash_before_the_vote_is_written_leaves_the_old_term() {
    let mut node = alone(fresh(&config()));
    tick_until_election(&mut node);
    let node = alone(node.into_files());
    let status = node.status();
    assert_eq!((status.term, status.vote), (Term(0), None));
}

#[test]
fn a_crash_after_the_sync_keeps_term_and_vote() {
    let mut node = alone(fresh(&config()));
    tick_until_election(&mut node);
    assert_eq!(node.step(&mut Sink::default()), Step::Store { first: true });
    let mut disk = node.into_files();
    disk.power_failure(&mut |_| 0); // Only what is synced stays.
    let node = alone(disk);
    let status = node.status();
    assert_eq!(
        (status.role, status.term, status.vote),
        (Role::Follower, Term(1), Some(NodeId(1)))
    );
}

/// The disk of a node whose sync of the vote record failed: written, not synced.
fn disk_with_an_unsynced_vote() -> Disk {
    let mut node = alone(fresh(&config()));
    // The write of the vote, then its sync.
    fail(node.files_mut(), 2);
    tick_until_election(&mut node);
    let ended = node.step(&mut Sink::default());
    assert_eq!(failed_at(&ended), Operation::Sync);
    node.into_files()
}

#[test]
fn a_power_failure_that_drops_the_unsynced_record_forgets_the_vote() {
    let mut disk = disk_with_an_unsynced_vote();
    disk.power_failure(&mut |_| 0);
    assert_eq!(alone(disk).status().vote, None);
}

#[test]
fn a_killed_process_keeps_the_unsynced_record_and_the_next_start_syncs_it() {
    let mut disk = disk_with_an_unsynced_vote();
    disk.kill();
    let mut disk = alone(disk).into_files();
    disk.power_failure(&mut |_| 0); // Nothing is left to lose.
    assert_eq!(alone(disk).status().vote, Some(NodeId(1)));
}

#[test]
fn a_failed_sync_in_start_is_returned() {
    let mut disk = fresh(&config());
    // The record written last is written again, and then synced.
    fail(&mut disk, 2);
    let failed = common::try_start(disk, config()).unwrap_err();
    let StartError::Open(OpenError::Failed(error)) = failed.error else {
        panic!("{:?}", failed.error);
    };
    assert!(matches!(error.cause, Cause::Operation(Operation::Sync, _)));
}

#[test]
fn a_failed_write_or_sync_of_the_vote_ends_the_node() {
    for (op, k) in [(Operation::Write, 1), (Operation::Sync, 2)] {
        let mut node = alone(fresh(&config()));
        fail(node.files_mut(), k);
        tick_until_election(&mut node);
        let ended = node.step(&mut Sink::default());
        assert_eq!(failed_at(&ended), op);
        node.tick();
        assert_eq!(node.step(&mut Sink::default()), ended);
        assert_eq!(node.status().role, Role::Candidate, "{op:?}");
    }
}

#[test]
fn a_failed_write_or_sync_of_the_noop_commits_and_applies_nothing() {
    for (op, k) in [(Operation::Write, 3), (Operation::Sync, 4)] {
        let mut node = alone(fresh(&config()));
        fail(node.files_mut(), k);
        tick_until_election(&mut node);
        let mut steps = drain(&mut node);
        let ended = steps.pop().unwrap();
        // The vote round, then the failure in place of the second Store.
        assert_eq!(
            steps,
            [
                Step::Store { first: true },
                Step::Send,
                Step::Answer,
                Step::Advance,
            ]
        );
        assert_eq!(failed_at(&ended), op);
        assert_eq!(node.step(&mut Sink::default()), ended);
        assert_eq!(node.status().commit, LogIndex(0), "{op:?}");
        assert_eq!(node.state().applied(), LogIndex(0), "{op:?}");
    }
}

#[test]
fn an_overflow_stops_the_node_and_stays() {
    let hard_state = HardState {
        term: Term(u64::MAX),
        vote: None,
    };
    let record = Record {
        hard_state,
        body: Body::Entries(Vec::new()),
    };
    let mut node = alone(with(&config(), &[record]));
    let fed = loop {
        node.tick();
        match node.step(&mut Sink::default()) {
            Step::Feed(Fed::Done) => assert_eq!(node.step(&mut Sink::default()), Step::Idle),
            step => break step,
        }
    };
    assert_eq!(fed, Step::Feed(Fed::Stopped(StopReason::Overflow)));
    let ended = Step::Ended(Ended::Core(StopReason::Overflow));
    assert_eq!(node.step(&mut Sink::default()), ended);
    node.tick();
    assert_eq!(node.step(&mut Sink::default()), ended);
}

#[test]
fn a_node_with_a_snapshot_position_begins_there() {
    let meta = SnapshotMeta {
        index: LogIndex(5),
        term: Term(1),
    };
    let hard_state = HardState {
        term: Term(1),
        vote: None,
    };
    let body = Body::Snapshot {
        meta,
        kind: SnapshotKind::Install,
    };
    let mut node = alone(with(&config(), &[Record { hard_state, body }]));
    let status = node.status();
    assert_eq!((status.commit, status.applied), (LogIndex(5), LogIndex(5)));
    assert_eq!(node.state().applied(), LogIndex(5));
    tick_until_election(&mut node);
    drain(&mut node);
    assert_eq!(node.state().applied(), LogIndex(6));
}

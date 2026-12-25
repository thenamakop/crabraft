//! A cluster of one node: the order of the steps, crashes and failures of the log.

// Tests assert; the ban is for the code of the node.
#![allow(clippy::disallowed_macros)]

mod common;

use common::Sink;
use crabraft_core::{
    Config, ENTRY_OVERHEAD, HardState, LogIndex, MAX_COMMAND_BYTES, NodeId, Role, SnapshotMeta,
    StopReason, Term,
};
use crabraft_node::{Ended, Fed, Node, StartError, Step, create};
use crabraft_storage::{Body, LogOp, MemLog, Record, SnapshotKind, StorageError};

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

fn start(log: MemLog) -> Node {
    Node::start(log, config(), 7).unwrap()
}

/// Steps until the node is idle or has ended, that last step included.
fn drain(node: &mut Node) -> Vec<Step> {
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
fn tick_until_election(node: &mut Node) {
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
    let mut node = start(create());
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
            Store,
            Send,
            Answer,
            Advance,
            // The no-op: this advance commits it.
            Store,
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
    let mut node = start(create());
    tick_until_election(&mut node);
    let node = start(node.into_log());
    let status = node.status();
    assert_eq!((status.term, status.vote), (Term(0), None));
}

#[test]
fn a_crash_after_the_sync_keeps_term_and_vote() {
    let mut node = start(create());
    tick_until_election(&mut node);
    assert_eq!(node.step(&mut Sink::default()), Step::Store);
    let mut log = node.into_log();
    log.power_failure(false); // Only what is synced stays.
    let node = start(log);
    let status = node.status();
    assert_eq!(
        (status.role, status.term, status.vote),
        (Role::Follower, Term(1), Some(NodeId(1)))
    );
}

/// The log of a node whose sync of the vote record failed: written, not synced.
fn log_with_an_unsynced_vote() -> MemLog {
    let mut log = create();
    log.fail_nth(LogOp::Sync, 2); // The first sync is the one of `start`.
    let mut node = start(log);
    tick_until_election(&mut node);
    assert_eq!(
        node.step(&mut Sink::default()),
        Step::Ended(Ended::Storage(StorageError::Failed(LogOp::Sync)))
    );
    node.into_log()
}

#[test]
fn a_power_failure_that_drops_the_unsynced_record_forgets_the_vote() {
    let mut log = log_with_an_unsynced_vote();
    log.power_failure(false);
    assert_eq!(start(log).status().vote, None);
}

#[test]
fn a_killed_process_keeps_the_unsynced_record_and_the_next_start_syncs_it() {
    let log = log_with_an_unsynced_vote();
    let mut log = start(log).into_log();
    log.power_failure(false); // Nothing is left to lose.
    assert_eq!(start(log).status().vote, Some(NodeId(1)));
}

#[test]
fn a_failed_sync_in_start_is_returned() {
    let mut log = create();
    log.fail_nth(LogOp::Sync, 1);
    let failed = Node::start(log, config(), 7).unwrap_err();
    assert_eq!(
        failed.error,
        StartError::Storage(StorageError::Failed(LogOp::Sync))
    );
}

#[test]
fn a_failed_write_or_sync_of_the_vote_ends_the_node() {
    for (op, nth) in [(LogOp::Write, 1), (LogOp::Sync, 2)] {
        let mut log = create();
        log.fail_nth(op, nth);
        let mut node = start(log);
        tick_until_election(&mut node);
        let ended = Step::Ended(Ended::Storage(StorageError::Failed(op)));
        assert_eq!(node.step(&mut Sink::default()), ended);
        node.tick();
        assert_eq!(node.step(&mut Sink::default()), ended);
        assert_eq!(node.status().role, Role::Candidate, "{op:?}");
    }
}

#[test]
fn a_failed_write_or_sync_of_the_noop_commits_and_applies_nothing() {
    for (op, nth) in [(LogOp::Write, 2), (LogOp::Sync, 3)] {
        let mut log = create();
        log.fail_nth(op, nth);
        let mut node = start(log);
        tick_until_election(&mut node);
        let steps = drain(&mut node);
        let ended = Step::Ended(Ended::Storage(StorageError::Failed(op)));
        // The vote round, then the failure in place of the second Store.
        assert_eq!(
            steps,
            [
                Step::Store,
                Step::Send,
                Step::Answer,
                Step::Advance,
                ended.clone()
            ]
        );
        assert_eq!(node.step(&mut Sink::default()), ended);
        assert_eq!(node.status().commit, LogIndex(0), "{op:?}");
        assert_eq!(node.state().applied(), LogIndex(0), "{op:?}");
    }
}

#[test]
fn an_overflow_stops_the_node_and_stays() {
    let mut log = create();
    let hard_state = HardState {
        term: Term(u64::MAX),
        vote: None,
    };
    log.write(Record {
        hard_state,
        body: Body::Entries(Vec::new()),
    })
    .unwrap();
    let mut node = start(log);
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
    let mut log = create();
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
    log.write(Record { hard_state, body }).unwrap();
    let mut node = start(log);
    let status = node.status();
    assert_eq!((status.commit, status.applied), (LogIndex(5), LogIndex(5)));
    assert_eq!(node.state().applied(), LogIndex(5));
    tick_until_election(&mut node);
    drain(&mut node);
    assert_eq!(node.state().applied(), LogIndex(6));
}

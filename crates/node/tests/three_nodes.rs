//! Three node objects whose messages the test carries by hand.

// Tests assert; the ban is for the code of the node.
#![allow(clippy::disallowed_macros)]

mod common;

use common::{Sink, fresh, start, with};
use crabraft_core::{
    Body, Config, ENTRY_OVERHEAD, Entry, HardState, LogIndex, MAX_COMMAND_BYTES, Message, NodeId,
    Payload, Reason, Role, StopReason, Term,
};
use crabraft_node::{Answer, Ended, Fed, Input, Node, RequestId, Step};
use crabraft_storage::disk::Disk;
use crabraft_storage::{
    Body as Recorded, Cause, Identity, LogSettings, Operation, Planned, Record, StorageFailed,
};

fn config(id: u64, members: u64) -> Config {
    Config {
        id: NodeId(id),
        members: (1..=members).map(NodeId).collect(),
        election_ticks: 10,
        heartbeat_ticks: 1,
        stability_checks: false,
        max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
        max_batch_entries: 1024,
    }
}

/// Node `id` of three, on this disk. Its core has the seed `id`.
fn node(id: u64, disk: Disk) -> Node<Disk> {
    start(disk, config(id, 3))
}

fn new_node(id: u64) -> Node<Disk> {
    node(id, fresh(&config(id, 3)))
}

fn cluster() -> Vec<Node<Disk>> {
    (1..=3).map(new_node).collect()
}

/// Steps until the node is idle or has ended, that last step included.
fn drain(node: &mut Node<Disk>, sink: &mut Sink) -> Vec<Step> {
    let mut steps = Vec::new();
    loop {
        let step = node.step(sink);
        let last = matches!(step, Step::Idle | Step::Ended(_));
        steps.push(step);
        if last {
            return steps;
        }
    }
}

/// Lets every node work and carries the messages, until nothing is left to carry.
fn deliver(nodes: &mut [Node<Disk>]) {
    loop {
        let mut sink = Sink::default();
        for node in nodes.iter_mut() {
            drain(node, &mut sink);
        }
        if sink.sent.is_empty() {
            return;
        }
        for message in sink.sent {
            let to = usize::try_from(message.to.0).unwrap() - 1;
            nodes[to].enqueue(Input::Message(message));
        }
    }
}

/// One tick on every node, and all that follows from it.
fn pass(nodes: &mut [Node<Disk>]) {
    for node in nodes.iter_mut() {
        node.tick();
    }
    deliver(nodes);
}

fn leaders(nodes: &[Node<Disk>]) -> Vec<usize> {
    let leads = |i: &usize| nodes[*i].status().role == Role::Leader;
    (0..nodes.len()).filter(leads).collect()
}

/// A cluster with a leader, and the leader's position.
fn settled() -> (Vec<Node<Disk>>, usize) {
    let mut nodes = cluster();
    for _ in 0..40 {
        pass(&mut nodes);
    }
    let leaders = leaders(&nodes);
    assert_eq!(leaders.len(), 1, "leaders: {leaders:?}");
    (nodes, leaders[0])
}

#[test]
fn three_nodes_elect_and_heartbeats_keep_them_quiet() {
    let (mut nodes, leader) = settled();
    let term = nodes[leader].status().term;
    for _ in 0..100 {
        pass(&mut nodes);
    }
    assert_eq!(leaders(&nodes), [leader]);
    for node in &nodes {
        let status = node.status();
        assert_eq!(status.term, term);
        assert_eq!(status.leader, Some(nodes[leader].status().id));
    }
}

#[test]
fn a_heartbeat_and_its_answer_need_no_store() {
    use Step::{Advance, Answer, Feed, Idle, Send};
    let (mut nodes, leader) = settled();
    let quiet = [Feed(Fed::Done), Send, Answer, Advance, Idle];
    let mut sink = Sink::default();
    nodes[leader].tick();
    assert_eq!(drain(&mut nodes[leader], &mut sink), quiet);
    let heartbeat = sink.sent.remove(0);
    let follower = &mut nodes[usize::try_from(heartbeat.to.0).unwrap() - 1];
    follower.enqueue(Input::Message(heartbeat));
    assert_eq!(drain(follower, &mut sink), quiet);
}

/// The disk of node `id` of three, whose log has one entry of term 1.
fn disk_with_an_entry(id: u64) -> Disk {
    let hard_state = HardState {
        term: Term(1),
        vote: None,
    };
    let entry = Entry {
        index: LogIndex(1),
        term: Term(1),
        payload: Payload::Noop,
    };
    let body = Recorded::Entries(vec![entry]);
    with(&config(id, 3), &[Record { hard_state, body }])
}

#[test]
fn a_leader_stays_and_its_noops_reach_every_follower() {
    // With the switch on, so that a leader without answers would step down.
    let switched = |id, disk| {
        let config = Config {
            stability_checks: true,
            ..config(id, 3)
        };
        start(disk, config)
    };
    let mut nodes = vec![
        switched(1, disk_with_an_entry(1)),
        switched(2, fresh(&config(2, 3))),
        switched(3, fresh(&config(3, 3))),
    ];
    for _ in 0..20 {
        nodes[0].tick();
        deliver(&mut nodes);
    }
    let term = nodes[0].status().term;
    for _ in 0..50 {
        pass(&mut nodes);
    }
    assert_eq!(leaders(&nodes), [0]);
    for node in &nodes {
        assert_eq!(node.status().term, term);
        assert_eq!(node.status().leader, Some(NodeId(1)));
        assert_eq!(node.status().commit, LogIndex(2));
    }
    // 9.1: the broadcasts carry the leader's Noops, so the followers store them
    // and the commit of index 2 reaches every node.
    let noops = [
        Entry {
            index: LogIndex(1),
            term: Term(1),
            payload: Payload::Noop,
        },
        Entry {
            index: LogIndex(2),
            term: Term(2),
            payload: Payload::Noop,
        },
    ];
    assert_eq!(nodes[1].log().entries(), noops);
}

fn heartbeat_to_2(from: u64, term: u64) -> Message {
    Message {
        from: NodeId(from),
        to: NodeId(2),
        term: Term(term),
        body: Body::AppendEntries {
            prev_index: LogIndex(0),
            prev_term: Term(0),
            entries: Vec::new(),
            commit: LogIndex(0),
            round: crabraft_core::Round(1),
        },
    }
}

#[test]
fn a_waiting_heartbeat_is_fed_before_the_tick_that_would_start_an_election() {
    let mut node = new_node(2);
    let mut sink = Sink::default();
    while node.status().elapsed + 1 < node.status().timeout {
        node.tick();
        drain(&mut node, &mut sink);
    }
    node.enqueue(Input::Message(heartbeat_to_2(1, 1)));
    node.tick();
    drain(&mut node, &mut sink);
    let status = node.status();
    assert_eq!(
        (status.role, status.term, status.elapsed),
        (Role::Follower, Term(1), 1)
    );
}

fn misaddressed() -> Input {
    let message = heartbeat_to_2(1, 1);
    Input::Message(Message {
        to: NodeId(9),
        ..message
    })
}

#[test]
fn a_due_tick_is_fed_after_the_inputs_that_waited_and_before_later_ones() {
    let ignored = Step::Feed(Fed::Ignored(Reason::Misaddressed));
    let mut node = new_node(2);
    let mut sink = Sink::default();
    for _ in 0..10 {
        node.enqueue(misaddressed());
    }
    node.tick();
    assert_eq!(node.step(&mut sink), ignored);
    node.enqueue(misaddressed()); // Arrives in the middle of the round.
    let mut expected = vec![ignored.clone(); 9];
    expected.extend([Step::Feed(Fed::Done), ignored, Step::Idle]);
    assert_eq!(drain(&mut node, &mut sink), expected);
}

#[test]
fn two_ticks_due_at_once_count_as_one() {
    let mut node = new_node(2);
    node.tick();
    node.tick();
    let steps = drain(&mut node, &mut Sink::default());
    assert_eq!(steps, [Step::Feed(Fed::Done), Step::Idle]);
    assert_eq!(node.status().elapsed, 1);
}

fn propose(request: u64) -> Input {
    Input::Propose {
        request: RequestId(request),
        command: vec![1],
    }
}

#[test]
fn a_proposal_on_a_follower_is_refused_in_the_feed_step() {
    let (mut nodes, leader) = settled();
    let leader_id = Some(nodes[leader].status().id);
    let follower = &mut nodes[(leader + 1) % 3];
    let mut sink = Sink::default();
    follower.enqueue(propose(1));
    let fed = Fed::NotLeader { leader: leader_id };
    assert_eq!(follower.step(&mut sink), Step::Feed(fed));
    let answer = Answer::NotLeader { leader: leader_id };
    assert_eq!(sink.answers, [(RequestId(1), answer)]);
}

#[test]
fn a_leader_that_loses_its_role_answers_unknown_once() {
    let (mut nodes, leader) = settled();
    let node = &mut nodes[leader];
    let mut sink = Sink::default();
    node.enqueue(propose(1));
    node.enqueue(propose(2));
    drain(node, &mut sink);
    assert_eq!(sink.answers, []);
    let status = node.status();
    let from = NodeId(status.id.0 % 3 + 1);
    let later = Message {
        from,
        to: status.id,
        term: Term(status.term.0 + 5),
        body: Body::VoteReply { granted: false },
    };
    node.enqueue(Input::Message(later));
    assert_eq!(node.step(&mut sink), Step::Feed(Fed::Done));
    let unknown = [
        (RequestId(1), Answer::Unknown),
        (RequestId(2), Answer::Unknown),
    ];
    assert_eq!(sink.answers, unknown);
    drain(node, &mut sink);
    assert_eq!(sink.answers, unknown);
}

#[test]
fn an_applied_write_is_answered_in_the_answer_step() {
    let mut node = start(fresh(&config(1, 1)), config(1, 1));
    let mut sink = Sink::default();
    for _ in 0..20 {
        node.tick();
        drain(&mut node, &mut sink);
    }
    node.enqueue(propose(1));
    let before_the_answer = [
        Step::Feed(Fed::Done),
        Step::Store { first: true },
        Step::Send,
        Step::Advance,
    ];
    // The entry is stored by this Ready and applied by the next one.
    assert_eq!(node.step(&mut sink), before_the_answer[0]);
    assert_eq!(node.step(&mut sink), before_the_answer[1]);
    assert_eq!(node.step(&mut sink), before_the_answer[2]);
    assert_eq!(node.step(&mut sink), Step::Answer);
    assert_eq!(node.step(&mut sink), before_the_answer[3]);
    assert_eq!(node.step(&mut sink), Step::Send);
    assert_eq!(node.step(&mut sink), Step::Apply);
    assert_eq!(sink.answers, []);
    assert_eq!(node.step(&mut sink), Step::Answer);
    assert_eq!(sink.answers, [(RequestId(1), Answer::Applied)]);
}

#[test]
fn a_candidate_whose_sync_fails_sends_nothing() {
    let mut node = new_node(1);
    // The write of the vote, then its sync.
    let process = node.files_mut().process();
    process.plan_error(2, Planned { tag: 0, part: 0 });
    let mut sink = Sink::default();
    while node.status().role != Role::Candidate {
        node.tick();
        node.step(&mut sink);
    }
    let steps = drain(&mut node, &mut sink);
    assert!(
        matches!(
            steps.as_slice(),
            [Step::Ended(Ended::Storage(StorageFailed {
                cause: Cause::Operation(Operation::Sync, _),
                ..
            }))]
        ),
        "{steps:?}"
    );
    assert_eq!(sink.sent, []);
}

#[test]
fn a_second_leader_stops_the_node_and_the_queued_reply_stays() {
    let mut node = new_node(2);
    let mut sink = Sink::default();
    node.enqueue(Input::Message(heartbeat_to_2(1, 1))); // Queues a reply in the core.
    node.enqueue(Input::Message(heartbeat_to_2(3, 1)));
    node.enqueue(misaddressed()); // Still waits, and is never fed.
    let reason = StopReason::TwoLeaders {
        term: Term(1),
        leader: NodeId(1),
        other: NodeId(3),
    };
    let steps = drain(&mut node, &mut sink);
    let expected = [
        Step::Feed(Fed::Done),
        Step::Feed(Fed::Stopped(reason)),
        Step::Ended(Ended::Core(reason)),
    ];
    assert_eq!(steps, expected);
    assert_eq!(sink.sent, []);
}

#[test]
fn a_large_ready_is_stored_in_several_steps_before_anything_leaves() {
    let identity = Identity {
        cluster: 1,
        node: NodeId(2),
        members: config(2, 3).members,
    };
    // One byte for each record, so each entry gets a record of its own.
    let settings = LogSettings::new(u64::MAX, 1).unwrap();
    let start_small = |disk| Node::start(disk, &identity, settings, config(2, 3), 2).unwrap();
    let mut node = start_small(fresh(&config(2, 3)));
    let entries: Vec<Entry> = (1..=3)
        .map(|index| Entry {
            index: LogIndex(index),
            term: Term(1),
            payload: Payload::Noop,
        })
        .collect();
    let mut message = heartbeat_to_2(1, 1);
    if let Body::AppendEntries { entries: sent, .. } = &mut message.body {
        sent.clone_from(&entries);
    }
    node.enqueue(Input::Message(message));
    let mut sink = Sink::default();
    let expected = [
        Step::Feed(Fed::Done),
        Step::Store { first: true },
        Step::Store { first: false },
        Step::Store { first: false },
        Step::Send,
        Step::Answer,
        Step::Advance,
        Step::Idle,
    ];
    let mut steps = Vec::new();
    for _ in &expected {
        steps.push(node.step(&mut sink));
        assert_eq!(sink.sent.is_empty(), steps.len() < 5, "{steps:?}");
    }
    assert_eq!(steps, expected);
    let mut disk = node.into_files();
    disk.power_failure(&mut |_| 0);
    assert_eq!(start_small(disk).log().entries(), entries);
}

//! The step table (Raft design 6.1), the field checks (6.2), the stop (6.3), the vote (8.2),
//! the heartbeats (9) and the election timer (5). The node under test is node 1.

use alloc::collections::BTreeSet;
use alloc::vec;
use alloc::vec::Vec;

use super::*;
use crate::node::tests::{config, finish, node, tick_until_candidate};
use crate::types::{ENTRY_OVERHEAD, NodeId, Restored, SnapshotMeta};
use crate::{Config, Progress};

fn entry(index: u64, term: u64) -> Entry {
    Entry {
        index: LogIndex(index),
        term: Term(term),
        payload: Payload::Noop,
    }
}

fn msg(from: u64, term: u64, body: Body) -> Message {
    Message {
        from: NodeId(from),
        to: NodeId(1),
        term: Term(term),
        body,
    }
}

fn request_vote(last_index: u64, last_term: u64) -> Body {
    Body::RequestVote {
        last_index: LogIndex(last_index),
        last_term: Term(last_term),
    }
}

fn granted() -> Body {
    Body::VoteReply { granted: true }
}

fn refused() -> Body {
    Body::VoteReply { granted: false }
}

fn append(prev_index: u64, prev_term: u64, entries: Vec<Entry>, commit: u64, round: u64) -> Body {
    Body::AppendEntries {
        prev_index: LogIndex(prev_index),
        prev_term: Term(prev_term),
        entries,
        commit: LogIndex(commit),
        round: Round(round),
    }
}

fn heartbeat() -> Body {
    append(0, 0, vec![], 0, 1)
}

fn install(index: u64, term_at_index: u64, round: u64) -> Body {
    Body::InstallSnapshot {
        index: LogIndex(index),
        term_at_index: Term(term_at_index),
        round: Round(round),
    }
}

fn accepted(match_index: u64, round: u64) -> Body {
    Body::AppendReply(AppendOutcome::Accepted {
        match_index: LogIndex(match_index),
        round: Round(round),
    })
}

fn rejected(conflict_term: u64, conflict_index: u64, round: u64) -> Body {
    Body::AppendReply(AppendOutcome::Rejected {
        conflict_term: Term(conflict_term),
        conflict_index: LogIndex(conflict_index),
        round: Round(round),
    })
}

fn stale() -> Body {
    Body::AppendReply(AppendOutcome::StaleTerm)
}

/// A follower of three in `term` with the entries given as (index, term).
fn follower(term: u64, entries: &[(u64, u64)]) -> Node {
    let restored = Restored {
        term: Term(term),
        entries: entries.iter().map(|&(i, t)| entry(i, t)).collect(),
        ..Restored::default()
    };
    node(3, restored)
}

/// A candidate of term 1 whose own vote is stored and counted.
fn candidate(members: u64) -> Node {
    let mut node = node(members, Restored::default());
    tick_until_candidate(&mut node);
    finish(&mut node);
    node
}

/// The leader of term 1 of three, with its no-op stored and its first round sent.
fn leader() -> Node {
    let mut node = candidate(3);
    node.step(msg(2, 1, granted())).unwrap();
    finish(&mut node);
    node
}

/// The messages of the next `Ready`, which is finished.
fn sent(node: &mut Node) -> Vec<Message> {
    let Some(ready) = node.ready().unwrap() else {
        return Vec::new();
    };
    node.advance().unwrap();
    ready.messages
}

/// The one message of the next `Ready`.
fn reply(node: &mut Node) -> (u64, u64, Body) {
    let messages = sent(node);
    assert_eq!(messages.len(), 1, "{messages:?}");
    let message = messages.into_iter().next().unwrap();
    (message.to.0, message.term.0, message.body)
}

/// Term, vote, log and commit index.
fn kept(node: &Node) -> (Term, Option<NodeId>, crate::Log, LogIndex) {
    let status = node.status();
    (status.term, status.vote, node.log().clone(), status.commit)
}

fn ignored(node: &mut Node, message: Message, reason: Reason) {
    let before = (node.status(), node.log().clone());
    assert_eq!(node.step(message), Ok(Stepped::Ignored(reason)));
    assert_eq!((node.status(), node.log().clone()), before);
    assert_eq!(sent(node), vec![]);
}

// Row 1.

#[test]
fn row_1_a_message_to_another_node() {
    let mut message = msg(2, 5, granted());
    message.to = NodeId(3);
    ignored(&mut follower(1, &[]), message, Reason::Misaddressed);
}

#[test]
fn row_1_a_message_from_a_non_member() {
    ignored(
        &mut follower(1, &[]),
        msg(9, 5, granted()),
        Reason::Misaddressed,
    );
}

#[test]
fn row_1_a_message_from_this_node() {
    ignored(
        &mut follower(1, &[]),
        msg(1, 5, granted()),
        Reason::Misaddressed,
    );
}

// Row 5.

#[test]
fn row_5_a_follower_takes_a_higher_term() {
    let restored = Restored {
        term: Term(1),
        vote: Some(NodeId(2)),
        ..Restored::default()
    };
    let mut node = node(3, restored);
    assert_eq!(node.step(msg(2, 3, refused())), Ok(Stepped::Done));
    let status = node.status();
    assert_eq!(
        (status.term, status.vote, status.leader),
        (Term(3), None, None)
    );
}

#[test]
fn row_5_a_candidate_takes_a_higher_term_and_follows() {
    let mut node = candidate(3);
    assert_eq!(node.step(msg(2, 5, refused())), Ok(Stepped::Done));
    let status = node.status();
    assert_eq!(
        (status.role, status.term, status.vote),
        (Role::Follower, Term(5), None)
    );
    assert_eq!(status.votes, vec![]);
}

#[test]
fn row_5_a_leader_takes_a_higher_term_and_follows() {
    let mut node = leader();
    assert_eq!(node.step(msg(2, 5, stale())), Ok(Stepped::Done));
    let status = node.status();
    assert_eq!(
        (status.role, status.term, status.leader),
        (Role::Follower, Term(5), None)
    );
    assert_eq!(status.peers, vec![]);
}

/// The leader of the old term is forgotten, so it is no reason to refuse the vote.
#[test]
fn row_5_then_the_message_is_handled_in_the_new_term() {
    let mut node = follower(1, &[]);
    node.step(msg(2, 1, heartbeat())).unwrap();
    sent(&mut node);
    node.step(msg(3, 2, request_vote(0, 0))).unwrap();
    assert_eq!(node.status().vote, Some(NodeId(3)));
    assert_eq!(reply(&mut node), (3, 2, granted()));
}

#[test]
fn row_5_messages_of_the_old_term_are_discarded() {
    let mut node = node(3, Restored::default());
    tick_until_candidate(&mut node);
    node.step(msg(2, 5, refused())).unwrap();
    assert_eq!(sent(&mut node), vec![]);
}

// Rows 6 to 8.

#[test]
fn row_6_an_append_entries_of_an_earlier_term_is_answered() {
    let mut node = follower(3, &[]);
    let before = kept(&node);
    assert_eq!(node.step(msg(2, 2, heartbeat())), Ok(Stepped::Done));
    assert_eq!(reply(&mut node), (2, 3, stale()));
    assert_eq!((kept(&node), node.status().leader), (before, None));
}

#[test]
fn row_6_an_install_snapshot_of_an_earlier_term_is_answered() {
    let mut node = follower(3, &[]);
    let before = kept(&node);
    assert_eq!(node.step(msg(2, 2, install(4, 2, 1))), Ok(Stepped::Done));
    assert_eq!(reply(&mut node), (2, 3, stale()));
    assert_eq!(kept(&node), before);
}

#[test]
fn row_7_a_vote_request_of_an_earlier_term_is_refused() {
    let mut node = follower(3, &[]);
    let before = kept(&node);
    assert_eq!(node.step(msg(2, 2, request_vote(0, 0))), Ok(Stepped::Done));
    assert_eq!(reply(&mut node), (2, 3, refused()));
    assert_eq!(kept(&node), before);
}

#[test]
fn row_8_a_reply_of_an_earlier_term_is_ignored() {
    let mut node = follower(3, &[]);
    ignored(&mut node, msg(2, 2, granted()), Reason::EarlierTerm);
    ignored(&mut node, msg(2, 2, accepted(0, 1)), Reason::EarlierTerm);
}

// The same term, cell by cell. `RequestVote` at a follower is in the tests of the vote.

#[test]
fn a_vote_request_at_a_candidate_is_refused() {
    let mut node = candidate(3);
    node.step(msg(2, 1, request_vote(0, 0))).unwrap();
    assert_eq!(reply(&mut node), (2, 1, refused()));
}

#[test]
fn a_vote_request_at_a_leader_is_refused() {
    let mut node = leader();
    node.step(msg(3, 1, request_vote(0, 0))).unwrap();
    assert_eq!(reply(&mut node), (3, 1, refused()));
}

#[test]
fn a_candidate_counts_grants_and_a_majority_makes_it_leader() {
    let mut node = candidate(5);
    node.step(msg(2, 1, granted())).unwrap();
    node.step(msg(4, 1, refused())).unwrap();
    assert_eq!(node.status().votes, vec![NodeId(1), NodeId(2)]);
    assert_eq!(node.status().role, Role::Candidate);
    node.step(msg(3, 1, granted())).unwrap();
    assert_eq!(node.status().role, Role::Leader);
}

#[test]
fn a_second_grant_of_the_same_node_counts_nothing() {
    let mut node = candidate(5);
    node.step(msg(2, 1, granted())).unwrap();
    node.step(msg(2, 1, granted())).unwrap();
    assert_eq!(node.status().votes, vec![NodeId(1), NodeId(2)]);
    assert_eq!(node.status().role, Role::Candidate);
}

#[test]
fn a_vote_reply_at_a_follower_is_ignored() {
    ignored(
        &mut follower(1, &[]),
        msg(2, 1, granted()),
        Reason::NotWaiting,
    );
}

#[test]
fn a_vote_reply_at_a_leader_is_ignored() {
    ignored(&mut leader(), msg(3, 1, granted()), Reason::NotWaiting);
}

#[test]
fn a_follower_follows_the_sender_of_an_append_entries() {
    let mut node = follower(1, &[]);
    node.step(msg(2, 1, heartbeat())).unwrap();
    assert_eq!(
        (node.status().role, node.status().leader),
        (Role::Follower, Some(NodeId(2)))
    );
}

#[test]
fn a_candidate_follows_the_sender_of_an_append_entries() {
    let mut node = candidate(3);
    node.step(msg(2, 1, heartbeat())).unwrap();
    let status = node.status();
    assert_eq!(
        (status.role, status.leader),
        (Role::Follower, Some(NodeId(2)))
    );
    assert_eq!(status.vote, Some(NodeId(1)));
}

#[test]
fn a_follower_follows_the_sender_of_an_install_snapshot_without_a_reply() {
    let mut node = follower(1, &[]);
    assert_eq!(node.step(msg(2, 1, install(4, 1, 1))), Ok(Stepped::Done));
    assert_eq!(node.status().leader, Some(NodeId(2)));
    assert_eq!(sent(&mut node), vec![]);
}

#[test]
fn a_candidate_follows_the_sender_of_an_install_snapshot() {
    let mut node = candidate(3);
    node.step(msg(2, 1, install(4, 1, 1))).unwrap();
    let status = node.status();
    assert_eq!(
        (status.role, status.leader),
        (Role::Follower, Some(NodeId(2)))
    );
}

#[test]
fn an_append_reply_at_a_follower_or_candidate_is_ignored() {
    ignored(
        &mut follower(1, &[]),
        msg(2, 1, accepted(0, 1)),
        Reason::NotWaiting,
    );
    ignored(
        &mut candidate(3),
        msg(2, 1, accepted(0, 1)),
        Reason::NotWaiting,
    );
}

#[test]
fn a_stale_term_at_a_leader_in_its_term_is_ignored() {
    ignored(&mut leader(), msg(2, 1, stale()), Reason::EarlierTerm);
}

// Leader answers, Raft 9.4 and 9.3.

fn peer(node: &Node, id: u64) -> Progress {
    let peers = node.status().peers;
    peers.iter().find(|(peer, _)| peer.0 == id).unwrap().1
}

/// A leader of term 7 with the log of the 9.3 example and its no-op at 11. Its
/// first round is sent, so the peers' `next` is 11.
fn leader_of_the_example() -> Node {
    let terms = [1, 1, 1, 4, 4, 5, 5, 6, 6, 6];
    let restored = Restored {
        term: Term(6),
        entries: terms
            .iter()
            .enumerate()
            .map(|(i, &term)| entry(i as u64 + 1, term))
            .collect(),
        ..Restored::default()
    };
    let mut node = node(3, restored);
    tick_until_candidate(&mut node);
    finish(&mut node);
    node.step(msg(2, 7, granted())).unwrap();
    finish(&mut node);
    node
}

#[test]
fn an_accepted_answer_raises_match_and_next_and_moves_the_commit() {
    let mut node = leader();
    let before = Progress {
        next: LogIndex(1),
        matched: LogIndex(0),
        confirmed: Round(0),
        active: false,
        pending: Some((LogIndex(1), Round(1))),
    };
    assert_eq!(peer(&node, 2), before);
    node.step(msg(2, 1, accepted(1, 1))).unwrap();
    let after = Progress {
        next: LogIndex(2),
        matched: LogIndex(1),
        confirmed: Round(1),
        active: true,
        pending: None,
    };
    assert_eq!(peer(&node, 2), after);
    // Its own persisted entry and this one are a majority, from the current term.
    assert_eq!(node.status().commit, LogIndex(1));
}

#[test]
fn a_rejection_marks_the_peer_active_and_confirmed() {
    let mut node = leader();
    node.step(msg(3, 1, rejected(0, 1, 1))).unwrap();
    let noted = Progress {
        next: LogIndex(1),
        matched: LogIndex(0),
        confirmed: Round(1),
        active: true,
        pending: None,
    };
    assert_eq!(peer(&node, 3), noted);
    assert_eq!(node.status().commit, LogIndex(0));
}

/// The hint row "our log is too short": no term, so `next` goes to the hint.
#[test]
fn a_rejection_with_no_conflict_term_moves_next_to_the_hint() {
    let mut node = leader_of_the_example();
    node.step(msg(2, 7, rejected(0, 7, 1))).unwrap();
    assert_eq!(peer(&node, 2).next, LogIndex(7));
}

/// The hint row "another term at `prev_index`", for a term the leader lacks.
#[test]
fn a_rejection_of_a_term_the_leader_lacks_moves_next_to_the_hint() {
    let mut node = leader_of_the_example();
    node.step(msg(2, 7, rejected(3, 7, 1))).unwrap();
    assert_eq!(peer(&node, 2).next, LogIndex(7));
}

/// The hint row "another term at `prev_index`", for a term the leader has.
#[test]
fn a_rejection_of_a_term_the_leader_has_moves_next_after_its_last_entry() {
    let mut node = leader_of_the_example();
    node.step(msg(2, 7, rejected(4, 4, 1))).unwrap();
    assert_eq!(peer(&node, 2).next, LogIndex(6));
}

#[test]
fn a_snapshot_position_counts_as_an_entry_of_its_term() {
    let restored = Restored {
        term: Term(3),
        snapshot: SnapshotMeta {
            index: LogIndex(5),
            term: Term(2),
        },
        entries: vec![entry(6, 3), entry(7, 3)],
        ..Restored::default()
    };
    let mut node = node(3, restored);
    tick_until_candidate(&mut node);
    finish(&mut node);
    node.step(msg(2, 4, granted())).unwrap();
    finish(&mut node);
    assert_eq!(peer(&node, 2).next, LogIndex(8));
    // Without the snapshot position the leader would have no term 2, and `next`
    // would go to the hint, 3.
    node.step(msg(2, 4, rejected(2, 3, 1))).unwrap();
    assert_eq!(peer(&node, 2).next, LogIndex(6));
}

/// The example of Raft design 9.3: three messages instead of eight.
#[test]
fn the_example_of_9_3_takes_three_messages() {
    let mut node = leader_of_the_example();
    node.step(msg(2, 7, rejected(3, 7, 1))).unwrap();
    assert_eq!(peer(&node, 2).next, LogIndex(7));
    node.step(msg(2, 7, rejected(2, 4, 1))).unwrap();
    assert_eq!(peer(&node, 2).next, LogIndex(4));
    node.step(msg(2, 7, accepted(3, 1))).unwrap();
    assert_eq!(
        peer(&node, 2),
        Progress {
            next: LogIndex(4),
            matched: LogIndex(3),
            confirmed: Round(1),
            active: true,
            pending: None,
        }
    );
    // Entry 3 is from term 1, not from this term, so nothing commits.
    assert_eq!(node.status().commit, LogIndex(0));
}

#[test]
fn a_rejection_never_moves_next_below_match_plus_one() {
    let mut node = leader_of_the_example();
    node.step(msg(2, 7, accepted(5, 1))).unwrap();
    assert_eq!(peer(&node, 2).matched, LogIndex(5));
    node.step(msg(2, 7, rejected(3, 1, 1))).unwrap();
    assert_eq!(peer(&node, 2).next, LogIndex(6));
}

#[test]
fn a_rejection_never_moves_next_above_where_it_is() {
    let mut node = leader_of_the_example();
    node.step(msg(2, 7, rejected(2, 4, 1))).unwrap();
    assert_eq!(peer(&node, 2).next, LogIndex(4));
    node.step(msg(2, 7, rejected(0, 9, 1))).unwrap();
    assert_eq!(peer(&node, 2).next, LogIndex(4));
}

#[test]
fn accepted_answers_in_either_order_leave_match_at_the_highest() {
    for order in [[5, 3], [3, 5]] {
        let mut node = leader_of_the_example();
        for match_index in order {
            node.step(msg(2, 7, accepted(match_index, 1))).unwrap();
        }
        assert_eq!(peer(&node, 2).matched, LogIndex(5), "{order:?}");
        assert_eq!(peer(&node, 2).next, LogIndex(11), "{order:?}");
        assert_eq!(node.status().commit, LogIndex(0), "{order:?}");
    }
}

/// R8. In the leader's own term the first of these replies would raise `match` and the
/// commit index, and the second would move `next`.
#[test]
fn replies_of_an_earlier_term_change_nothing() {
    let mut node = leader_of_the_example();
    let before = peer(&node, 2);
    assert_eq!(before.pending, Some((LogIndex(11), Round(1))));
    for body in [accepted(11, 1), rejected(0, 7, 1), stale()] {
        // `ignored` compares the whole status, so every peer and the commit index too.
        ignored(&mut node, msg(2, 6, body), Reason::EarlierTerm);
    }
}

// The stop (P3, cases 1 and 2). No queued message leaves and every later call fails.

fn stops(mut node: Node, message: Message, reason: StopReason) {
    let stopped = Error::Stopped(reason);
    assert_eq!(node.step(message), Err(stopped.clone()));
    assert_eq!(node.ready(), Err(stopped.clone()));
    assert_eq!(node.tick(), Err(stopped.clone()));
    assert_eq!(node.propose(vec![]), Err(stopped.clone()));
    assert_eq!(node.step(msg(2, 9, granted())), Err(stopped.clone()));
    assert_eq!(node.advance(), Err(stopped));
}

#[test]
fn p3_case_1_another_node_leads_the_term_we_lead() {
    for body in [heartbeat(), install(4, 1, 1)] {
        let mut node = leader();
        node.step(msg(3, 1, request_vote(0, 0))).unwrap(); // A reply is queued.
        let reason = StopReason::LeaderHeardAnother {
            term: Term(1),
            other: NodeId(2),
        };
        stops(node, msg(2, 1, body), reason);
    }
}

#[test]
fn p3_case_2_a_second_leader_of_a_term() {
    for body in [heartbeat(), install(4, 1, 1)] {
        let mut node = follower(1, &[]);
        node.step(msg(2, 1, heartbeat())).unwrap(); // A reply is queued.
        let reason = StopReason::TwoLeaders {
            term: Term(1),
            leader: NodeId(2),
            other: NodeId(3),
        };
        stops(node, msg(3, 1, body), reason);
    }
}

#[test]
fn p3_case_3_prev_term_differs_from_committed_entry() {
    let mut node = follower(1, &[(1, 1), (2, 1)]);
    // Advance commit to 2 via valid append message
    node.step(msg(
        2,
        1,
        append(0, 0, vec![entry(1, 1), entry(2, 1)], 2, 1),
    ))
    .unwrap();
    let _ = node.ready().unwrap();
    node.advance().unwrap();
    node.step(msg(2, 1, heartbeat())).unwrap(); // A reply is queued.

    // Now a leader in term 2 sends prev_index=2, prev_term=2 (committed index 2 has term 1)
    let message = msg(2, 2, append(2, 2, vec![], 2, 1));
    let reason = StopReason::CommittedConflict {
        index: LogIndex(2),
        expected: Term(1),
        other: Term(2),
    };
    stops(node, message, reason);
}

#[test]
fn p3_case_3_entry_in_message_differs_from_committed_entry() {
    let mut node = follower(1, &[(1, 1), (2, 1)]);
    // Advance commit to 2 via valid append message
    node.step(msg(
        2,
        1,
        append(0, 0, vec![entry(1, 1), entry(2, 1)], 2, 1),
    ))
    .unwrap();
    let _ = node.ready().unwrap();
    node.advance().unwrap();
    node.step(msg(2, 1, heartbeat())).unwrap(); // A reply is queued.

    // Now a leader in term 2 sends entries where index 2 has term 2 (committed is term 1)
    let message = msg(2, 2, append(0, 0, vec![entry(1, 1), entry(2, 2)], 2, 1));
    let reason = StopReason::CommittedConflict {
        index: LogIndex(2),
        expected: Term(1),
        other: Term(2),
    };
    stops(node, message, reason);
}

// Malformed messages. A later term doesn't count either.

fn malformed_at_follower(body: Body) {
    ignored(&mut follower(1, &[]), msg(2, 5, body), Reason::Malformed);
}

const ABOVE: u64 = (1 << 62) + 1;

#[test]
fn a_term_above_the_limit() {
    ignored(
        &mut follower(1, &[]),
        msg(2, ABOVE, granted()),
        Reason::Malformed,
    );
}

#[test]
fn an_index_above_the_limit() {
    malformed_at_follower(request_vote(ABOVE, 1));
    malformed_at_follower(append(ABOVE, 1, vec![], 0, 1));
    malformed_at_follower(append(0, 0, vec![], ABOVE, 1));
    malformed_at_follower(install(ABOVE, 1, 1));
    malformed_at_follower(accepted(ABOVE, 1));
    malformed_at_follower(rejected(0, ABOVE, 1));
    malformed_at_follower(rejected(ABOVE, 1, 1));
}

#[test]
fn an_entry_index_above_the_limit() {
    let limit = 1 << 62;
    malformed_at_follower(append(limit, 1, vec![entry(limit + 1, 1)], 0, 1));
}

#[test]
fn a_round_above_the_limit() {
    malformed_at_follower(append(0, 0, vec![], 0, ABOVE));
    malformed_at_follower(accepted(0, ABOVE));
}

#[test]
fn a_term_of_0() {
    ignored(
        &mut follower(1, &[]),
        msg(2, 0, granted()),
        Reason::Malformed,
    );
}

#[test]
fn a_last_index_without_a_last_term() {
    malformed_at_follower(request_vote(1, 0));
    malformed_at_follower(request_vote(0, 1));
}

#[test]
fn a_last_term_that_is_not_below_the_term() {
    malformed_at_follower(request_vote(1, 5));
}

#[test]
fn a_prev_index_without_a_prev_term() {
    malformed_at_follower(append(1, 0, vec![], 0, 1));
    malformed_at_follower(append(0, 1, vec![], 0, 1));
}

#[test]
fn a_prev_term_above_the_term() {
    malformed_at_follower(append(1, 6, vec![], 0, 1));
}

#[test]
fn a_prev_term_above_the_first_entry() {
    malformed_at_follower(append(1, 3, vec![entry(2, 2)], 0, 1));
}

#[test]
fn entries_with_a_gap() {
    malformed_at_follower(append(0, 0, vec![entry(2, 1)], 0, 1));
    malformed_at_follower(append(0, 0, vec![entry(1, 1), entry(3, 1)], 0, 1));
}

#[test]
fn an_entry_of_term_0() {
    malformed_at_follower(append(0, 0, vec![entry(1, 0)], 0, 1));
}

#[test]
fn entry_terms_that_go_down() {
    malformed_at_follower(append(0, 0, vec![entry(1, 3), entry(2, 2)], 0, 1));
}

#[test]
fn an_entry_above_the_term() {
    malformed_at_follower(append(0, 0, vec![entry(1, 6)], 0, 1));
}

fn command(len: u64) -> Entry {
    let command = vec![0; usize::try_from(len).unwrap()];
    Entry {
        payload: Payload::Command(command),
        ..entry(1, 1)
    }
}

/// A proposed command entry: `Command(vec![value])` at the given index and term.
fn cmd(index: u64, value: u8) -> Entry {
    Entry {
        index: LogIndex(index),
        payload: Payload::Command(vec![value]),
        ..entry(1, 1)
    }
}

#[test]
fn a_command_that_is_too_large() {
    malformed_at_follower(append(0, 0, vec![command(MAX_COMMAND_BYTES + 1)], 0, 1));
    let largest = append(0, 0, vec![command(MAX_COMMAND_BYTES)], 0, 1);
    assert_eq!(follower(1, &[]).step(msg(2, 5, largest)), Ok(Stepped::Done));
}

#[test]
fn a_snapshot_index_of_0() {
    malformed_at_follower(install(0, 1, 1));
}

#[test]
fn a_snapshot_term_of_0() {
    malformed_at_follower(install(1, 0, 1));
}

#[test]
fn a_snapshot_term_above_the_term() {
    malformed_at_follower(install(1, 6, 1));
}

#[test]
fn a_round_of_0() {
    malformed_at_follower(append(0, 0, vec![], 0, 0));
    malformed_at_follower(install(1, 1, 0));
    malformed_at_follower(accepted(0, 0));
    malformed_at_follower(rejected(0, 1, 0));
}

#[test]
fn a_conflict_index_of_0() {
    malformed_at_follower(rejected(0, 0, 1));
}

// Impossible messages: they contradict what the node knows.

#[test]
fn a_reply_to_a_round_that_was_never_sent() {
    ignored(&mut leader(), msg(2, 1, accepted(0, 2)), Reason::Impossible);
    ignored(
        &mut leader(),
        msg(2, 1, rejected(0, 1, 2)),
        Reason::Impossible,
    );
}

#[test]
fn a_match_index_above_the_last_index() {
    ignored(&mut leader(), msg(2, 1, accepted(2, 1)), Reason::Impossible);
}

// The vote (Raft design 8.2).

#[test]
fn a_follower_grants_one_vote_and_repeats_it() {
    let mut node = follower(1, &[]);
    node.step(msg(2, 1, request_vote(0, 0))).unwrap();
    assert_eq!(node.status().vote, Some(NodeId(2)));
    assert_eq!(reply(&mut node), (2, 1, granted()));
    node.step(msg(3, 1, request_vote(0, 0))).unwrap();
    assert_eq!(reply(&mut node), (3, 1, refused()));
    node.step(msg(2, 1, request_vote(0, 0))).unwrap();
    assert_eq!(reply(&mut node), (2, 1, granted()));
}

#[test]
fn no_vote_while_the_leader_of_the_term_is_known() {
    let mut node = follower(1, &[]);
    node.step(msg(2, 1, heartbeat())).unwrap();
    sent(&mut node);
    node.step(msg(3, 1, request_vote(0, 0))).unwrap();
    assert_eq!(reply(&mut node), (3, 1, refused()));
    assert_eq!(node.status().vote, None);
}

#[test]
fn a_vote_only_for_a_log_that_is_at_least_as_up_to_date() {
    // Our log ends with term 2 at index 2.
    for (last_index, last_term, vote) in [
        (9, 1, false),
        (1, 2, false),
        (2, 2, true),
        (3, 2, true),
        (1, 3, true),
    ] {
        let mut node = follower(4, &[(1, 1), (2, 2)]);
        node.step(msg(2, 4, request_vote(last_index, last_term)))
            .unwrap();
        let body = Body::VoteReply { granted: vote };
        assert_eq!(reply(&mut node), (2, 4, body), "{last_index} {last_term}");
    }
}

// `AppendEntries`, Raft 9.2: a conflict at `prev_index` removes the old entry
// and everything after it, appends the message's entries, moves the commit to
// the message's commit and answers the end of the message.

#[test]
fn a_conflict_at_prev_index_replaces_the_entries_and_moves_the_commit() {
    let mut node = follower(2, &[(1, 1), (2, 1)]);
    let body = append(1, 1, vec![entry(2, 2), entry(3, 2)], 3, 7);
    node.step(msg(2, 2, body)).unwrap();
    assert_eq!(
        node.log().entries(),
        [entry(1, 1), entry(2, 2), entry(3, 2)]
    );
    // It dropped to the index just before the replaced entry, and is raised only in
    // advance.
    assert_eq!(node.status().persisted, LogIndex(1));
    assert_eq!(node.status().commit, LogIndex(3));
    assert_eq!(reply(&mut node), (2, 2, accepted(3, 7)));
}

fn with_snapshot_at_5() -> Node {
    let restored = Restored {
        term: Term(3),
        snapshot: SnapshotMeta {
            index: LogIndex(5),
            term: Term(2),
        },
        entries: vec![entry(6, 2), entry(7, 2)],
        ..Restored::default()
    };
    node(3, restored)
}

fn with_snapshot_at_10() -> Node {
    let restored = Restored {
        term: Term(5),
        snapshot: SnapshotMeta {
            index: LogIndex(10),
            term: Term(4),
        },
        entries: vec![entry(11, 4), entry(12, 4)],
        ..Restored::default()
    };
    node(3, restored)
}

#[test]
fn a_prev_index_below_the_snapshot_is_accepted_at_the_snapshot() {
    let mut node = with_snapshot_at_5();
    node.step(msg(2, 3, append(3, 1, vec![], 0, 1))).unwrap();
    assert_eq!(reply(&mut node), (2, 3, accepted(5, 1)));
}

#[test]
fn a_prev_index_above_the_log_is_rejected_with_its_end() {
    let mut node = follower(2, &[(1, 1)]);
    node.step(msg(2, 2, append(4, 2, vec![], 0, 1))).unwrap();
    assert_eq!(reply(&mut node), (2, 2, rejected(0, 2, 1)));
}

#[test]
fn another_term_at_prev_index_is_rejected_with_its_first_index() {
    let mut node = follower(3, &[(1, 1), (2, 2), (3, 2)]);
    node.step(msg(2, 3, append(3, 3, vec![], 0, 1))).unwrap();
    assert_eq!(reply(&mut node), (2, 3, rejected(2, 2, 1)));
}

/// The hint never points at or below the commit index.
#[test]
fn a_rejection_does_not_point_into_what_is_committed() {
    let mut node = with_snapshot_at_5();
    node.step(msg(2, 3, append(7, 3, vec![], 0, 1))).unwrap();
    assert_eq!(reply(&mut node), (2, 3, rejected(2, 6, 1)));
}

// Entries beyond the log are appended, in order.

#[test]
fn entries_beyond_the_log_are_appended() {
    let mut node = follower(1, &[(1, 1)]);
    node.step(msg(2, 1, append(1, 1, vec![entry(2, 1)], 0, 1)))
        .unwrap();
    assert_eq!(node.log().entries(), [entry(1, 1), entry(2, 1)]);
    // Appending raises it only in advance, so it stays at its start.
    assert_eq!(node.status().persisted, LogIndex(1));
    assert_eq!(node.status().commit, LogIndex(0));
    assert_eq!(reply(&mut node), (2, 1, accepted(2, 1)));
}

#[test]
fn an_entry_that_is_already_there_is_skipped() {
    let mut node = follower(1, &[(1, 1), (2, 1)]);
    node.step(msg(2, 1, append(1, 1, vec![entry(2, 1)], 0, 1)))
        .unwrap();
    assert_eq!(node.log().entries(), [entry(1, 1), entry(2, 1)]);
    assert_eq!(node.status().persisted, LogIndex(2));
    assert_eq!(reply(&mut node), (2, 1, accepted(2, 1)));
}

// A real conflict removes the entry and everything after it, and lowers
// persisted.

#[test]
fn a_conflict_removes_the_entry_and_everything_after_it() {
    let mut node = follower(1, &[(1, 1), (2, 1), (3, 2), (4, 2)]);
    node.step(msg(2, 1, append(2, 1, vec![entry(3, 1)], 0, 1)))
        .unwrap();
    assert_eq!(
        node.log().entries(),
        [entry(1, 1), entry(2, 1), entry(3, 1)]
    );
    // It dropped to the index just before the first replaced entry.
    assert_eq!(node.status().persisted, LogIndex(2));
    assert_eq!(reply(&mut node), (2, 1, accepted(3, 1)));
}

// A late message that stops before the end removes nothing: entry 5 stays,
// and the answer is 4, not 5.

#[test]
fn a_shorter_late_message_removes_nothing() {
    let mut node = follower(1, &[(1, 1), (2, 1), (3, 1), (4, 1), (5, 1)]);
    node.step(msg(2, 1, append(3, 1, vec![entry(4, 1)], 0, 1)))
        .unwrap();
    let kept = [
        entry(1, 1),
        entry(2, 1),
        entry(3, 1),
        entry(4, 1),
        entry(5, 1),
    ];
    assert_eq!(node.log().entries(), kept);
    assert_eq!(node.status().persisted, LogIndex(5));
    assert_eq!(reply(&mut node), (2, 1, accepted(4, 1)));
}

// covered is the end of what the message reached, not the end of the log.

#[test]
fn covered_is_not_the_end_of_the_log() {
    let mut node = follower(1, &[(1, 1), (2, 1), (3, 1), (4, 1), (5, 5)]);
    node.step(msg(2, 1, append(4, 1, vec![], 0, 1))).unwrap();
    let kept = [
        entry(1, 1),
        entry(2, 1),
        entry(3, 1),
        entry(4, 1),
        entry(5, 5),
    ];
    assert_eq!(node.log().entries(), kept);
    assert_eq!(reply(&mut node), (2, 1, accepted(4, 1)));
}

// The commit index is the minimum of the message's and covered, and it never
// goes down.

#[test]
fn the_commit_index_is_the_minimum_and_never_goes_down() {
    let mut node = follower(1, &[(1, 1), (2, 1), (3, 1)]);
    node.step(msg(2, 1, append(3, 1, vec![], 3, 1))).unwrap();
    assert_eq!(node.status().commit, LogIndex(3));
    assert_eq!(reply(&mut node), (2, 1, accepted(3, 1)));
    node.step(msg(2, 1, append(2, 1, vec![entry(3, 1)], 0, 1)))
        .unwrap();
    assert_eq!(node.status().commit, LogIndex(3));
    assert_eq!(reply(&mut node), (2, 1, accepted(3, 1)));
}

// The example of 10.3: the leader of term 3 has 1:1, 2:2 and 3:3, its commit
// is 3, and it sends a heartbeat with `prev_index` 2, term 2, commit 3. The
// follower's leftover 3:2 keeps the commit at the end of the message, not at
// the end of its log.

#[test]
fn a_leftover_entry_holds_the_commit_at_the_end_of_the_message() {
    let mut node = follower(1, &[(1, 1), (2, 2), (3, 2)]);
    node.step(msg(2, 3, append(2, 2, vec![], 3, 1))).unwrap();
    assert_eq!(node.status().commit, LogIndex(2));
    assert_eq!(
        node.log().entries(),
        [entry(1, 1), entry(2, 2), entry(3, 2)]
    );
    assert_eq!(reply(&mut node), (2, 3, accepted(2, 1)));
}

// prev_index below the snapshot: entries up to the snapshot are skipped, the
// rest are handled as usual, and the answer is at least the snapshot index.

#[test]
fn a_prev_index_below_the_snapshot_skips_to_the_snapshot() {
    let mut node = with_snapshot_at_10();
    node.step(msg(
        2,
        5,
        append(
            7,
            4,
            vec![
                entry(8, 4),
                entry(9, 4),
                entry(10, 4),
                entry(11, 4),
                entry(12, 4),
            ],
            0,
            1,
        ),
    ))
    .unwrap();
    assert_eq!(node.log().entries(), [entry(11, 4), entry(12, 4)]);
    assert_eq!(reply(&mut node), (2, 5, accepted(12, 1)));
}

#[test]
fn a_prev_index_below_the_snapshot_with_nothing_left_answers_the_snapshot() {
    let mut node = with_snapshot_at_10();
    node.step(msg(
        2,
        5,
        append(7, 4, vec![entry(8, 4), entry(9, 4)], 0, 1),
    ))
    .unwrap();
    assert_eq!(node.log().entries(), [entry(11, 4), entry(12, 4)]);
    assert_eq!(reply(&mut node), (2, 5, accepted(10, 1)));
}

// Heartbeats and proposals.

#[test]
fn a_broadcast_is_a_heartbeat_to_every_peer_every_heartbeat_ticks() {
    let config = Config {
        heartbeat_ticks: 3,
        ..config(3)
    };
    let mut node = Node::new(config, Restored::default(), 1).unwrap();
    tick_until_candidate(&mut node);
    finish(&mut node);
    node.step(msg(2, 1, granted())).unwrap();
    finish(&mut node);
    // The first round carries the no-op to both peers, so answer it and clear `pending`.
    node.step(msg(2, 1, accepted(1, 1))).unwrap();
    node.step(msg(3, 1, accepted(1, 1))).unwrap();
    let to = |peer: u64, body: Body| Message {
        from: NodeId(1),
        to: NodeId(peer),
        term: Term(1),
        body,
    };
    node.propose(vec![1]).unwrap();
    // The answer opened room: the next Ready sends a fresh round-1 batch to both peers.
    assert_eq!(
        sent(&mut node),
        vec![
            to(2, append(1, 1, vec![cmd(2, 1)], 1, 1)),
            to(3, append(1, 1, vec![cmd(2, 1)], 1, 1))
        ]
    );
    // No batch is unanswered now, and nothing is due until the ticks.
    node.tick().unwrap();
    assert_eq!(sent(&mut node), vec![]);
    node.tick().unwrap();
    assert_eq!(sent(&mut node), vec![]);
    // Three ticks: the broadcast carries no entries because the batch already went out.
    node.tick().unwrap();
    assert_eq!(
        sent(&mut node),
        vec![
            to(2, append(1, 1, vec![], 1, 2)),
            to(3, append(1, 1, vec![], 1, 2))
        ]
    );
    node.tick().unwrap();
    assert_eq!(sent(&mut node), vec![]);
    node.tick().unwrap();
    assert_eq!(sent(&mut node), vec![]);
    node.tick().unwrap();
    assert_eq!(
        sent(&mut node),
        vec![
            to(2, append(1, 1, vec![], 1, 3)),
            to(3, append(1, 1, vec![], 1, 3))
        ]
    );
}

#[test]
fn a_leader_without_peers_counts_its_rounds_and_has_no_work() {
    let mut node = node(1, Restored::default());
    tick_until_candidate(&mut node);
    while node.ready().unwrap().is_some() {
        node.advance().unwrap();
    }
    let round = node.status().round;
    node.tick().unwrap();
    assert_eq!(node.ready(), Ok(None));
    assert_eq!(node.status().round, Round(round.0 + 1));
}

#[test]
fn only_a_leader_takes_a_command() {
    let mut node = follower(1, &[]);
    assert_eq!(
        node.propose(vec![1]),
        Err(Error::NotLeader { leader: None })
    );
    node.step(msg(2, 1, heartbeat())).unwrap();
    let leader = Some(NodeId(2));
    assert_eq!(node.propose(vec![1]), Err(Error::NotLeader { leader }));
    assert_eq!(node.log().entries(), []);
}

#[test]
fn a_leader_appends_a_command_and_says_where() {
    let mut node = leader();
    assert_eq!(node.propose(vec![7]), Ok((Term(1), LogIndex(2))));
    let appended = Entry {
        payload: Payload::Command(vec![7]),
        ..entry(2, 1)
    };
    assert_eq!(node.log().entries()[1..], [appended]);
}

#[test]
fn a_command_above_the_limit_is_refused() {
    let mut node = leader();
    let bytes = |len: u64| vec![0; usize::try_from(len).unwrap()];
    assert_eq!(
        node.propose(bytes(MAX_COMMAND_BYTES + 1)),
        Err(Error::TooLarge)
    );
    assert_eq!(node.log().entries().len(), 1);
    assert!(node.propose(bytes(MAX_COMMAND_BYTES)).is_ok());
}

// The election timer, one test for each row of the table in Raft design 5.

fn tick(node: &mut Node, times: u64) {
    for _ in 0..times {
        node.tick().unwrap();
    }
}

#[test]
fn timer_a_start_begins_with_no_leader_and_a_new_timeout() {
    let status = follower(1, &[]).status();
    assert_eq!((status.elapsed, status.leader), (0, None));
    assert!((10..20).contains(&status.timeout));
}

#[test]
fn timer_a_message_from_the_leader_resets_it() {
    for body in [heartbeat(), install(4, 1, 1)] {
        let mut node = follower(1, &[]);
        tick(&mut node, 5);
        node.step(msg(2, 1, body)).unwrap();
        assert_eq!(
            (node.status().elapsed, node.status().leader),
            (0, Some(NodeId(2)))
        );
    }
}

#[test]
fn timer_a_new_vote_resets_it() {
    let mut node = follower(1, &[]);
    tick(&mut node, 5);
    node.step(msg(2, 1, request_vote(0, 0))).unwrap();
    assert_eq!(node.status().elapsed, 0);
}

#[test]
fn timer_an_election_resets_it_and_draws_a_new_timeout() {
    let mut node = follower(1, &[]);
    node.step(msg(2, 1, heartbeat())).unwrap();
    sent(&mut node);
    let mut timeouts = BTreeSet::new();
    for _ in 0..20 {
        let term = node.status().term;
        while node.status().term == term {
            node.tick().unwrap();
        }
        let status = node.status();
        assert_eq!((status.elapsed, status.leader), (0, None));
        timeouts.insert(status.timeout);
        sent(&mut node);
    }
    assert!(timeouts.len() > 1, "{timeouts:?}");
}

#[test]
fn timer_becoming_a_follower_resets_it() {
    for message in [msg(2, 1, heartbeat()), msg(2, 5, refused())] {
        let mut node = candidate(3);
        tick(&mut node, 5);
        node.step(message).unwrap();
        assert_eq!(
            (node.status().role, node.status().elapsed),
            (Role::Follower, 0)
        );
    }
}

#[test]
fn timer_becoming_a_follower_draws_a_new_timeout() {
    let mut node = candidate(3);
    let changed = (0..20).any(|_| {
        tick_until_candidate(&mut node);
        sent(&mut node);
        let status = node.status();
        node.step(msg(2, status.term.0 + 1, refused())).unwrap();
        node.status().timeout != status.timeout
    });
    assert!(changed);
}

#[test]
fn timer_becoming_the_leader_resets_it() {
    let mut node = candidate(3);
    tick(&mut node, 5);
    node.step(msg(2, 1, granted())).unwrap();
    assert_eq!(
        (node.status().role, node.status().elapsed),
        (Role::Leader, 0)
    );
}

#[test]
fn timer_a_higher_term_does_not_reset_a_follower() {
    let mut node = follower(1, &[]);
    tick(&mut node, 5);
    node.step(msg(2, 9, refused())).unwrap();
    assert_eq!((node.status().term, node.status().elapsed), (Term(9), 5));
}

#[test]
fn timer_a_refused_vote_does_not_reset_it() {
    let mut node = follower(4, &[(1, 2)]);
    tick(&mut node, 5);
    node.step(msg(2, 4, request_vote(1, 1))).unwrap();
    assert_eq!(node.status().elapsed, 5);
}

#[test]
fn timer_a_repeated_vote_does_not_reset_it() {
    let mut node = follower(1, &[]);
    node.step(msg(2, 1, request_vote(0, 0))).unwrap();
    sent(&mut node);
    tick(&mut node, 5);
    node.step(msg(2, 1, request_vote(0, 0))).unwrap();
    assert_eq!(node.status().elapsed, 5);
}

// PreVote and CheckQuorum, behind one switch (Raft design 6.1, 8.1, 8.4).

fn pre_vote(proposed: u64, last_index: u64, last_term: u64) -> Body {
    Body::PreVote {
        proposed_term: Term(proposed),
        last_index: LogIndex(last_index),
        last_term: Term(last_term),
    }
}

fn pre_reply(proposed: u64, granted: bool) -> Body {
    Body::PreVoteReply {
        proposed_term: Term(proposed),
        granted,
    }
}

/// Node 1 of three with the switch on.
fn switched(term: u64, entries: &[(u64, u64)]) -> Node {
    let restored = Restored {
        term: Term(term),
        entries: entries.iter().map(|&(i, t)| entry(i, t)).collect(),
        ..Restored::default()
    };
    let mut config = config(3);
    config.stability_checks = true;
    Node::new(config, restored, 1).unwrap()
}

fn tick_until(node: &mut Node, role: Role) {
    for _ in 0..40 {
        if node.status().role == role {
            return;
        }
        node.tick().unwrap();
    }
    panic!("never {role:?}: {:?}", node.status());
}

/// A pre-candidate of term 3 whose requests have left.
fn pre_candidate() -> Node {
    let mut node = switched(3, &[]);
    tick_until(&mut node, Role::PreCandidate);
    sent(&mut node);
    node
}

/// The leader of term 1 with the switch on.
fn switched_leader() -> Node {
    let mut node = switched(0, &[]);
    tick_until(&mut node, Role::PreCandidate);
    node.step(msg(2, 0, pre_reply(1, true))).unwrap();
    finish(&mut node);
    node.step(msg(2, 1, granted())).unwrap();
    finish(&mut node);
    assert_eq!(node.status().role, Role::Leader);
    node
}

/// Term, vote, the ticks since the timer was reset, and the timeout.
fn timer(node: &Node) -> (Term, Option<NodeId>, u64, u64) {
    let status = node.status();
    (status.term, status.vote, status.elapsed, status.timeout)
}

#[test]
fn a_pre_vote_changes_nothing() {
    let mut node = switched(1, &[]);
    node.tick().unwrap();
    let before = timer(&node);
    assert_eq!(node.step(msg(2, 1, pre_vote(2, 0, 0))), Ok(Stepped::Done));
    assert_eq!(timer(&node), before);
    assert_eq!(reply(&mut node), (2, 1, pre_reply(2, true)));
}

#[test]
fn every_reason_to_grant_or_refuse_a_pre_vote() {
    fn answer(node: &mut Node, term: u64, body: Body) -> (u64, u64, Body) {
        node.step(msg(2, term, body)).unwrap();
        reply(node)
    }
    // The proposed term is not higher than ours.
    let mut node = switched(3, &[]);
    assert_eq!(
        answer(&mut node, 2, pre_vote(3, 0, 0)),
        (2, 3, pre_reply(3, false))
    );
    // The sender's log is less up to date.
    let mut node = switched(3, &[(1, 2)]);
    assert_eq!(
        answer(&mut node, 3, pre_vote(4, 1, 1)),
        (2, 3, pre_reply(4, false))
    );
    // We lead.
    let mut node = switched_leader();
    sent(&mut node);
    assert_eq!(
        answer(&mut node, 1, pre_vote(2, 9, 1)),
        (2, 1, pre_reply(2, false))
    );
    // We heard from a leader within E ticks, and no longer after that.
    let mut node = switched(3, &[]);
    node.step(msg(3, 3, heartbeat())).unwrap();
    sent(&mut node);
    assert_eq!(
        answer(&mut node, 3, pre_vote(4, 0, 0)),
        (2, 3, pre_reply(4, false))
    );
    tick(&mut node, 10);
    sent(&mut node);
    assert_eq!(node.status().leader, Some(NodeId(3)), "still known");
    assert_eq!(
        answer(&mut node, 3, pre_vote(4, 0, 0)),
        (2, 3, pre_reply(4, true))
    );
}

#[test]
fn a_pre_vote_is_answered_whatever_the_switch_says() {
    let mut node = follower(1, &[]);
    node.step(msg(2, 1, pre_vote(2, 0, 0))).unwrap();
    assert_eq!(reply(&mut node), (2, 1, pre_reply(2, true)));
    // Before the first election the term is 0.
    let mut node = follower(0, &[]);
    node.step(msg(2, 0, pre_vote(1, 0, 0))).unwrap();
    assert_eq!(reply(&mut node), (2, 0, pre_reply(1, true)));
}

#[test]
fn a_timeout_with_the_switch_on_asks_first() {
    let mut node = switched(3, &[(1, 2)]);
    tick_until(&mut node, Role::PreCandidate);
    let status = node.status();
    assert_eq!((status.term, status.vote), (Term(3), None));
    assert_eq!(status.votes, [NodeId(1)]);
    let messages = sent(&mut node);
    let bodies: Vec<(u64, u64, Body)> = messages
        .into_iter()
        .map(|m| (m.to.0, m.term.0, m.body))
        .collect();
    assert_eq!(
        bodies,
        [(2, 3, pre_vote(4, 1, 2)), (3, 3, pre_vote(4, 1, 2))]
    );
    // The next timeout asks again, in the same term.
    tick(&mut node, status.timeout);
    assert_eq!(node.status().role, Role::PreCandidate);
    assert_eq!(sent(&mut node).len(), 2);
}

#[test]
fn one_node_with_the_switch_on_asks_nobody() {
    let mut config = config(1);
    config.stability_checks = true;
    let mut node = Node::new(config, Restored::default(), 1).unwrap();
    tick_until(&mut node, Role::Candidate);
    finish(&mut node);
    assert_eq!(node.status().role, Role::Leader);
}

#[test]
fn a_majority_of_pre_votes_without_votes_gives_no_leader() {
    let mut node = pre_candidate();
    node.step(msg(2, 3, pre_reply(4, true))).unwrap();
    assert_eq!(node.status().role, Role::Candidate);
    assert_eq!(node.status().term, Term(4));
    finish(&mut node);
    // A second pre-vote, from a node that is behind, is no vote.
    ignored(&mut node, msg(3, 3, pre_reply(4, true)), Reason::NotWaiting);
    assert_eq!(node.status().role, Role::Candidate);
    assert_eq!(node.status().votes, [NodeId(1)]);
}

#[test]
fn a_pre_vote_counts_only_if_granted_for_the_next_term() {
    let mut node = pre_candidate();
    node.step(msg(2, 3, pre_reply(4, false))).unwrap();
    ignored(&mut node, msg(2, 3, pre_reply(5, true)), Reason::NotWaiting);
    assert_eq!(node.status().role, Role::PreCandidate);
    assert_eq!(node.status().votes, [NodeId(1)]);
}

#[test]
fn a_vote_or_a_heartbeat_makes_a_pre_candidate_a_follower() {
    let mut node = pre_candidate();
    node.step(msg(2, 3, request_vote(0, 0))).unwrap();
    let status = node.status();
    assert_eq!(
        (status.role, status.vote, status.votes),
        (Role::Follower, Some(NodeId(2)), vec![])
    );
    let mut node = pre_candidate();
    node.step(msg(2, 3, heartbeat())).unwrap();
    assert_eq!(node.status().role, Role::Follower);
    assert_eq!(node.status().leader, Some(NodeId(2)));
}

#[test]
fn row_2_a_pre_vote_is_answered_before_the_term_rules() {
    // A lower term is not refused as stale, and a higher one is not taken.
    let mut node = switched(3, &[]);
    node.step(msg(2, 1, pre_vote(2, 0, 0))).unwrap();
    assert_eq!(reply(&mut node), (2, 3, pre_reply(2, false)));
    node.step(msg(2, 8, pre_vote(9, 0, 0))).unwrap();
    assert_eq!(node.status().term, Term(3));
    assert_eq!(reply(&mut node), (2, 3, pre_reply(9, true)));
}

#[test]
fn row_3_a_pre_vote_reply_of_a_lower_term_counts_only_as_one() {
    let mut node = pre_candidate();
    node.step(msg(2, 1, pre_reply(4, true))).unwrap();
    assert_eq!(node.status().role, Role::Candidate);
    assert_eq!(node.status().term, Term(4));
    // One of a higher term is taken as any message of a higher term.
    let mut node = pre_candidate();
    node.step(msg(2, 7, pre_reply(4, false))).unwrap();
    assert_eq!(
        (node.status().role, node.status().term),
        (Role::Follower, Term(7))
    );
}

#[test]
fn row_4_a_vote_request_is_ignored_while_a_leader_is_heard() {
    let mut node = switched(3, &[]);
    node.step(msg(3, 3, heartbeat())).unwrap();
    sent(&mut node);
    ignored(
        &mut node,
        msg(2, 4, request_vote(0, 0)),
        Reason::LeaderAlive,
    );
    let mut node = switched_leader();
    sent(&mut node);
    ignored(
        &mut node,
        msg(2, 2, request_vote(9, 1)),
        Reason::LeaderAlive,
    );
    // Without the switch the higher term counts.
    let mut node = follower(3, &[]);
    node.step(msg(3, 3, heartbeat())).unwrap();
    sent(&mut node);
    node.step(msg(2, 4, request_vote(0, 0))).unwrap();
    assert_eq!(node.status().term, Term(4));
}

#[test]
fn malformed_pre_votes() {
    let mut node = switched(3, &[]);
    for body in [
        pre_vote(5, 0, 0),
        pre_vote(4, 1, 0),
        pre_vote(4, 0, 1),
        pre_vote(4, 1, 4),
        pre_vote(4, ABOVE, 1),
    ] {
        ignored(&mut node, msg(2, 3, body), Reason::Malformed);
    }
    ignored(
        &mut node,
        msg(2, ABOVE, pre_vote(ABOVE + 1, 0, 0)),
        Reason::Malformed,
    );
    for body in [
        pre_reply(0, false),
        pre_reply(3, true),
        pre_reply(ABOVE, false),
    ] {
        ignored(&mut node, msg(2, 3, body), Reason::Malformed);
    }
}

#[test]
fn a_cut_off_leader_is_a_follower_within_2e_ticks() {
    let mut node = switched_leader();
    sent(&mut node);
    node.step(msg(2, 1, accepted(1, 1))).unwrap();
    // E is 10. The answer counts for the first check, and none counts for the second.
    for _ in 0..19 {
        node.tick().unwrap();
        sent(&mut node);
        assert_eq!(node.status().role, Role::Leader);
    }
    node.tick().unwrap();
    let status = node.status();
    assert_eq!(
        (status.role, status.term, status.leader, status.vote),
        (Role::Follower, Term(1), None, Some(NodeId(1)))
    );
}

#[test]
fn a_leader_with_only_rejections_stays() {
    let mut node = switched_leader();
    sent(&mut node);
    for _ in 0..40 {
        node.tick().unwrap();
        sent(&mut node);
        let round = node.status().round.0;
        node.step(msg(2, 1, rejected(0, 1, round))).unwrap();
        sent(&mut node);
    }
    assert_eq!(node.status().role, Role::Leader);
}

#[test]
fn at_most_one_unanswered_batch_per_peer_and_answer_clears_it() {
    let mut node = leader();
    node.propose(vec![10]).unwrap();
    // The first round already holds an unanswered batch for both peers: no second is sent.
    let ready1 = node.ready().unwrap().unwrap();
    assert_eq!(ready1.messages, Vec::new());
    node.advance().unwrap();
    assert_eq!(peer(&node, 2).pending, Some((LogIndex(1), Round(1))));

    // Answering the first batch clears it: `next` moves, the commit moves, room opens.
    node.step(msg(2, 1, accepted(1, 1))).unwrap();
    assert_eq!(peer(&node, 2).pending, None);
    assert_eq!(node.status().commit, LogIndex(1));

    // What is proposed in the meantime goes into the next batch, with what went out before.
    node.propose(vec![20]).unwrap();
    let ready2 = node.ready().unwrap().unwrap();
    node.advance().unwrap();
    // While its first batch is unanswered, peer 3 gets nothing.
    assert!(ready2.messages.iter().all(|m| m.to != NodeId(3)));
    assert_eq!(peer(&node, 3).pending, Some((LogIndex(1), Round(1))));
    let msg2 = ready2
        .messages
        .into_iter()
        .find(|m| m.to == NodeId(2))
        .unwrap();
    assert_eq!(
        msg2.body,
        Body::AppendEntries {
            prev_index: LogIndex(1),
            prev_term: Term(1),
            entries: vec![cmd(2, 10), cmd(3, 20)],
            commit: LogIndex(1),
            round: Round(1),
        }
    );
    assert_eq!(peer(&node, 2).pending, Some((LogIndex(3), Round(1))));

    node.step(msg(2, 1, accepted(3, 1))).unwrap();
    assert_eq!(peer(&node, 2).pending, None);
    assert_eq!(node.status().commit, LogIndex(3));
}

#[test]
fn a_batch_that_a_later_round_doesnt_confirm_is_sent_again() {
    let mut node = leader();
    // The first round already carries entry 1; it is still unanswered.
    node.propose(vec![10]).unwrap();
    let _ = sent(&mut node);
    assert_eq!(peer(&node, 2).pending, Some((LogIndex(1), Round(1))));

    // The heartbeat round comes up: a lost batch needs no timer of its own.
    node.tick().unwrap();
    let ready_hb = node.ready().unwrap().unwrap();
    node.advance().unwrap();
    let hb = ready_hb
        .messages
        .into_iter()
        .find(|m| m.to == NodeId(2))
        .unwrap();
    // A broadcast carries entries only when the peer has no unanswered batch.
    // `next` is still 1, so the heartbeat looks back to index 0, which no term owns.
    assert_eq!(hb.body, append(0, 0, vec![], 0, 2));

    // The peer answers the later round without the entry of the batch. So the batch was lost.
    node.step(msg(2, 1, accepted(0, 2))).unwrap();
    assert_eq!(peer(&node, 2).pending, None);
    assert_eq!(peer(&node, 2).matched, LogIndex(0));

    // Entry 1 is sent again without another heartbeat, with entry 2 behind it.
    let resend = sent(&mut node);
    let to_2 = resend.iter().find(|m| m.to == NodeId(2)).unwrap();
    assert_eq!(to_2.body, append(0, 0, vec![entry(1, 1), cmd(2, 10)], 0, 2));
}

#[test]
fn both_batch_limits_are_respected() {
    let mut cfg = config(3);
    cfg.max_batch_entries = 2;
    let mut node = Node::new(cfg, Restored::default(), 1).unwrap();
    tick_until_candidate(&mut node);
    finish(&mut node);
    node.step(msg(2, 1, granted())).unwrap();
    finish(&mut node);

    // Room opens on peer 2 when its first batch is answered.
    node.step(msg(2, 1, accepted(1, 1))).unwrap();
    assert_eq!(peer(&node, 2).pending, None);

    for i in 1..=5 {
        node.propose(vec![i]).unwrap();
    }
    let batch = sent(&mut node)
        .into_iter()
        .find(|m| m.to == NodeId(2))
        .unwrap();
    // The batch stops at the entry limit: entries 2 and 3, not the 5 proposed.
    assert_eq!(
        batch.body,
        append(
            1,
            1,
            vec![
                Entry {
                    index: LogIndex(2),
                    payload: Payload::Command(vec![1]),
                    ..entry(1, 1)
                },
                Entry {
                    index: LogIndex(3),
                    payload: Payload::Command(vec![2]),
                    ..entry(1, 1)
                }
            ],
            1,
            1
        )
    );
    assert_eq!(peer(&node, 2).pending, Some((LogIndex(3), Round(1))));

    // The byte limit is the first to bite: a command near the ceiling takes a batch to itself.
    let mut cfg = config(3);
    cfg.max_batch_entries = 1024;
    let big = usize::try_from(cfg.max_batch_bytes).unwrap();
    let overhead = usize::try_from(ENTRY_OVERHEAD).unwrap();
    let mut node = Node::new(cfg, Restored::default(), 1).unwrap();
    tick_until_candidate(&mut node);
    finish(&mut node);
    node.step(msg(2, 1, granted())).unwrap();
    finish(&mut node);
    node.step(msg(2, 1, accepted(1, 1))).unwrap();
    node.propose(vec![0; big - overhead]).unwrap();
    node.propose(vec![10]).unwrap();
    let batch = sent(&mut node)
        .into_iter()
        .find(|m| m.to == NodeId(2))
        .unwrap();
    let Body::AppendEntries { entries, .. } = batch.body else {
        panic!()
    };
    assert_eq!(entries.len(), 1);
    assert_eq!(peer(&node, 2).pending, Some((LogIndex(2), Round(1))));
}

#[test]
fn a_peer_that_needs_a_snapshot_hears_only_the_next_heartbeat() {
    let restored = Restored {
        term: Term(1),
        snapshot: SnapshotMeta {
            index: LogIndex(10),
            term: Term(1),
        },
        entries: vec![],
        ..Restored::default()
    };
    let mut node = node(3, restored);
    tick_until_candidate(&mut node);
    finish(&mut node);
    // The restored term is 1, so the election is term 2; the answers must name it.
    node.step(msg(2, 2, granted())).unwrap();
    finish(&mut node);

    // Set peer 2 next to 5 (at or below snapshot index 10).
    node.step(msg(2, 2, rejected(0, 5, 1))).unwrap();
    assert!(peer(&node, 2).next <= LogIndex(10));

    // Nothing leaves before the next heartbeat (Raft 9.1). An answer to each rejection would
    // go back and forth without a pause until the snapshot is there.
    assert_eq!(node.ready().unwrap(), None);

    let round = node.status().round;
    node.tick().unwrap();
    let messages = node.ready().unwrap().unwrap().messages;
    node.advance().unwrap();
    assert_eq!(node.status().round, Round(round.0 + 1));
    let to_2: Vec<_> = messages.iter().filter(|m| m.to == NodeId(2)).collect();
    assert_eq!(to_2.len(), 1);
    assert!(matches!(
        &to_2[0].body,
        Body::AppendEntries { prev_index: LogIndex(10), prev_term: Term(1), entries, .. }
            if entries.is_empty()
    ));
    assert_eq!(node.ready().unwrap(), None);
}

#[test]
fn one_node_alone_still_raises_its_round() {
    let mut node = node(1, Restored::default());
    tick_until_candidate(&mut node);
    finish(&mut node);
    let r1 = node.status().round;
    node.tick().unwrap();
    let ready = node.ready().unwrap();
    // One node alone has no messages but ready could be None or Some depending on work.
    if ready.is_some() {
        node.advance().unwrap();
    }
    assert_eq!(node.status().round, Round(r1.0 + 1));
}

#[test]
fn a_pre_vote_resets_the_timer() {
    let mut node = switched(3, &[]);
    tick_until(&mut node, Role::PreCandidate);
    assert_eq!(node.status().elapsed, 0);
}

#[test]
fn a_check_quorum_check_resets_the_timer() {
    let mut node = switched_leader();
    sent(&mut node);
    node.step(msg(2, 1, accepted(1, 1))).unwrap();
    for elapsed in 1..10 {
        node.tick().unwrap();
        assert_eq!(node.status().elapsed, elapsed);
        sent(&mut node);
    }
    node.tick().unwrap();
    assert_eq!(node.status().elapsed, 0);
}

//! The record and the checks on views written by hand, also on situations that the real code
//! never reaches.

use crabraft_core::{
    AppendOutcome, Body, Entry, LogIndex, Message, NodeId, Payload, Role, Round, Term,
};
use crabraft_sim::checks::{Checked, Checker, Property};
use crabraft_sim::view::View;

use Property::{
    C1, C4, ElectedByAMajority, ElectionSafety, LogMatching, OneVotePerTerm, StoredState,
};

/// A follower whose term and vote are synced.
fn follower(id: u64, term: u64, vote: Option<u64>) -> View {
    let mut view = View::new(NodeId(id));
    view.status.term = Term(term);
    view.status.vote = vote.map(NodeId);
    view.durable.term = view.status.term;
    view.durable.vote = view.status.vote;
    view
}

fn candidate(id: u64, term: u64) -> View {
    let mut view = follower(id, term, Some(id));
    view.status.role = Role::Candidate;
    view
}

fn leader(id: u64, term: u64) -> View {
    let mut view = follower(id, term, Some(id));
    view.status.role = Role::Leader;
    view
}

fn entry(index: u64, term: u64) -> Entry {
    Entry {
        index: LogIndex(index),
        term: Term(term),
        payload: Payload::Noop,
    }
}

/// The same log in memory and on disk. `list` has index and term.
fn with_log(mut view: View, list: &[(u64, u64)]) -> View {
    view.entries = list.iter().map(|&(i, t)| entry(i, t)).collect();
    view.durable.entries.clone_from(&view.entries);
    view.status.persisted = view.entries.last().map_or(LogIndex(0), |e| e.index);
    view
}

fn message(from: u64, to: u64, term: u64, body: Body) -> Message {
    Message {
        from: NodeId(from),
        to: NodeId(to),
        term: Term(term),
        body,
    }
}

fn granted(from: u64, to: u64, term: u64) -> Message {
    message(from, to, term, Body::VoteReply { granted: true })
}

fn three() -> Checker {
    Checker::new(vec![NodeId(1), NodeId(2), NodeId(3)])
}

/// `id` asks, stores its own vote, gets the votes of the two others and leads.
fn elect(checker: &mut Checker, id: u64, term: u64) {
    checker.stored(candidate(id, term), 1).unwrap();
    for voter in (1..=3).filter(|&voter| voter != id) {
        checker.stored(follower(voter, term, Some(id)), 2).unwrap();
        checker.before_send(&granted(voter, id, term), 3).unwrap();
    }
    checker.advanced(leader(id, term), 4).unwrap();
}

fn broken(checked: Checked) -> Property {
    checked.expect_err("a property is broken").property
}

#[test]
fn a_second_leader_of_a_term_breaks_election_safety() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    let found = checker.fed(leader(2, 3), 9).unwrap_err();
    assert_eq!(found.property, ElectionSafety);
    assert_eq!((found.node, found.event), (NodeId(2), 9));
    let recorded = found.recorded.unwrap();
    assert_eq!((recorded.node, recorded.event), (NodeId(1), 4));
}

#[test]
fn the_row_feed_runs_its_checks_in_order() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    assert_eq!(checker.fed(leader(1, 3), 9), Ok(vec![ElectionSafety, C4]));
    // A node that becomes leader in this step.
    elect(&mut checker, 2, 4);
    checker.fed(follower(2, 4, Some(2)), 10).unwrap();
    let ran = checker.fed(leader(2, 4), 11);
    assert_eq!(ran, Ok(vec![ElectionSafety, ElectedByAMajority, C4]));
}

#[test]
fn the_row_store_runs_its_checks_in_order() {
    let ran = three().stored(follower(1, 3, Some(2)), 1);
    assert_eq!(ran, Ok(vec![OneVotePerTerm, C4]));
}

#[test]
fn the_row_send_runs_its_checks_in_order() {
    let mut checker = three();
    checker.stored(follower(1, 3, Some(2)), 1).unwrap();
    let ran = checker.before_send(&granted(1, 2, 3), 2);
    assert_eq!(ran, Ok(vec![C1, OneVotePerTerm]));
    let refused = message(1, 2, 3, Body::VoteReply { granted: false });
    assert_eq!(checker.before_send(&refused, 3), Ok(vec![C1]));
}

#[test]
fn the_row_advance_runs_its_checks_in_order() {
    let mut checker = three();
    checker.stored(candidate(1, 3), 1).unwrap();
    checker.stored(follower(2, 3, Some(1)), 2).unwrap();
    checker.before_send(&granted(2, 1, 3), 3).unwrap();
    let ran = checker.advanced(leader(1, 3), 4);
    assert_eq!(
        ran,
        Ok(vec![StoredState, ElectionSafety, ElectedByAMajority, C4])
    );
}

#[test]
fn the_row_start_runs_its_checks_in_order() {
    let ran = three().started(follower(1, 3, None), 1);
    assert_eq!(ran, Ok(vec![ElectionSafety, C4, StoredState]));
}

#[test]
fn two_broken_properties_report_the_first() {
    // C1 and a second vote: C1 comes first.
    let mut checker = three();
    checker.stored(follower(1, 3, Some(2)), 1).unwrap();
    checker.before_send(&granted(1, 2, 3), 2).unwrap();
    checker.observed(follower(1, 3, None));
    assert_eq!(broken(checker.before_send(&granted(1, 3, 3), 2)), C1);
    // Stored state before the advance, and a second leader after it.
    let mut checker = three();
    elect(&mut checker, 1, 3);
    let mut unsynced = follower(2, 3, None);
    unsynced.durable.term = Term(2);
    checker.observed(unsynced);
    assert_eq!(broken(checker.advanced(leader(2, 3), 9)), StoredState);
}

#[test]
fn a_second_stored_vote_of_a_term_breaks_one_vote_per_term() {
    let mut checker = three();
    checker.stored(follower(1, 3, Some(2)), 1).unwrap();
    checker.before_send(&granted(1, 2, 3), 2).unwrap();
    let found = checker.stored(follower(1, 3, Some(3)), 3);
    assert_eq!(broken(found), OneVotePerTerm);
}

#[test]
fn a_leader_without_votes_breaks_elected_by_a_majority() {
    let mut checker = three();
    checker.stored(candidate(1, 3), 1).unwrap();
    assert_eq!(broken(checker.fed(leader(1, 3), 2)), ElectedByAMajority);
}

#[test]
fn one_node_is_elected_by_a_majority() {
    let mut checker = Checker::new(vec![NodeId(1)]);
    checker.stored(candidate(1, 1), 1).unwrap();
    let ran = checker.advanced(leader(1, 1), 2);
    assert!(ran.unwrap().contains(&ElectedByAMajority));
}

#[test]
fn a_change_that_is_not_synced_breaks_stored_state_before_the_advance() {
    let mut checker = three();
    checker.stored(follower(1, 3, None), 1).unwrap();
    let mut view = follower(1, 3, None);
    view.status.term = Term(4);
    checker.observed(view);
    assert_eq!(
        broken(checker.advanced(follower(1, 4, None), 2)),
        StoredState
    );
}

/// What `view` may say in `body`.
fn sends(view: View, body: Body) -> Checked {
    let mut checker = three();
    let term = view.status.term.0;
    checker.observed(view);
    checker.before_send(&message(1, 2, term, body), 1)
}

fn append(prev: (u64, u64), entries: &[(u64, u64)]) -> Body {
    Body::AppendEntries {
        prev_index: LogIndex(prev.0),
        prev_term: Term(prev.1),
        entries: entries.iter().map(|&(i, t)| entry(i, t)).collect(),
        commit: LogIndex(0),
        round: Round(1),
    }
}

fn accepted(match_index: u64) -> Body {
    Body::AppendReply(AppendOutcome::Accepted {
        match_index: LogIndex(match_index),
        round: Round(1),
    })
}

#[test]
fn c1_compares_each_message_with_what_is_synced() {
    let log = || with_log(follower(1, 3, Some(1)), &[(1, 2), (2, 3)]);
    // Only the first entry is synced.
    let half = || {
        let mut view = log();
        view.durable.entries.truncate(1);
        view
    };
    let ask = || Body::RequestVote {
        last_index: LogIndex(2),
        last_term: Term(3),
    };
    let grant = || Body::VoteReply { granted: true };

    let good = [
        sends(log(), ask()),
        sends(follower(1, 3, Some(2)), grant()),
        sends(log(), append((1, 2), &[(2, 3)])),
        sends(half(), append((1, 2), &[])),
        sends(log(), accepted(2)),
        sends(half(), accepted(1)),
    ];
    for checked in good {
        assert!(checked.is_ok(), "{checked:?}");
    }
    let mut term_behind = follower(1, 3, Some(1));
    term_behind.durable.term = Term(2);
    let bad = [
        sends(term_behind, Body::VoteReply { granted: false }),
        sends(follower(1, 3, None), ask()),
        sends(follower(1, 3, Some(3)), grant()),
        sends(half(), append((2, 3), &[])),
        sends(half(), append((1, 2), &[(2, 3)])),
        sends(log(), append((1, 1), &[])),
        sends(half(), accepted(2)),
    ];
    for checked in bad {
        assert_eq!(broken(checked), C1);
    }
}

#[test]
fn a_candidate_that_counts_an_unsynced_vote_breaks_c4() {
    let mut view = candidate(1, 3);
    view.durable.vote = None;
    // Not counted yet: fine.
    assert!(three().fed(view.clone(), 1).is_ok());
    view.status.votes = vec![NodeId(1)];
    assert_eq!(broken(three().fed(view, 2)), C4);
}

#[test]
fn a_leader_that_counts_unsynced_entries_breaks_c4() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    let mut view = with_log(leader(1, 3), &[(1, 3), (2, 3)]);
    view.durable.entries.truncate(1);
    view.status.persisted = LogIndex(1);
    assert!(checker.fed(view.clone(), 9).is_ok());
    view.status.persisted = LogIndex(2);
    assert_eq!(broken(checker.fed(view, 10)), C4);
}

#[test]
fn the_record_derives_entries_and_votes() {
    let mut checker = three();
    let first = || with_log(candidate(1, 3), &[(1, 1), (2, 2)]);
    checker.fed(first(), 1).unwrap();
    checker.stored(first(), 1).unwrap();
    checker
        .fed(with_log(follower(1, 3, Some(1)), &[(1, 1), (2, 3)]), 2)
        .unwrap();
    let record = checker.record();
    assert_eq!(record.vote(NodeId(1), Term(3)), Some(NodeId(1)));
    for (index, term, previous, event) in [(1, 1, 0, 1), (2, 2, 1, 1), (2, 3, 1, 2)] {
        let stored = record.entry(LogIndex(index), Term(term)).unwrap();
        assert_eq!(
            (stored.previous_term, stored.origin.event),
            (Term(previous), event)
        );
    }
    assert!(record.entry(LogIndex(3), Term(3)).is_none());
}

#[test]
fn a_second_vote_after_a_restart_is_found() {
    let mut checker = three();
    checker.stored(follower(1, 3, Some(2)), 1).unwrap();
    checker.before_send(&granted(1, 2, 3), 2).unwrap();
    // The restarted node has lost its vote and gives it again.
    checker.started(follower(1, 3, None), 3).unwrap();
    let found = checker.stored(follower(1, 3, Some(3)), 4);
    assert_eq!(broken(found), OneVotePerTerm);
}

/// H15: node 1 leads term 3 and restarts, then node 2 leads term 3.
#[test]
fn a_second_leader_after_a_restart_is_found() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    checker.started(follower(1, 3, Some(1)), 9).unwrap();
    assert_eq!(broken(checker.fed(leader(2, 3), 10)), ElectionSafety);
}

/// H17: the second leader steps down before the end of the run.
#[test]
fn a_leader_that_steps_down_before_the_end_is_found() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    let while_it_leads = checker.fed(leader(2, 3), 9);
    let after = checker.fed(follower(2, 3, Some(2)), 10);
    let at_end = checker.at_end(11);
    assert_eq!(
        broken(while_it_leads),
        ElectionSafety,
        "{after:?} {at_end:?}"
    );
}

#[test]
fn the_end_check_finds_what_no_step_showed() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    checker
        .fed(with_log(follower(2, 3, Some(1)), &[(1, 3)]), 9)
        .unwrap();
    assert_eq!(
        checker.at_end(10),
        Ok(vec![ElectionSafety, OneVotePerTerm, LogMatching])
    );
    let mut other = with_log(follower(3, 3, Some(1)), &[(1, 3)]);
    other.entries[0].payload = Payload::Command(vec![1]);
    // No step compares logs yet.
    checker.fed(other, 11).unwrap();
    assert_eq!(broken(checker.at_end(12)), LogMatching);
}

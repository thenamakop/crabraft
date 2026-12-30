//! The record and the checks on views written by hand, also on situations that the real code
//! never reaches.

use crabraft_core::{
    AppendOutcome, Body, Entry, HardState, LogIndex, Message, NodeId, Payload, Progress, Restored,
    Role, Round, SnapshotMeta, Term,
};
use crabraft_sim::Sim;
use crabraft_sim::checks::{Checked, Checker, Property, Row, Violation};
use crabraft_sim::record::Origin;
use crabraft_sim::report;
use crabraft_sim::schedule::{self, Fault, Target};
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::Event;
use crabraft_sim::view::View;
use crabraft_storage::disk::{Disk, Rules};
use crabraft_storage::{Body as Written, Identity, Record, recover};

use Property::{
    ApplyOrder, C1, C2, C4, CommitOrder, ElectedByAMajority, ElectionSafety, LeaderAppendOnly,
    LeaderCompleteness, LogMatching, OneVotePerTerm, OrderOfIndexes, Recoverable, Restart,
    StateMachineSafety, StoredState,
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
    let entries: Vec<Entry> = list.iter().map(|&(i, t)| entry(i, t)).collect();
    view.entries = entries.into();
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

/// Replaced entries, those of them that were synced, and old entries on a majority.
fn raft_counts(checker: &Checker) -> [u64; 3] {
    let counts = checker.counts();
    [
        "replaced entries",
        "replaced entries that were synced",
        "entries of an older term on a majority",
    ]
    .map(|name| counts[name])
}

/// The view of a leader that knows these indexes to be stored on nodes 2 and 3, or on 1
/// and 3.
fn knows(mut view: View, matched: [(u64, u64); 2]) -> View {
    view.status.peers = matched
        .map(|(peer, matched)| {
            let progress = Progress {
                next: LogIndex(matched + 1),
                matched: LogIndex(matched),
                confirmed: Round(0),
                active: true,
                pending: None,
            };
            (NodeId(peer), progress)
        })
        .to_vec();
    view
}

#[test]
fn replaced_entries_are_counted_and_those_that_were_synced() {
    let mut checker = three();
    let mut before = with_log(follower(2, 3, None), &[(1, 1), (2, 1), (3, 1)]);
    // Entry 3 is only in memory.
    before.durable.entries = vec![entry(1, 1), entry(2, 1)];
    checker.fed(before, 1).unwrap();
    // Another entry at index 2, and none at index 3.
    let after = with_log(follower(2, 4, None), &[(1, 1), (2, 2)]);
    checker.fed(after, 2).unwrap();
    assert_eq!(raft_counts(&checker), [2, 1, 0]);
}

#[test]
fn an_entry_lost_in_a_crash_isnt_replaced() {
    let mut checker = three();
    let mut before = with_log(follower(2, 3, None), &[(1, 1), (2, 1)]);
    before.durable.entries = vec![entry(1, 1)];
    checker.fed(before, 1).unwrap();
    checker
        .started(with_log(follower(2, 3, None), &[(1, 1)]), 2)
        .unwrap();
    assert_eq!(raft_counts(&checker), [0, 0, 0]);
}

#[test]
fn an_entry_behind_a_snapshot_isnt_replaced() {
    let mut checker = three();
    checker
        .fed(with_log(follower(2, 3, None), &[(1, 1), (2, 1)]), 1)
        .unwrap();
    let mut after = follower(2, 3, None);
    after.snapshot = SnapshotMeta {
        index: LogIndex(1),
        term: Term(1),
    };
    after.entries = vec![entry(2, 1)].into();
    checker.fed(after, 2).unwrap();
    assert_eq!(raft_counts(&checker), [0, 0, 0]);
}

#[test]
fn an_old_entry_on_a_majority_is_counted_once() {
    let mut checker = three();
    elect(&mut checker, 1, 2);
    let view = knows(with_log(leader(1, 2), &[(1, 1)]), [(2, 1), (3, 0)]);
    checker.fed(view.clone(), 5).unwrap();
    checker.fed(view, 6).unwrap();
    assert_eq!(raft_counts(&checker), [0, 0, 1]);
}

#[test]
fn an_old_entry_that_is_already_committed_isnt_counted() {
    let mut checker = three();
    elect(&mut checker, 1, 1);
    let mut first = knows(with_log(leader(1, 1), &[(1, 1)]), [(2, 1), (3, 0)]);
    first.status.commit = LogIndex(1);
    checker.fed(first, 5).unwrap();
    // Node 2 leads term 2 and doesn't know yet that entry 1 is committed.
    checker.stored(candidate(2, 2), 6).unwrap();
    checker.stored(follower(1, 2, Some(2)), 7).unwrap();
    checker.before_send(&granted(1, 2, 2), 8).unwrap();
    let second = knows(with_log(leader(2, 2), &[(1, 1)]), [(1, 1), (3, 0)]);
    checker.fed(second, 9).unwrap();
    assert_eq!(raft_counts(&checker), [0, 0, 0]);
}

/// The count comes after the commits of the step: an entry that is committed in the step in
/// which it reaches the majority was never waiting.
#[test]
fn an_old_entry_committed_in_the_same_step_isnt_counted() {
    let mut checker = three();
    elect(&mut checker, 1, 2);
    let log = [(1, 1), (2, 2)];
    let before = knows(with_log(leader(1, 2), &log), [(2, 0), (3, 0)]);
    checker.fed(before, 5).unwrap();
    let mut after = knows(with_log(leader(1, 2), &log), [(2, 2), (3, 0)]);
    after.status.commit = LogIndex(2);
    checker.fed(after, 6).unwrap();
    assert_eq!(raft_counts(&checker), [0, 0, 0]);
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
    assert_eq!(
        checker.fed(leader(1, 3), 9),
        Ok(vec![
            ElectionSafety,
            LeaderAppendOnly,
            LogMatching,
            LeaderCompleteness,
            CommitOrder,
            C4
        ])
    );
    // A node that becomes leader in this step.
    elect(&mut checker, 2, 4);
    checker.fed(follower(2, 4, Some(2)), 10).unwrap();
    let ran = checker.fed(leader(2, 4), 11);
    assert_eq!(
        ran,
        Ok(vec![
            ElectionSafety,
            ElectedByAMajority,
            LeaderAppendOnly,
            LogMatching,
            LeaderCompleteness,
            CommitOrder,
            C4
        ])
    );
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
        Ok(vec![
            StoredState,
            ElectionSafety,
            ElectedByAMajority,
            LeaderAppendOnly,
            LogMatching,
            LeaderCompleteness,
            CommitOrder,
            C4,
            OrderOfIndexes,
        ])
    );
}

#[test]
fn the_row_start_runs_its_checks_in_order() {
    let mut checker = three();
    checker.stored(follower(1, 3, None), 1).unwrap();
    checker.ended(NodeId(1), None);
    let ran = checker.started(follower(1, 3, None), 2);
    assert_eq!(
        ran,
        Ok(vec![
            OneVotePerTerm,
            Restart,
            ElectionSafety,
            LeaderAppendOnly,
            LogMatching,
            LeaderCompleteness,
            CommitOrder,
            C4,
            OrderOfIndexes,
            StoredState,
        ])
    );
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

/// Raft design 15.3: only an index inside the snapshot that is on disk counts as stored.
#[test]
fn a_snapshot_that_is_only_in_memory_is_not_stored() {
    let snapshot = SnapshotMeta {
        index: LogIndex(10),
        term: Term(1),
    };
    let mut view = follower(1, 3, Some(2));
    view.snapshot = snapshot;
    assert_eq!(broken(sends(view.clone(), accepted(10))), C1);
    view.durable.snapshot = snapshot;
    let checked = sends(view, accepted(10));
    assert!(checked.is_ok(), "{checked:?}");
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

/// The start has synced the log, so the vote that recovery found is a stored one.
#[test]
fn a_second_vote_found_at_a_start_breaks_one_vote_per_term() {
    let mut checker = three();
    checker.stored(follower(1, 3, Some(2)), 1).unwrap();
    checker.before_send(&granted(1, 2, 3), 2).unwrap();
    let found = checker.started(follower(1, 3, Some(3)), 3);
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
fn the_end_check_still_catches_what_no_step_showed() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    assert_eq!(
        checker.at_end(10),
        Ok(vec![
            ElectionSafety,
            OneVotePerTerm,
            LogMatching,
            LeaderAppendOnly,
            LeaderCompleteness,
            OrderOfIndexes,
            CommitOrder,
            StateMachineSafety,
        ])
    );
    // Node 2 stores a vote for itself in term 4, then feeds a view where it voted for node 1.
    // Feed does not check OneVotePerTerm, so no step sees it. The end check does.
    checker.stored(follower(2, 4, Some(2)), 11).unwrap();
    checker.fed(follower(2, 4, Some(1)), 12).unwrap();
    assert_eq!(broken(checker.at_end(13)), OneVotePerTerm);
}

/// The end check sees the state of every node: a checksum that drifted on a node no step
/// compared catches here (Raft 15.2).
#[test]
fn the_end_check_catches_a_checksum_no_step_saw() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    let mut leads = with_log(leader(1, 3), &[(1, 3)]);
    leads.status.commit = LogIndex(1);
    checker.fed(leads, 4).unwrap();
    checker.observed(follower(1, 3, Some(1)));
    let mut view1 = follower(1, 3, None);
    view1.entries = vec![entry(1, 3)].into();
    view1.durable.entries = vec![entry(1, 3)];
    view1.checksum = 100;
    view1.sm_applied = LogIndex(1);
    view1.status.commit = LogIndex(1);
    view1.status.persisted = LogIndex(1);
    checker.apply(view1, 5).unwrap();
    let mut view2 = follower(2, 3, None);
    view2.entries = vec![entry(1, 3)].into();
    view2.durable.entries = vec![entry(1, 3)];
    view2.checksum = 200;
    view2.sm_applied = LogIndex(1);
    view2.status.commit = LogIndex(1);
    view2.status.persisted = LogIndex(1);
    checker.fed(view2, 6).unwrap();
    let violation = checker.at_end(7).expect_err("the end check sees the drift");
    assert_eq!(violation.property, Property::StateMachineSafety);
    assert_eq!(violation.recorded.unwrap().node, NodeId(1));
}

const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];

/// Three calm nodes with a leader.
fn elected(seed: u64) -> (Sim, NodeId, Term) {
    let mut sim = Sim::new(seed, Settings::script(3)).unwrap();
    let done = sim.run_until(100 * TICK, |sim| sim.leader().is_some());
    assert_eq!(done, Ok(true));
    let leader = sim.leader().unwrap();
    let term = sim.status(leader).unwrap().term;
    (sim, leader, term)
}

#[test]
fn the_record_sees_the_election_of_a_run() {
    let (sim, leader, term) = elected(0);
    assert_eq!(sim.record().leader(term), Some(leader));
    let votes = NODES
        .iter()
        .filter(|&&voter| sim.record().vote(voter, term) == Some(leader))
        .count();
    assert!(votes >= 2, "{votes}");
    assert_eq!(sim.view(leader).unwrap().status.role, Role::Leader);
}

#[test]
fn durable_is_what_a_power_failure_leaves() {
    let mut sim = Sim::new(3, Settings::script(3)).unwrap();
    for quarter in 1..=160 {
        sim.run_until(quarter * TICK / 4, |_| false).unwrap();
        for node in NODES {
            let identity = Identity {
                cluster: 1,
                node,
                members: NODES.to_vec(),
            };
            let mut disk = sim.disk(node).unwrap().clone();
            disk.power_failure(&mut |_| 0);
            let found = recover(&disk, &identity).unwrap().restored;
            assert_eq!(found, *sim.view(node).unwrap().durable);
        }
    }
    let leader = sim.leader().unwrap();
    assert_ne!(sim.view(leader).unwrap().durable.entries.len(), 0);
}

#[test]
fn a_restarted_voter_is_checked_and_passes() {
    let (mut sim, leader, term) = elected(0);
    let voter = NODES
        .into_iter()
        .find(|&node| node != leader && sim.record().vote(node, term) == Some(leader))
        .unwrap();
    sim.crash(voter, false, 0);
    sim.run_until(sim.now() + 2 * TICK, |_| false).unwrap();
    let ran = sim.start_again(voter);
    let start_row = [
        Property::OneVotePerTerm,
        Property::Restart,
        Property::ElectionSafety,
        Property::LeaderAppendOnly,
        Property::LogMatching,
        Property::LeaderCompleteness,
        Property::CommitOrder,
        Property::C4,
        Property::OrderOfIndexes,
        Property::StoredState,
    ];
    assert_eq!(ran, Ok(start_row.to_vec()));
    assert_eq!(sim.record().vote(voter, term), Some(leader));
    assert_eq!(sim.view(voter).unwrap().status.vote, Some(leader));
    sim.run_until(sim.now() + 20 * TICK, |_| false).unwrap();
}

#[test]
fn after_a_restart_the_first_tick_comes_one_period_later() {
    let node = NodeId(1);
    let mut sim = Sim::new(0, Settings::script(1)).unwrap();
    sim.run_until(20 * TICK + 10, |_| false).unwrap();
    sim.crash(node, false, 0);
    sim.run_until(sim.now() + 5 * TICK + 10, |_| false).unwrap();
    let (restart, before) = (sim.now(), sim.trace().events().len());
    sim.start_again(node).unwrap();
    sim.run_until(restart + 3 * TICK, |_| false).unwrap();
    let tick = sim.trace().events()[before..]
        .iter()
        .find(|traced| matches!(traced.event, Event::Feed { input: None, .. }));
    assert_eq!(tick.unwrap().time, restart + TICK);
}

#[test]
fn a_node_that_is_up_cannot_be_started_again() {
    let (mut sim, leader, _) = elected(0);
    assert!(sim.start_again(leader).is_err());
    assert!(sim.status(leader).is_some());
}

#[test]
fn the_report_has_its_seven_parts_in_order() {
    let (sim, ..) = elected(2);
    let violation = Violation {
        property: Property::ElectionSafety,
        row: Row::Feed,
        node: NodeId(2),
        event: 7,
        expected: "node 1 as the leader of term 3".to_owned(),
        found: "node 2 leads term 3".to_owned(),
        recorded: Some(Origin {
            node: NodeId(1),
            event: 4,
        }),
    };
    let text = report::lines(&violation, 5000, 2, &sim).join("\n");
    let parts = [
        "Election Safety is broken",
        "CRAB_SEED=2 cargo nextest run",
        "$env:CRAB_SEED=2; cargo",
        "event 7, time 5000, node 2, start 2, step Feed",
        "expected: node 1 as the leader of term 3",
        "found: node 2 leads term 3",
        "settings: Settings {",
        "schedule: no entries",
        "last events of node 2:",
        "last events of node 1:",
        "full trace: ",
    ];
    let mut from = 0;
    for part in parts {
        let at = text[from..].find(part);
        from += at.unwrap_or_else(|| panic!("`{part}` is missing or too early in:\n{text}"));
    }
    let after = |title: &str| text.split(title).nth(1).unwrap().lines().skip(1);
    let events: Vec<&str> = after("last events of node 2:")
        .take_while(|line| line.starts_with("  "))
        .collect();
    assert!((1..=30).contains(&events.len()), "{events:?}");
    let other = ["Start { node: NodeId(1)", "node: NodeId(3)"];
    assert!(
        events
            .iter()
            .all(|line| other.iter().all(|o| !line.contains(o)))
    );
}

#[test]
fn a_run_ends_with_the_full_check() {
    let mut sim = Sim::new(0, Settings::script(3)).unwrap();
    assert_eq!(sim.checked_at_end(), []);
    sim.play().unwrap();
    let all = [
        Property::ElectionSafety,
        Property::OneVotePerTerm,
        Property::LogMatching,
        Property::LeaderAppendOnly,
        Property::LeaderCompleteness,
        Property::OrderOfIndexes,
        Property::CommitOrder,
        Property::StateMachineSafety,
    ];
    assert_eq!(sim.checked_at_end(), all);
}

// One view per check call, so that no call can go unnoticed (Sim 9.2).

#[test]
fn the_row_store_checks_c4() {
    let mut view = candidate(1, 3);
    view.durable.vote = None;
    view.status.votes = vec![NodeId(1)];
    assert_eq!(broken(three().stored(view, 1)), C4);
}

#[test]
fn the_row_send_checks_one_vote_per_term() {
    let mut checker = three();
    checker.stored(follower(1, 3, Some(2)), 1).unwrap();
    checker.before_send(&granted(1, 2, 3), 2).unwrap();
    // A second vote on disk that no step with that check has shown.
    checker.fed(follower(1, 3, Some(3)), 3).unwrap();
    let second = checker.before_send(&granted(1, 3, 3), 4);
    assert_eq!(broken(second), OneVotePerTerm);
}

/// A node that voted in term 3, has ended, and may come up with that or with the record
/// that was being written: term 4 and one entry.
fn ended_while_writing() -> Checker {
    let mut checker = three();
    let before = with_log(follower(1, 3, Some(2)), &[(1, 1), (2, 3)]);
    checker.stored(before, 1).unwrap();
    let hard_state = HardState {
        term: Term(4),
        vote: None,
    };
    let body = Written::Entries(vec![entry(2, 4)]);
    checker.ended(NodeId(1), Some(&Record { hard_state, body }));
    checker
}

#[test]
fn an_older_state_after_a_restart_is_reported() {
    // The vote is lost, and then one entry.
    for after in [
        with_log(follower(1, 3, None), &[(1, 1), (2, 3)]),
        with_log(follower(1, 3, Some(2)), &[(1, 1)]),
    ] {
        assert_eq!(broken(ended_while_writing().started(after, 2)), Restart);
    }
}

#[test]
fn a_state_that_never_existed_is_reported() {
    let before = with_log(follower(1, 3, Some(2)), &[(1, 1), (2, 3)]);
    let written = with_log(follower(1, 4, None), &[(1, 1), (2, 4)]);
    for allowed in [before, written] {
        assert!(ended_while_writing().started(allowed, 2).is_ok());
    }
    // A part of the record, and a part of what was there.
    for mixed in [
        with_log(follower(1, 4, None), &[(1, 1), (2, 3)]),
        with_log(follower(1, 4, None), &[(1, 1), (2, 4), (3, 4)]),
        with_log(follower(1, 3, Some(2)), &[(1, 1), (2, 4)]),
    ] {
        assert_eq!(broken(ended_while_writing().started(mixed, 2)), Restart);
    }
}

#[test]
fn the_two_states_stay_while_the_node_stays_down() {
    let mut checker = ended_while_writing();
    checker.ended(NodeId(1), None);
    let written = with_log(follower(1, 4, None), &[(1, 1), (2, 4)]);
    assert!(checker.started(written, 2).is_ok());
}

#[test]
fn a_vote_of_an_earlier_sync_of_a_step_is_checked() {
    let mut checker = three();
    checker.stored(follower(1, 3, Some(2)), 1).unwrap();
    checker.before_send(&granted(1, 2, 3), 1).unwrap();
    let durable = |vote: u64| Restored {
        term: Term(3),
        vote: Some(NodeId(vote)),
        ..Restored::default()
    };
    let synced = [Ok(durable(3)), Ok(durable(2))];
    let found = checker.synced(NodeId(1), &synced, Row::Store, 2);
    assert_eq!(broken(found), OneVotePerTerm);
    let identity = Identity {
        cluster: 1,
        node: NodeId(1),
        members: NODES.to_vec(),
    };
    // A folder with nothing in it.
    let refused = recover(&Disk::new(Rules::Posix), &identity).map(|found| found.restored);
    let found = checker.synced(NodeId(1), &[refused], Row::Store, 3);
    assert_eq!(broken(found), Recoverable);
}

#[test]
fn the_row_start_checks_stored_state() {
    // The core came up with a later term than its disk has.
    let mut view = follower(1, 3, None);
    view.status.term = Term(4);
    assert_eq!(broken(three().started(view, 1)), StoredState);
}

/// Sim 9.3, point 5.
#[test]
fn a_report_lists_the_entries_that_had_begun() {
    let pause = |number, ticks| schedule::Entry {
        number,
        at: ticks * TICK,
        fault: Fault::Pause {
            target: Target::Node(NodeId(1)),
            duration: TICK,
        },
    };
    let entries = vec![pause(0, 5), pause(1, 90)];
    let mut sim = Sim::with_schedule(1007, Settings::script(3), entries).unwrap();
    sim.run_until(10 * TICK, |_| false).unwrap();
    let violation = Violation {
        property: C1,
        row: Row::Send,
        node: NodeId(1),
        event: 0,
        expected: String::new(),
        found: String::new(),
        recorded: None,
    };
    let lines = report::lines(&violation, sim.now(), 1, &sim);
    let listed: Vec<&String> = lines.iter().filter(|l| l.starts_with("  Entry")).collect();
    assert_eq!(listed.len(), 1, "{listed:?}");
}

/// The record keeps committed entries after a node that committed them
/// crashes and loses its log.
#[test]
fn committed_entry_survives_a_crash_and_log_loss() {
    let mut sim = Sim::new(0, Settings::script(3)).unwrap();
    sim.seed_commands();
    // Run until a leader is elected and commits at least one entry.
    sim.run_until(100 * TICK, |sim| {
        sim.leader()
            .and_then(|id| sim.status(id))
            .is_some_and(|status| status.commit > LogIndex(0))
    })
    .unwrap();
    let leader = sim.leader().unwrap();
    let term = sim.status(leader).unwrap().term;
    let commit = sim.status(leader).unwrap().commit;
    assert!(
        commit > LogIndex(0),
        "the leader should have committed something"
    );

    // The record knows which entries are committed.
    let record_before = sim.record();
    for idx in 1..=commit.0 {
        assert!(
            record_before.committed_entry(LogIndex(idx)).is_some(),
            "entry {idx} should be committed before the crash"
        );
    }

    // Crash the leader so it loses its log.
    sim.crash(leader, true, 0);
    // Restart it — recovery reads only what is synced on disk.
    let _ran = sim.start_again(leader).unwrap();

    // The record still knows the committed entries — they were never removed.
    let record_after = sim.record();
    for idx in 1..=commit.0 {
        assert!(
            record_after.committed_entry(LogIndex(idx)).is_some(),
            "entry {idx} should still be committed after the crash"
        );
    }
    assert_eq!(record_after.leader(term), Some(leader));
}

/// The record only grows: a later leader that shows the same index committed does not
/// overwrite the entry, the committing term and the origin of the first committer.
#[test]
fn the_record_keeps_the_first_committed_entry() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    let mut v1 = with_log(leader(1, 3), &[(1, 3)]);
    v1.status.commit = LogIndex(1);
    checker.fed(v1, 5).unwrap();

    // Node 2, which has entry 1, takes over in term 4 and shows index 1 committed.
    checker
        .stored(with_log(candidate(2, 4), &[(1, 3)]), 6)
        .unwrap();
    checker.stored(follower(1, 4, Some(2)), 7).unwrap();
    checker.before_send(&granted(1, 2, 4), 8).unwrap();
    checker.stored(follower(3, 4, Some(2)), 9).unwrap();
    checker.before_send(&granted(3, 2, 4), 10).unwrap();
    let mut adv = with_log(leader(2, 4), &[(1, 3)]);
    adv.status.commit = LogIndex(1);
    checker.advanced(adv, 11).unwrap();

    // The record still holds what node 1 committed at event 5.
    let committed = checker.record().committed_entry(LogIndex(1)).unwrap();
    assert_eq!(committed.entry, entry(1, 3));
    assert_eq!(committed.by_term, Term(3));
    assert_eq!(committed.origin.node, NodeId(1));
}

// The row *Apply*: C2 and Apply order before the step, State Machine Safety after it.
#[test]
fn the_row_apply_runs_its_checks_in_order() {
    // Correct neighbour: a first apply at index 1 runs all three checks and returns them in order.
    let mut checker = three();
    let snapshot = SnapshotMeta {
        index: LogIndex(0),
        term: Term(1),
    };
    let mut view = follower(1, 3, None);
    view.snapshot = snapshot;
    view.entries = vec![entry(1, 3)].into();
    view.durable.snapshot = snapshot;
    view.durable.entries = vec![entry(1, 3)];
    view.checksum = 7;
    view.sm_applied = LogIndex(1);
    // applied index is read from sm_applied. Apply at index 1 with sm_applied=1 →
    // C2 (synced, entry inside durable), ApplyOrder (1 == snapshot.index+1=1),
    // StateMachineSafety (no committed entry above snapshot index).
    let result = checker.apply(view.clone(), 1);
    assert_eq!(result, Ok(vec![C2, ApplyOrder, StateMachineSafety]));

    // Chaining: a second apply at index 2 follows the before view (sm_applied=1).
    // Apply order: 2 == 1+1. C2 and StateMachineSafety also pass.
    let mut view2 = follower(1, 3, None);
    view2.snapshot = snapshot;
    view2.entries = vec![entry(1, 3), entry(2, 3)].into();
    view2.durable.snapshot = snapshot;
    view2.durable.entries = vec![entry(1, 3), entry(2, 3)];
    view2.checksum = 11;
    view2.sm_applied = LogIndex(2);
    let result2 = checker.apply(view2.clone(), 2);
    assert!(
        result2.is_ok(),
        "chained apply at index 2 should pass: {:?}",
        result2.err()
    );
}

/// An entry that is applied without a sync breaks C2.
///
/// Breaking view: applied entry index exists in memory (view.entries) but NOT on disk
/// (not in durable snapshot or entries).
#[test]
fn an_entry_that_is_applied_without_a_sync_breaks_c2() {
    let mut checker = three();
    let snapshot = SnapshotMeta {
        index: LogIndex(0),
        term: Term(1),
    };
    let mut view = follower(1, 3, None);
    view.snapshot = snapshot;
    view.entries = vec![entry(1, 3)].into();
    view.durable.snapshot = snapshot;
    view.durable.entries = vec![]; // No entry on disk
    view.sm_applied = LogIndex(1);
    let result = checker.apply(view.clone(), 1);
    assert_eq!(result.unwrap_err().property, Property::C2);
}

/// An apply that skips an index breaks Apply order.
///
/// Breaking view: apply at index 3 when the previous view (observed) had `sm_applied` = 0,
/// so `expected` = 1, but `applied` = 3. C2 passes (all synced) but `ApplyOrder` fails.
#[test]
fn an_apply_that_skips_an_index_breaks_apply_order() {
    let mut checker = three();
    let snapshot = SnapshotMeta {
        index: LogIndex(0),
        term: Term(1),
    };
    // before view with sm_applied=0
    let mut before = follower(1, 3, None);
    before.snapshot = snapshot;
    before.entries = vec![entry(1, 3)].into();
    before.durable.snapshot = snapshot;
    before.durable.entries = vec![entry(1, 3)];
    checker.observed(before);
    // applying at index 3 with log synced up to 3
    let mut view = follower(1, 3, None);
    view.snapshot = snapshot;
    view.entries = vec![entry(1, 3), entry(2, 3), entry(3, 3)].into();
    view.durable.entries = vec![entry(1, 3), entry(2, 3), entry(3, 3)];
    view.durable.snapshot = snapshot;
    view.sm_applied = LogIndex(3);
    let result = checker.apply(view.clone(), 3);
    assert_eq!(result.unwrap_err().property, Property::ApplyOrder);
}

/// State Machine Safety entry check: a committed entry at the applied index must match
/// the view's entry.
#[test]
fn the_row_apply_checks_state_machine_safety_entry() {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    // The leader's commit moves to 1: the committed entry goes into the record.
    let snapshot = SnapshotMeta {
        index: LogIndex(0),
        term: Term(1),
    };
    let mut fed_view = leader(1, 3);
    fed_view.snapshot = snapshot;
    fed_view.entries = vec![entry(1, 3)].into();
    fed_view.durable.snapshot = snapshot;
    fed_view.durable.entries = vec![entry(1, 3)];
    fed_view.status.commit = LogIndex(1);
    fed_view.status.persisted = LogIndex(1);
    checker
        .fed(fed_view, 5)
        .expect("the leader's view of commit 1 passes");
    // Node 2 applies index 1 with entry(1,4), which differs from the committed entry(1,3).
    let mut apply_view = follower(2, 3, None);
    apply_view.snapshot = snapshot;
    apply_view.entries = vec![entry(1, 4)].into();
    apply_view.durable.snapshot = snapshot;
    apply_view.durable.entries = vec![entry(1, 4)];
    apply_view.sm_applied = LogIndex(1);
    let violation = checker
        .apply(apply_view.clone(), 1)
        .expect_err("entry mismatch");
    assert_eq!(violation.property, Property::StateMachineSafety);
    assert_eq!(violation.recorded.unwrap().node, NodeId(1));
    assert_eq!(violation.recorded.unwrap().event, 5);
}

/// State Machine Safety checksum check: state machine checksum at applied index must match.
#[test]
fn the_row_apply_checks_state_machine_safety_checksum() {
    let mut checker = three();
    let snapshot = SnapshotMeta {
        index: LogIndex(0),
        term: Term(1),
    };
    // First node applies index 1 with checksum 100 → records state[1] = (100, origin).
    let mut view1 = follower(1, 3, None);
    view1.snapshot = snapshot;
    view1.entries = vec![entry(1, 3)].into();
    view1.durable.snapshot = snapshot;
    view1.durable.entries = vec![entry(1, 3)];
    view1.checksum = 100;
    view1.sm_applied = LogIndex(1);
    let _ = checker.apply(view1.clone(), 1);
    // Second node applies the same index 1 with a different checksum 200 → breaks StateMachineSafety.
    let mut view2 = follower(2, 3, None);
    view2.snapshot = snapshot;
    view2.entries = vec![entry(1, 3)].into();
    view2.durable.entries = vec![entry(1, 3)];
    view2.durable.snapshot = snapshot;
    view2.checksum = 200;
    view2.sm_applied = LogIndex(1);
    let result = checker.apply(view2.clone(), 1);
    let violation = result.unwrap_err();
    assert_eq!(violation.property, Property::StateMachineSafety);
    assert_eq!(violation.recorded.unwrap().node, NodeId(1));
}

/// An index inside the snapshot on disk counts as stored: C2 passes via the applied <= snapshot.index branch.
#[test]
fn an_index_inside_the_snapshot_on_disk_counts_as_stored() {
    let mut checker = three();
    let snapshot = SnapshotMeta {
        index: LogIndex(5),
        term: Term(2),
    };
    let mut view = follower(1, 3, None);
    view.snapshot = snapshot;
    view.entries = vec![entry(3, 2)].into(); // index 3 ≤ snapshot.index 5
    view.durable.snapshot = snapshot;
    view.durable.entries = vec![]; // no entries on disk
    view.sm_applied = LogIndex(3);
    let mut before = follower(1, 3, None);
    before.snapshot = view.snapshot;
    before.durable.snapshot = view.durable.snapshot;
    before.sm_applied = LogIndex(2);
    checker.observed(before);
    let result = checker.apply(view.clone(), 3);
    assert!(
        result.is_ok(),
        "C2 should pass when applied index is inside the snapshot on disk"
    );
}

// The row *Start*: the points of *Feed* also for a recovered log.

/// After a snapshot position, the first entry is compared with the record using the
/// snapshot's term: one view that breaks `LogMatching`, and one that looks the same and
/// is correct.
#[test]
fn the_first_entry_after_a_snapshot_is_compared_with_its_term() {
    // Node 1 recovers a log whose first entry is at index 11; the record got it from the
    // same view, with the snapshot's term 2 as the previous term.
    let log = |snap_term: u64| {
        let mut view = follower(1, 3, None);
        let snapshot = SnapshotMeta {
            index: LogIndex(10),
            term: Term(snap_term),
        };
        view.snapshot = snapshot;
        view.durable.snapshot = snapshot;
        view.entries = vec![entry(11, 3)].into();
        view.durable.entries.clone_from(&view.entries);
        view.status.persisted = LogIndex(11);
        view.status.applied = LogIndex(10);
        view.status.commit = LogIndex(10);
        view
    };
    let mut checker = three();
    checker.fed(log(2), 1).unwrap();
    // The correct neighbour: the same view, started instead of fed.
    assert!(checker.started(log(2), 2).is_ok());
    // The breaking view: the recovery found a different snapshot term.
    let found = checker.started(log(1), 3);
    let err = found.unwrap_err();
    assert_eq!(err.property, LogMatching);
    assert_eq!(
        err.recorded.unwrap(),
        Origin {
            node: NodeId(1),
            event: 1,
        }
    );
}

/// Node 1 leads term 3 and commits five entries; node 2 recovers with a snapshot at the
/// same position and leads term 4. A correct neighbour is the start of that leader: the
/// committed indexes inside its snapshot count as present.
fn node_two_leads_term_four(checker: &mut Checker, snap: SnapshotMeta) {
    elect(checker, 1, 3);
    let mut fed_view = with_log(leader(1, 3), &[(1, 3), (2, 3), (3, 3), (4, 3), (5, 3)]);
    fed_view.status.commit = LogIndex(5);
    checker.fed(fed_view, 5).unwrap();

    let recovered = |view: View| {
        let mut view = view;
        view.snapshot = snap;
        view.durable.snapshot = snap;
        view.status.applied = LogIndex(5);
        view.status.commit = LogIndex(5);
        view
    };
    checker.stored(recovered(candidate(2, 4)), 6).unwrap();
    let first = recovered(follower(1, 4, Some(2)));
    checker.stored(first, 7).unwrap();
    checker.before_send(&granted(1, 2, 4), 8).unwrap();
    checker
        .stored(recovered(follower(3, 4, Some(2))), 9)
        .unwrap();
    checker.before_send(&granted(3, 2, 4), 10).unwrap();

    let mut adv = leader(2, 4);
    adv.snapshot = snap;
    adv.durable.snapshot = snap;
    adv.status.applied = LogIndex(5);
    adv.status.commit = LogIndex(5);
    // A correct neighbour: every committed index is inside the snapshot, so it counts.
    checker.advanced(adv, 11).unwrap();
}

/// An index inside a leader's snapshot counts as present: the start of the recovered
/// leader keeps `LeaderCompleteness` passing. One view where the snapshot goes one index
/// too far breaks it.
#[test]
fn committed_indexes_inside_the_snapshot_count_as_present() {
    let mut checker = three();
    let snap5 = SnapshotMeta {
        index: LogIndex(5),
        term: Term(3),
    };
    node_two_leads_term_four(&mut checker, snap5);
    let mut start5 = leader(2, 4);
    start5.snapshot = snap5;
    start5.durable.snapshot = snap5;
    start5.status.applied = LogIndex(5);
    start5.status.commit = LogIndex(5);
    assert!(checker.started(start5, 12).is_ok());

    // The breaking view: a snapshot one index too early leaves index 5 out.
    let snap4 = SnapshotMeta {
        index: LogIndex(4),
        term: Term(3),
    };
    let mut start4 = leader(2, 4);
    start4.snapshot = snap4;
    start4.durable.snapshot = snap4;
    start4.status.applied = LogIndex(4);
    start4.status.commit = LogIndex(4);
    let found = checker.started(start4, 13);
    let err = found.unwrap_err();
    assert_eq!(err.property, LeaderCompleteness);
    assert_eq!(
        err.recorded.unwrap(),
        Origin {
            node: NodeId(1),
            event: 5,
        }
    );
}

/// Node 1 leads term 3 with the log 1:1, 2:3 and has committed both.
fn two_committed() -> Checker {
    let mut checker = three();
    elect(&mut checker, 1, 3);
    let mut leads = with_log(leader(1, 3), &[(1, 1), (2, 3)]);
    leads.status.commit = LogIndex(2);
    checker.fed(leads, 5).unwrap();
    checker
}

/// Node 2 follows it and has applied both entries.
fn has_applied_two() -> View {
    let mut view = with_log(follower(2, 3, Some(1)), &[(1, 1), (2, 3)]);
    view.status.commit = LogIndex(2);
    view.status.applied = LogIndex(2);
    view
}

/// The broken property and what was expected instead.
fn expected(checked: Checked) -> (Property, String) {
    let violation = checked.unwrap_err();
    (violation.property, violation.expected)
}

#[test]
fn a_leader_that_loses_or_changes_an_entry_breaks_leader_append_only() {
    let mut checker = two_committed();
    let leads = |log: &[(u64, u64)]| {
        let mut view = with_log(leader(1, 3), log);
        view.status.commit = LogIndex(2);
        view
    };
    assert_eq!(broken(checker.fed(leads(&[(1, 1)]), 6)), LeaderAppendOnly);
    let mut changed = leads(&[(1, 1), (2, 3)]);
    changed.entries[1].payload = Payload::Command(vec![1]);
    changed.durable.entries.clone_from(&changed.entries);
    assert_eq!(broken(checker.fed(changed, 7)), LeaderAppendOnly);
    // It may append.
    checker.fed(leads(&[(1, 1), (2, 3), (3, 3)]), 8).unwrap();
    // A node that no longer leads may lose what wasn't committed.
    let mut follows = with_log(follower(1, 4, None), &[(1, 1), (2, 3)]);
    follows.status.commit = LogIndex(2);
    checker.fed(follows, 9).unwrap();
}

#[test]
fn a_number_that_goes_down_breaks_commit_order() {
    let snapshot = |index, term| SnapshotMeta {
        index: LogIndex(index),
        term: Term(term),
    };
    let mut compacted = has_applied_two();
    compacted.snapshot = snapshot(1, 1);
    compacted.entries.remove(0);

    let mut term = compacted.clone();
    term.status.term = Term(2);
    let mut position = compacted.clone();
    position.snapshot = snapshot(0, 0);
    position.entries = vec![entry(1, 1), entry(2, 3)].into();
    let mut applied = compacted.clone();
    applied.status.applied = LogIndex(1);
    let mut commit = compacted.clone();
    commit.status.commit = LogIndex(1);

    for (view, says) in [
        (term, "term ≥ 3"),
        (position, "snap.index ≥ 1"),
        (applied, "applied ≥ 2"),
        (commit, "commit ≥ 2"),
    ] {
        let mut checker = two_committed();
        checker.fed(compacted.clone(), 6).unwrap();
        // The same view again is fine.
        checker.fed(compacted.clone(), 7).unwrap();
        let found = expected(checker.fed(view, 8));
        assert_eq!(found, (CommitOrder, says.to_owned()));
    }
}

#[test]
fn a_commit_of_another_entry_breaks_commit_order() {
    let mut checker = two_committed();
    let mut other = with_log(follower(2, 3, Some(1)), &[(1, 1), (2, 2)]);
    other.status.commit = LogIndex(1);
    // It has another entry at 2, but hasn't committed it.
    checker.fed(other.clone(), 6).unwrap();
    other.status.commit = LogIndex(2);
    let violation = checker.fed(other, 7).unwrap_err();
    assert_eq!(violation.property, CommitOrder);
    let first = Origin {
        node: NodeId(1),
        event: 5,
    };
    assert_eq!(violation.recorded, Some(first));
}

/// A follower learns the commit index from a leader, so it can't be ahead of all of them.
#[test]
fn a_commit_that_no_leader_made_breaks_commit_order() {
    let mut checker = two_committed();
    let mut ahead = with_log(follower(2, 3, Some(1)), &[(1, 1), (2, 3), (3, 3)]);
    ahead.status.commit = LogIndex(2);
    checker.fed(ahead.clone(), 6).unwrap();
    ahead.status.commit = LogIndex(3);
    let found = expected(checker.fed(ahead, 7));
    assert_eq!(found, (CommitOrder, "index 3 committed by a leader".into()));
}

#[test]
fn each_pair_of_indexes_can_break_order_of_indexes() {
    // The snapshot covers 1, entry 2 follows.
    let good = || {
        let mut view = has_applied_two();
        view.snapshot = SnapshotMeta {
            index: LogIndex(1),
            term: Term(1),
        };
        view.entries.remove(0);
        view.status.persisted = LogIndex(2);
        view
    };
    two_committed().advanced(good(), 6).unwrap();

    let mut position = good();
    position.status.applied = LogIndex(0);
    let mut applied = good();
    applied.status.commit = LogIndex(1);
    let mut commit = good();
    commit.status.commit = LogIndex(3);
    let mut persisted = good();
    persisted.status.persisted = LogIndex(3);
    for (view, says) in [
        (position, "snap.index 1 ≤ applied 0"),
        (applied, "applied 2 ≤ commit 1"),
        (commit, "commit 3 ≤ last 2"),
        (persisted, "persisted 3 ≤ last 2"),
    ] {
        let found = expected(two_committed().advanced(view.clone(), 6));
        assert_eq!(found, (OrderOfIndexes, says.to_owned()));
        let found = expected(two_committed().started(view, 6));
        assert_eq!(found, (OrderOfIndexes, says.to_owned()));
    }
}

/// What counts is the term of the leader that committed an entry, not the entry's own.
#[test]
fn a_leader_from_before_the_commit_may_lack_the_entry() {
    let mut checker = three();
    elect(&mut checker, 2, 2);
    checker.fed(leader(2, 2), 4).unwrap();
    // Node 1 wins term 3 with node 3 alone, so node 2 hears nothing of it.
    checker.stored(candidate(1, 3), 4).unwrap();
    checker.stored(follower(3, 3, Some(1)), 4).unwrap();
    checker.before_send(&granted(3, 1, 3), 4).unwrap();
    let mut leads = with_log(leader(1, 3), &[(1, 1), (2, 3)]);
    leads.status.commit = LogIndex(2);
    checker.fed(leads, 5).unwrap();
    let by_term = checker
        .record()
        .committed_entry(LogIndex(1))
        .unwrap()
        .by_term;
    assert_eq!(by_term, Term(3));
    // Node 2 still thinks that it leads term 2, without 1:1.
    checker.fed(leader(2, 2), 6).unwrap();
}

/// The end checks every log once more, also a view that no row has compared.
#[test]
fn the_end_checks_each_property_of_a_log() {
    let end = |view: View| {
        let mut checker = two_committed();
        // Node 2 wins term 4 with node 3.
        let log = [(1, 1), (2, 3)];
        checker.stored(with_log(candidate(2, 4), &log), 6).unwrap();
        checker.stored(follower(3, 4, Some(2)), 6).unwrap();
        checker.before_send(&granted(3, 2, 4), 6).unwrap();
        checker.fed(with_log(leader(2, 4), &log), 6).unwrap();
        checker.at_end(7).unwrap();
        checker.observed(view);
        broken(checker.at_end(8))
    };
    let mut other = has_applied_two();
    other.entries[1].payload = Payload::Command(vec![1]);
    assert_eq!(end(other), LogMatching);
    assert_eq!(end(leader(2, 4)), LeaderCompleteness);
    let mut persisted = has_applied_two();
    persisted.status.persisted = LogIndex(3);
    assert_eq!(end(persisted), OrderOfIndexes);
    let mut commit = has_applied_two();
    commit.entries.pop();
    commit.status.applied = LogIndex(1);
    commit.entries.push(entry(2, 2));
    // The record has to know 2:2, or Log Matching reports it first.
    let mut checker = two_committed();
    let mut shown = commit.clone();
    shown.status.commit = LogIndex(1);
    checker.fed(shown, 6).unwrap();
    checker.observed(commit);
    assert_eq!(broken(checker.at_end(7)), CommitOrder);
}

//! The dangerous elections, played by script (Raft 8.3, Sim 6.5).

use crabraft_core::{Body, Entry, HardState, LogIndex, NodeId, Payload, Reason, Role, Term};
use crabraft_node::{Fed, Input};
use crabraft_sim::Sim;
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::Event;
use crabraft_storage::{Body as Stored, MemLog, Operation, Record};

const SEED: u64 = 7;
/// A first tick so late that the node only answers during a script.
const LATE: u64 = 1000;

/// A log that leaves its node in this term, without entries.
fn log(term: u64) -> MemLog {
    log_with(term, Vec::new())
}

fn log_with(term: u64, entries: Vec<Entry>) -> MemLog {
    let hard_state = HardState {
        term: Term(term),
        vote: None,
    };
    let body = Stored::Entries(entries);
    let mut log = MemLog::default();
    log.write(Record { hard_state, body }).unwrap();
    log.sync().unwrap();
    log
}

/// One node for each first tick, in the term at the same place.
fn cluster(first_ticks: &[u64], terms: &[u64]) -> Sim {
    let mut settings = Settings::script(first_ticks.len() as u64);
    settings.first_ticks = first_ticks.iter().map(|ticks| ticks * TICK).collect();
    let logs = terms.iter().map(|&term| log(term)).collect();
    Sim::with_logs(SEED, settings, logs).unwrap()
}

/// Three nodes in these terms, with `PreVote` and `CheckQuorum` where `switch` says so.
fn switched(first_ticks: [u64; 3], terms: [u64; 3], switch: [bool; 3]) -> Sim {
    let mut settings = Settings::script(3);
    settings.first_ticks = first_ticks.map(|ticks| ticks * TICK).to_vec();
    settings.switch = switch.to_vec();
    Sim::with_logs(SEED, settings, terms.map(log).to_vec()).unwrap()
}

/// Runs until the condition holds, which it must within `ticks`.
fn until(sim: &mut Sim, ticks: u64, what: &str, done: impl Fn(&Sim) -> bool) {
    let deadline = sim.now() + ticks * TICK;
    assert!(sim.run_until(deadline, done).unwrap(), "never: {what}");
}

fn is(sim: &Sim, node: u64, role: Role, term: u64) -> bool {
    let status = sim.status(NodeId(node));
    status.is_some_and(|status| status.role == role && status.term == Term(term))
}

fn votes(sim: &Sim, node: u64) -> Vec<NodeId> {
    sim.status(NodeId(node)).unwrap().votes
}

fn durable_vote(sim: &Sim, node: u64) -> Option<NodeId> {
    sim.view(NodeId(node)).unwrap().durable.vote
}

fn cut_both(sim: &mut Sim, a: u64, b: u64) {
    sim.cut(NodeId(a), NodeId(b));
    sim.cut(NodeId(b), NodeId(a));
}

/// Whether `from` has sent `to` a vote reply of this term with this answer.
fn replied(sim: &Sim, from: u64, to: u64, term: u64, granted: bool) -> bool {
    sim.sent().iter().any(|sent| {
        let message = &sent.message;
        (message.from, message.to, message.term) == (NodeId(from), NodeId(to), Term(term))
            && message.body == Body::VoteReply { granted }
    })
}

/// What `node` answered to the replies of `from` that it was fed.
fn answers_to(sim: &Sim, node: u64, from: u64) -> Vec<Fed> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match &traced.event {
            Event::Feed {
                node: one,
                input: Some(Input::Message(message)),
                result,
                ..
            } if *one == NodeId(node) && message.from == NodeId(from) => Some(*result),
            _ => None,
        })
        .collect()
}

#[test]
fn a_split_vote_gives_no_leader_in_term_5() {
    let mut sim = cluster(&[1, 1, LATE, LATE], &[4; 4]);
    cut_both(&mut sim, 1, 4);
    cut_both(&mut sim, 2, 3);
    cut_both(&mut sim, 1, 2);
    until(&mut sim, 40, "two candidates with two votes each", |sim| {
        [1, 2]
            .into_iter()
            .all(|node| is(sim, node, Role::Candidate, 5) && votes(sim, node).len() == 2)
    });
    assert_eq!(sim.leader(), None);
    sim.heal();
    until(&mut sim, 200, "a leader", |sim| sim.leader().is_some());
    assert_eq!(sim.record().leader(Term(5)), None);
    let leader = sim.leader().unwrap();
    assert!(sim.status(leader).unwrap().term > Term(5));
}

#[test]
fn a_candidate_that_receives_term_7_drops_the_votes_of_term_5() {
    let mut sim = cluster(&[10, 1, LATE], &[4, 6, 4]);
    let (one, two) = (NodeId(1), NodeId(2));
    sim.hold(two, one);
    sim.cut(one, two);
    sim.cut(two, NodeId(3));
    until(&mut sim, 40, "node 2 campaigns", |sim| {
        is(sim, 2, Role::Candidate, 7) && sim.sent().iter().any(|sent| sent.message.from == two)
    });
    sim.cut(two, one);
    until(&mut sim, 40, "node 1 campaigns", |sim| {
        is(sim, 1, Role::Candidate, 5)
    });
    sim.hold(NodeId(3), one);
    until(&mut sim, 5, "node 3 grants", |sim| {
        replied(sim, 3, 1, 5, true)
    });
    sim.release(two, one);
    until(&mut sim, 5, "term 7 arrives", |sim| {
        is(sim, 1, Role::Follower, 7)
    });
    assert_eq!(votes(&sim, 1), []);
    sim.release(NodeId(3), one);
    until(&mut sim, 5, "the grant of term 5 arrives", |sim| {
        !answers_to(sim, 1, 3).is_empty()
    });
    assert_eq!(answers_to(&sim, 1, 3), [Fed::Ignored(Reason::EarlierTerm)]);
    assert_eq!(votes(&sim, 1), []);
}

#[test]
fn a_late_vote_is_not_counted() {
    let mut sim = cluster(&[1, LATE, LATE], &[4; 3]);
    let one = NodeId(1);
    sim.hold(NodeId(2), one);
    sim.hold(NodeId(3), one);
    until(&mut sim, 40, "both grant term 5", |sim| {
        replied(sim, 2, 1, 5, true) && replied(sim, 3, 1, 5, true)
    });
    // The requests of the next term reach nobody, so only the old votes arrive.
    sim.cut(one, NodeId(2));
    sim.cut(one, NodeId(3));
    until(&mut sim, 40, "node 1 campaigns again", |sim| {
        is(sim, 1, Role::Candidate, 6) && votes(sim, 1) == [NodeId(1)]
    });
    sim.release(NodeId(2), one);
    sim.release(NodeId(3), one);
    until(&mut sim, 3, "both old votes arrive", |sim| {
        !answers_to(sim, 1, 2).is_empty() && !answers_to(sim, 1, 3).is_empty()
    });
    for from in [2, 3] {
        assert_eq!(
            answers_to(&sim, 1, from),
            [Fed::Ignored(Reason::EarlierTerm)]
        );
    }
    assert!(is(&sim, 1, Role::Candidate, 6));
    assert_eq!(sim.record().leader(Term(6)), None);
}

#[test]
fn a_candidate_that_crashes_before_the_sync_returns_in_the_old_term() {
    let mut sim = cluster(&[1, LATE, LATE], &[4; 3]);
    // The first operation is the write of the term and the vote.
    sim.crash(NodeId(1), true, 1);
    until(&mut sim, 40, "node 1 ends", |sim| {
        sim.status(NodeId(1)).is_none()
    });
    let crashed_at = sim.trace().events().iter().find_map(|t| match t.event {
        Event::Crash { operation, .. } => operation,
        _ => None,
    });
    assert!(
        matches!(crashed_at, Some((_, Operation::Write))),
        "{crashed_at:?}"
    );
    assert_eq!(sim.sent(), [], "no request had left");
    sim.start_again(NodeId(1)).unwrap();
    let status = sim.status(NodeId(1)).unwrap();
    assert_eq!(
        (status.role, status.term, status.vote),
        (Role::Follower, Term(4), None)
    );
}

#[test]
fn a_candidate_that_crashes_after_the_sync_keeps_its_vote() {
    // Node 5 campaigns in the same term and asks only node 1, later.
    let mut sim = cluster(&[1, LATE, LATE, LATE, 1], &[4; 5]);
    let (one, five) = (NodeId(1), NodeId(5));
    sim.cut(one, five);
    for other in 2..=4 {
        sim.cut(five, NodeId(other));
    }
    sim.hold(five, one);
    sim.hold(NodeId(3), one);
    sim.hold(NodeId(4), one);
    until(
        &mut sim,
        40,
        "node 1 has two votes and node 5 campaigns",
        |sim| {
            is(sim, 1, Role::Candidate, 5)
                && votes(sim, 1).len() == 2
                && is(sim, 5, Role::Candidate, 5)
                && sim.sent().iter().any(|sent| sent.message.from == NodeId(5))
        },
    );
    sim.cut(five, one);
    for other in 2..=5 {
        sim.cut(one, NodeId(other));
    }
    assert_eq!(durable_vote(&sim, 1), Some(one));
    sim.crash(one, true, 0);
    sim.start_again(one).unwrap();
    let status = sim.status(one).unwrap();
    assert_eq!(
        (status.role, status.term, status.vote),
        (Role::Follower, Term(5), Some(one))
    );
    assert_eq!(status.votes, []);
    sim.release(NodeId(3), one);
    until(&mut sim, 3, "a late grant arrives", |sim| {
        !answers_to(sim, 1, 3).is_empty()
    });
    assert_eq!(answers_to(&sim, 1, 3), [Fed::Ignored(Reason::NotWaiting)]);
    sim.release(five, one);
    until(&mut sim, 3, "node 1 refuses node 5", |sim| {
        replied(sim, 1, 5, 5, false)
    });
    assert_eq!(sim.record().leader(Term(5)), None);
}

#[test]
fn a_voter_that_restarts_refuses_a_second_candidate() {
    let mut sim = cluster(&[1, 1, LATE], &[4; 3]);
    let (two, three) = (NodeId(2), NodeId(3));
    cut_both(&mut sim, 1, 2);
    sim.hold(two, three);
    sim.hold(three, NodeId(1));
    until(
        &mut sim,
        40,
        "node 3 has voted and node 2 campaigns",
        |sim| {
            durable_vote(sim, 3) == Some(NodeId(1))
                && is(sim, 2, Role::Candidate, 5)
                && sim.sent().iter().any(|sent| sent.message.from == NodeId(2))
        },
    );
    sim.cut(NodeId(1), three);
    sim.cut(two, three);
    sim.crash(three, true, 0);
    sim.start_again(three).unwrap();
    assert_eq!(sim.status(three).unwrap().vote, Some(NodeId(1)));
    sim.release(two, three);
    until(&mut sim, 3, "node 3 refuses node 2", |sim| {
        replied(sim, 3, 2, 5, false)
    });
    assert!(!replied(&sim, 3, 2, 5, true));
}

/// X3. Node 3 has no switch, so it comes back with a higher term and asks for votes. The
/// leader's messages still don't reach it, so that nothing else tells the leader its term.
#[test]
fn a_returning_node_does_not_depose_the_leader() {
    let mut sim = switched([1, LATE, 1], [0; 3], [true, true, false]);
    let three = NodeId(3);
    cut_both(&mut sim, 1, 3);
    cut_both(&mut sim, 2, 3);
    until(
        &mut sim,
        200,
        "node 1 leads and node 3 is far ahead",
        |sim| {
            sim.leader() == Some(NodeId(1))
                && sim
                    .status(three)
                    .is_some_and(|status| status.term > Term(3))
        },
    );
    let term = sim.status(NodeId(1)).unwrap().term;
    sim.heal();
    sim.cut(NodeId(1), three);
    let later = sim.now() + 100 * TICK;
    sim.run_until(later, |_| false).unwrap();
    for node in [1, 2] {
        let now = sim.status(NodeId(node)).unwrap().term;
        assert_eq!(now, term, "node 3 deposed the leader of node {node}");
        assert!(
            answers_to(&sim, node, 3).contains(&Fed::Ignored(Reason::LeaderAlive)),
            "node {node} got no request of node 3"
        );
    }
    assert_eq!(sim.leader(), Some(NodeId(1)));
}

/// X4. Node 3 is ahead and has the switch, so it only asks before it campaigns, and the
/// others refuse while they hear their leader. The leader learns the term from the answer to
/// its own heartbeat.
#[test]
fn a_node_with_a_higher_term_returns_and_the_leader_steps_down() {
    let mut sim = switched([1, LATE, 1], [0, 0, 9], [true; 3]);
    cut_both(&mut sim, 1, 3);
    cut_both(&mut sim, 2, 3);
    until(&mut sim, 40, "node 1 leads term 1", |sim| {
        is(sim, 1, Role::Leader, 1)
    });
    assert!(is(&sim, 3, Role::PreCandidate, 9) || is(&sim, 3, Role::Follower, 9));
    sim.heal();
    until(
        &mut sim,
        200,
        "a leader above term 9 that all follow",
        |sim| {
            sim.leader().is_some_and(|leader| {
                let term = sim.status(leader).unwrap().term;
                term > Term(9)
                    && [1, 2, 3].map(NodeId).into_iter().all(|node| {
                        sim.status(node).is_some_and(|status| {
                            (status.term, status.leader) == (term, Some(leader))
                        })
                    })
            })
        },
    );
    assert_eq!(sim.record().leader(Term(1)), Some(NodeId(1)));
}

/// X1. Node 1 has the switch and the only log that can win. Node 3 is cut off, so node 1
/// needs the pre-vote of node 2, which has no switch.
#[test]
fn a_node_without_the_switch_still_answers_a_pre_vote() {
    let entry = Entry {
        index: LogIndex(1),
        term: Term(1),
        payload: Payload::Noop,
    };
    let mut settings = Settings::script(3);
    settings.first_ticks = vec![TICK; 3];
    settings.switch = vec![true, false, false];
    let logs = vec![log_with(1, vec![entry]), log(1), log(1)];
    let mut sim = Sim::with_logs(SEED, settings, logs).unwrap();
    cut_both(&mut sim, 1, 3);
    cut_both(&mut sim, 2, 3);
    until(&mut sim, 200, "node 1 leads", |sim| {
        sim.leader() == Some(NodeId(1))
    });
}

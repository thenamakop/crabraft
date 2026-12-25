//! Messages that a correct cluster never sends, put into the network of a run (Sim 8.5).

use crabraft_core::{AppendOutcome, Body, LogIndex, Message, NodeId, Reason, Round, Term};
use crabraft_node::Ended;
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::Event;
use crabraft_sim::{Failure, Sim};

/// A calm cluster with its leader, one other node and the leader's term.
fn led() -> (Sim, NodeId, NodeId, Term) {
    let mut settings = Settings::script(3);
    settings.faulty_ticks = 200;
    let mut sim = Sim::new(7, settings).unwrap();
    sim.run_until(40 * TICK, |_| false).unwrap();
    let leader = sim.leader().unwrap();
    let other = [NodeId(1), NodeId(2)][usize::from(leader == NodeId(1))];
    let term = sim.status(leader).unwrap().term;
    (sim, leader, other, term)
}

fn verdict(sim: &mut Sim, from: NodeId, to: NodeId, term: Term, body: Body) -> Failure {
    let message = Message {
        from,
        to,
        term,
        body,
    };
    sim.inject(message).unwrap();
    sim.play().unwrap_err()
}

#[test]
fn a_malformed_message_fails_the_run() {
    let (mut sim, leader, other, _) = led();
    let reply = Body::VoteReply { granted: false };
    let failure = verdict(&mut sim, other, leader, Term(0), reply);
    let reason = Reason::Malformed;
    assert_eq!(
        failure,
        Failure::BadMessage {
            node: leader.0,
            reason
        }
    );
}

#[test]
fn an_impossible_message_fails_the_run() {
    let (mut sim, leader, other, term) = led();
    let reply = Body::AppendReply(AppendOutcome::Accepted {
        match_index: LogIndex(1000),
        round: Round(1),
    });
    let failure = verdict(&mut sim, other, leader, term, reply);
    let reason = Reason::Impossible;
    assert_eq!(
        failure,
        Failure::BadMessage {
            node: leader.0,
            reason
        }
    );
}

#[test]
fn a_stopped_core_fails_the_run_without_a_restart() {
    let (mut sim, leader, other, term) = led();
    let append = Body::AppendEntries {
        prev_index: LogIndex(0),
        prev_term: Term(0),
        entries: Vec::new(),
        commit: LogIndex(0),
        round: Round(1),
    };
    let failure = verdict(&mut sim, other, leader, term, append);
    assert!(
        matches!(failure, Failure::Ended { node, reason: Ended::Core(_) } if node == leader.0),
        "{failure}"
    );
    let events = sim.trace().events().iter();
    let starts = events.filter(|t| matches!(t.event, Event::Start { .. }));
    assert_eq!(starts.count(), 3);
}

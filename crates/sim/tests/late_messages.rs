//! Late and shorter messages remove nothing (R6), and a leftover entry isn't committed
//! (R7). Raft 9.2 and 10.3, played by script.
//!
//! A late message is a copy of one that node 1 has sent, injected again: the network
//! delivers it late. A hold can't do this, because it keeps back every later message of
//! the link too.

use crabraft_core::{Body, Entry, HardState, LogIndex, Message, NodeId, Payload, Role, Term};
use crabraft_node::{Fed, Input};
use crabraft_sim::Sim;
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::Event;
use crabraft_storage::{Body as Stored, MemLog, Record};

const SEED: u64 = 7;
const LEADER: NodeId = NodeId(1);
const FOLLOWER: NodeId = NodeId(2);

/// A log in term 2 whose entries have these terms, from index 1.
fn log(terms: &[u64]) -> MemLog {
    let entries = terms
        .iter()
        .zip(1..)
        .map(|(&term, index)| Entry {
            index: LogIndex(index),
            term: Term(term),
            payload: Payload::Command(vec![]),
        })
        .collect();
    let hard_state = HardState {
        term: Term(2),
        vote: None,
    };
    let body = Stored::Entries(entries);
    let mut log = MemLog::default();
    log.write(Record { hard_state, body }).unwrap();
    log.sync().unwrap();
    log
}

/// Three nodes with these logs. Only node 1 campaigns, so it leads term 3.
fn cluster(logs: [&[u64]; 3]) -> Sim {
    let mut settings = Settings::script(3);
    // A heartbeat every tick would follow each batch before its answer is back. A core
    // that cuts after `prev_index` would then fail during the setup, not at the late
    // message.
    settings.heartbeat_ticks = 6;
    settings.election_ticks = 40;
    settings.first_ticks = vec![TICK, 1000 * TICK, 1000 * TICK];
    Sim::with_logs(SEED, settings, logs.map(log).to_vec()).unwrap()
}

/// Runs until the condition holds, which it must within 200 ticks.
fn until(sim: &mut Sim, what: &str, done: impl Fn(&Sim) -> bool) {
    let deadline = sim.now() + 200 * TICK;
    assert!(sim.run_until(deadline, done).unwrap(), "never: {what}");
}

/// Loses the next message to node 2 that has entries.
fn lose_next_batch(sim: &mut Sim) {
    sim.drop_next(|message| {
        message.to == FOLLOWER
            && matches!(&message.body, Body::AppendEntries { entries, .. } if !entries.is_empty())
    });
}

/// The first message to node 2 with such a body.
fn sent_to_follower(sim: &Sim, wanted: impl Fn(&Body) -> bool) -> Option<Message> {
    let mut messages = sim.sent().iter().map(|sent| &sent.message);
    messages
        .find(|message| message.to == FOLLOWER && wanted(&message.body))
        .cloned()
}

/// What its receiver did with this message, once for each time that it was fed it.
fn fed(sim: &Sim, message: &Message) -> Vec<Fed> {
    let events = sim.trace().events().iter();
    events
        .filter_map(|traced| match &traced.event {
            Event::Feed {
                node,
                input: Some(Input::Message(input)),
                result,
                ..
            } if *node == message.to && input == message => Some(*result),
            _ => None,
        })
        .collect()
}

/// The terms of the entries on the disk of node 2, its commit index and its applied index.
fn follower(sim: &Sim) -> (Vec<u64>, u64, u64) {
    let view = sim.view(FOLLOWER).unwrap();
    let stored = view.durable.entries.iter().map(|entry| entry.term.0);
    let (commit, applied) = (view.status.commit, view.status.applied);
    (stored.collect(), commit.0, applied.0)
}

/// Node 2 has stored, committed and applied the leader's entries 4 and 5. With
/// `lose_first_batch`, the first copy of entry 4 is lost, so that heartbeats with
/// `prev_index` 3 are sent before node 2 has it.
fn follower_with_entries_4_and_5(lose_first_batch: bool) -> Sim {
    let mut sim = cluster([&[1, 1, 1]; 3]);
    if lose_first_batch {
        lose_next_batch(&mut sim);
    }
    // A command right behind an answered heartbeat, so that no heartbeat overtakes its
    // batch.
    until(
        &mut sim,
        "both have entry 4 and answered a heartbeat",
        |sim| {
            sim.status(LEADER).is_some_and(|status| {
                status.commit == LogIndex(4)
                    && status.peers.iter().all(|(_, peer)| {
                        peer.matched == LogIndex(4) && peer.confirmed == status.round
                    })
            })
        },
    );
    sim.propose(LEADER, vec![5]).unwrap();
    until(&mut sim, "node 2 applies entry 5", |sim| {
        sim.status(FOLLOWER).unwrap().applied == LogIndex(5)
    });
    assert_eq!(follower(&sim), (vec![1, 1, 1, 3, 3], 5, 5));
    sim
}

/// Delivers a copy of a message that node 2 was fed before, and lets the cluster go on.
fn deliver_again(sim: &mut Sim, late: &Message) {
    assert_eq!(fed(sim, late), [Fed::Done]);
    sim.inject(late.clone()).unwrap();
    until(sim, "node 2 is fed the copy", |sim| {
        fed(sim, late).len() == 2
    });
    assert_eq!(fed(sim, late), [Fed::Done; 2]);
    sim.run_until(sim.now() + 20 * TICK, |_| false).unwrap();
}

#[test]
fn a_late_heartbeat_removes_nothing() {
    let mut sim = follower_with_entries_4_and_5(true);
    let late = sent_to_follower(&sim, |body| {
        matches!(body, Body::AppendEntries { prev_index: LogIndex(3), entries, .. } if entries.is_empty())
    })
    .unwrap();
    deliver_again(&mut sim, &late);
    assert_eq!(follower(&sim), (vec![1, 1, 1, 3, 3], 5, 5));
}

#[test]
fn a_late_shorter_message_removes_nothing() {
    let mut sim = follower_with_entries_4_and_5(false);
    // It brought only entry 4.
    let late = sent_to_follower(&sim, |body| {
        matches!(body, Body::AppendEntries { prev_index: LogIndex(3), entries, .. } if entries.len() == 1)
    })
    .unwrap();
    deliver_again(&mut sim, &late);
    assert_eq!(follower(&sim), (vec![1, 1, 1, 3, 3], 5, 5));
}

/// The example of Raft 10.3: node 2 has a leftover 3:2, and the leader commits its own
/// 3:3 with node 3.
#[test]
fn a_leftover_entry_isnt_committed() {
    let mut sim = cluster([&[1, 2], &[1, 2, 2], &[1, 2]]);
    lose_next_batch(&mut sim);
    let wanted = |body: &Body| matches!(body, Body::AppendEntries { prev_index: LogIndex(2), entries, commit: LogIndex(3), .. } if entries.is_empty());
    until(&mut sim, "a heartbeat with prev 2 and commit 3", |sim| {
        sent_to_follower(sim, wanted).is_some()
    });
    let heartbeat = sent_to_follower(&sim, wanted).unwrap();
    let leader = sim.status(LEADER).unwrap();
    assert_eq!((leader.role, leader.commit), (Role::Leader, LogIndex(3)));
    assert_eq!(fed(&sim, &heartbeat), [], "it is still on its way");
    assert_eq!(follower(&sim), (vec![1, 2, 2], 0, 0));

    until(&mut sim, "node 2 is fed the heartbeat", |sim| {
        !fed(sim, &heartbeat).is_empty()
    });
    assert_eq!(fed(&sim, &heartbeat), [Fed::Done]);
    assert_eq!(follower(&sim), (vec![1, 2, 2], 2, 2));

    until(&mut sim, "node 2 applies 3:3", |sim| {
        sim.status(FOLLOWER).unwrap().applied == LogIndex(3)
    });
    assert_eq!(follower(&sim), (vec![1, 2, 3], 3, 3));
}

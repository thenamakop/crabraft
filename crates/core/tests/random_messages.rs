//! Random calls and messages, malformed ones included, at a node in every role. Nothing may
//! panic, and a message that is not taken changes nothing.

#![allow(clippy::disallowed_macros)]

use std::cell::RefCell;
use std::collections::BTreeMap;

use crabraft_core::{
    AppendOutcome, Body, Config, ENTRY_OVERHEAD, Entry, Error, LogIndex, MAX_COMMAND_BYTES,
    Message, Node, NodeId, Payload, Reason, Restored, Role, Round, Stepped, Term,
};
use proptest::collection::vec;
use proptest::prelude::*;
use proptest::test_runner::{Config as RunnerConfig, RngAlgorithm, TestRng, TestRunner};

const CASES: u32 = 10_000;

/// A number close to what the node holds, or any other.
#[derive(Clone, Copy, Debug)]
enum Num {
    Near(i8),
    Any(u64),
}

impl Num {
    fn at(self, base: u64) -> u64 {
        match self {
            Num::Near(delta) => base.saturating_add_signed(delta.into()),
            Num::Any(value) => value,
        }
    }
}

#[derive(Clone, Debug)]
enum Kind {
    RequestVote(Num, Num),
    VoteReply(bool),
    /// `prev_index`, `prev_term`, the entries as (gap, term step), `commit` and `round`.
    AppendEntries(Num, Num, Vec<(u8, u8)>, Num, Num),
    InstallSnapshot(Num, Num, Num),
    Accepted(Num, Num),
    Rejected(Num, Num, Num),
    StaleTerm,
    /// The proposed term, `last_index` and `last_term`.
    PreVote(Num, Num, Num),
    PreVoteReply(Num, bool),
}

#[derive(Clone, Debug)]
enum Op {
    Tick(u8),
    Propose(u8),
    Ready,
    Advance,
    Message {
        from: u64,
        to: u64,
        term: Num,
        body: Kind,
    },
}

fn num() -> impl Strategy<Value = Num> {
    let any_value = prop_oneof![Just(0), Just((1 << 62) + 1), Just(u64::MAX), 0..20u64];
    prop_oneof![
        12 => Just(Num::Near(0)),
        3 => (-2..=2i8).prop_map(Num::Near),
        1 => any_value.prop_map(Num::Any),
    ]
}

fn kind() -> impl Strategy<Value = Kind> {
    let entries = vec((prop_oneof![9 => Just(0u8), 1 => 1..3u8], 0..2u8), 0..3);
    prop_oneof![
        3 => (num(), num()).prop_map(|(a, b)| Kind::RequestVote(a, b)),
        4 => any::<bool>().prop_map(Kind::VoteReply),
        3 => (num(), num(), entries, num(), num())
            .prop_map(|(a, b, e, c, d)| Kind::AppendEntries(a, b, e, c, d)),
        1 => (num(), num(), num()).prop_map(|(a, b, c)| Kind::InstallSnapshot(a, b, c)),
        2 => (num(), num()).prop_map(|(a, b)| Kind::Accepted(a, b)),
        1 => (num(), num(), num()).prop_map(|(a, b, c)| Kind::Rejected(a, b, c)),
        1 => Just(Kind::StaleTerm),
        3 => (num(), num(), num()).prop_map(|(a, b, c)| Kind::PreVote(a, b, c)),
        4 => (num(), any::<bool>()).prop_map(|(a, b)| Kind::PreVoteReply(a, b)),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    let address = prop_oneof![8 => 2..4u64, 1 => 0..7u64];
    let to = prop_oneof![19 => Just(1u64), 1 => 0..7u64];
    let message = (address, to, num(), kind()).prop_map(|(from, to, term, body)| Op::Message {
        from,
        to,
        term,
        body,
    });
    prop_oneof![
        3 => (1..25u8).prop_map(Op::Tick),
        1 => (0..3u8).prop_map(Op::Propose),
        4 => Just(Op::Ready),
        4 => Just(Op::Advance),
        10 => message,
    ]
}

/// The message, with its numbers taken from where the node stands.
fn message(node: &Node, from: u64, to: u64, term: Num, body: &Kind) -> Message {
    let status = node.status();
    let term = term.at(status.term.0);
    let last = node.log().last_index().0;
    let last_term = node.log().last_term().0;
    let round = status.round.0.max(1);
    let index = |n: Num| LogIndex(n.at(last));
    let body = match body {
        Kind::RequestVote(a, b) => Body::RequestVote {
            last_index: index(*a),
            last_term: Term(b.at(last_term)),
        },
        Kind::VoteReply(granted) => Body::VoteReply { granted: *granted },
        Kind::AppendEntries(a, b, entries, c, d) => {
            let prev_index = index(*a);
            let prev_term = Term(b.at(last_term));
            let mut at = (prev_index.0, prev_term.0);
            let entries = entries.iter().map(|&(gap, step)| {
                at.0 = at.0.saturating_add(1 + u64::from(gap));
                at.1 = at.1.saturating_add(u64::from(step)).max(1);
                Entry {
                    index: LogIndex(at.0),
                    term: Term(at.1),
                    payload: Payload::Noop,
                }
            });
            Body::AppendEntries {
                prev_index,
                prev_term,
                entries: entries.collect(),
                commit: index(*c),
                round: Round(d.at(round)),
            }
        }
        Kind::InstallSnapshot(a, b, c) => Body::InstallSnapshot {
            index: index(*a),
            term_at_index: Term(b.at(term)),
            round: Round(c.at(round)),
        },
        Kind::Accepted(a, b) => Body::AppendReply(AppendOutcome::Accepted {
            match_index: index(*a),
            round: Round(b.at(round)),
        }),
        Kind::Rejected(a, b, c) => Body::AppendReply(AppendOutcome::Rejected {
            conflict_term: Term(a.at(last_term)),
            conflict_index: index(*b),
            round: Round(c.at(round)),
        }),
        Kind::StaleTerm => Body::AppendReply(AppendOutcome::StaleTerm),
        // Around the term after ours, which is what a correct sender proposes.
        Kind::PreVote(a, b, c) => Body::PreVote {
            proposed_term: Term(a.at(term.saturating_add(1))),
            last_index: index(*b),
            last_term: Term(c.at(last_term)),
        },
        Kind::PreVoteReply(a, granted) => Body::PreVoteReply {
            proposed_term: Term(a.at(status.term.0.saturating_add(1))),
            granted: *granted,
        },
    };
    Message {
        from: NodeId(from),
        to: NodeId(to),
        term: Term(term),
        body,
    }
}

type Counts = BTreeMap<&'static str, u64>;

fn run(
    members: u64,
    switch: bool,
    seed: u64,
    ops: &[Op],
    counts: &RefCell<Counts>,
) -> Result<(), TestCaseError> {
    let count = |name| *counts.borrow_mut().entry(name).or_insert(0) += 1;
    let config = Config {
        id: NodeId(1),
        members: (1..=members).map(NodeId).collect(),
        election_ticks: 10,
        heartbeat_ticks: 1,
        stability_checks: switch,
        max_batch_bytes: MAX_COMMAND_BYTES + ENTRY_OVERHEAD,
        max_batch_entries: 1024,
    };
    let mut node = Node::new(config, Restored::default(), seed).unwrap();
    count("cases");
    for op in ops {
        let stopped = match op {
            Op::Tick(times) => (0..*times).try_for_each(|_| node.tick()).err(),
            Op::Propose(len) => node.propose(vec![0; usize::from(*len)]).err(),
            Op::Ready => node.ready().err(),
            Op::Advance => node.advance().err(),
            Op::Message {
                from,
                to,
                term,
                body,
            } => {
                let message = message(&node, *from, *to, *term, body);
                let before = node.status();
                let log = node.log().clone();
                let result = node.step(message);
                match &result {
                    Ok(Stepped::Done) => count("done"),
                    Ok(Stepped::Ignored(reason)) => {
                        count(match reason {
                            Reason::Malformed => "malformed",
                            Reason::Impossible => "impossible",
                            Reason::LeaderAlive => "leader alive",
                            _ => "ignored",
                        });
                        let after = node.status();
                        prop_assert_eq!(
                            (after.term, after.vote, after.commit),
                            (before.term, before.vote, before.commit)
                        );
                        prop_assert_eq!(node.log(), &log);
                    }
                    Err(Error::Stopped(_)) => count("stopped"),
                    Err(_) => {}
                }
                prop_assert!(node.status().term >= before.term);
                prop_assert!(node.status().commit >= before.commit);
                result.err()
            }
        };
        if let Some(error @ Error::Stopped(_)) = stopped {
            prop_assert_eq!(node.tick(), Err(error.clone()));
            prop_assert_eq!(node.ready(), Err(error));
            return Ok(());
        }
        count(match node.status().role {
            Role::Follower => "follower",
            Role::PreCandidate => "pre-candidate",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        });
    }
    Ok(())
}

#[test]
fn random_calls_and_messages_never_panic() {
    let config = RunnerConfig {
        cases: CASES,
        failure_persistence: None,
        ..RunnerConfig::default()
    };
    let rng = TestRng::from_seed(RngAlgorithm::ChaCha, &[7; 32]);
    let mut runner = TestRunner::new_with_rng(config, rng);
    let counts = RefCell::new(Counts::new());
    let case = (
        prop_oneof![Just(3u64), Just(5u64)],
        any::<bool>(),
        any::<u64>(),
        vec(op(), 1..80),
    );
    runner
        .run(&case, |(members, switch, seed, ops)| {
            run(members, switch, seed, &ops, &counts)
        })
        .unwrap();
    let counts = counts.into_inner();
    println!("{counts:?}");
    for name in [
        "cases",
        "follower",
        "pre-candidate",
        "candidate",
        "leader",
        "done",
        "malformed",
        "impossible",
        "ignored",
        "leader alive",
        "stopped",
    ] {
        assert!(
            counts.get(name).is_some_and(|&n| n > 0),
            "{name}: {counts:?}"
        );
    }
}

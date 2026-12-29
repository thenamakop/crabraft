//! The Figure 8 scenario of the Raft paper, the scripted test of §10.2 of
//! `docs/designs/raft-core.md`: `max_batch_entries` = 1, the switch off, and
//! every node starts from a snapshot that covers `1:1`.
//!
//! `1:1` is a no-op entry, so the state at the snapshot is the empty one, and
//! S1's commit index is 1 when it restarts in step c.
//!
//! Steps a to c are the common part. d and e are two mutually exclusive
//! continuations of c ("Instead of d"):
//! - At c, 2:2 is on S1, S2 and S3, a majority, but entry 2 is from term 2 and
//!   the leader is in term 4: the commit index stays at 1 (R4, the term check).
//! - e: 3:4 reaches S2 and S3, the commit index becomes 3, which commits 2:2
//!   without a client waiting for it. S5 can't win any more: S1, S2 and S3 end
//!   with term 4 and refuse it.
//! - d: S1 crashes; S5 wins term 5 with S2, S3 and S4, and its 2:3 replaces
//!   2:2 (its own no-op 3:5 follows).

use crabraft_core::{Body, Entry, HardState, LogIndex, Message, NodeId, Payload, Role, Term};
use crabraft_sim::Sim;
use crabraft_sim::settings::{Settings, TICK};
use crabraft_storage::{Body as Stored, MemLog, Record, SnapshotKind, replay};

const SEED: u64 = 12345;

/// One node's disk: a snapshot that covers `1:1` (a no-op entry).
fn log_with_snapshot(term: Term) -> MemLog {
    let hard_state = HardState { term, vote: None };
    let body = Stored::Snapshot {
        meta: crabraft_core::SnapshotMeta {
            index: LogIndex(1),
            term: Term(1),
        },
        kind: SnapshotKind::Install,
    };
    let mut log = MemLog::default();
    log.write(Record { hard_state, body }).unwrap();
    log.sync().unwrap();
    log
}

/// Runs until the deadline and says what it never reached.
fn until(sim: &mut Sim, ticks: u64, what: &str, done: impl Fn(&Sim) -> bool) {
    let deadline = sim.now() + ticks * TICK;
    let reached = sim.run_until(deadline, done).unwrap();
    assert!(reached, "never: {what}");
}

/// The log that a start of this node would find, as (index, term), the snapshot first.
fn log_of(sim: &Sim, node: NodeId) -> Vec<(u64, u64)> {
    let found = replay(sim.disk(node).expect("node disk exists").records());
    let first = (found.snapshot.index.0, found.snapshot.term.0);
    let entries = found.entries.iter().map(|e| (e.index.0, e.term.0));
    std::iter::once(first).chain(entries).collect()
}

/// What a leader knows to be stored on another node.
fn matched(sim: &Sim, leader: NodeId, peer: NodeId) -> Option<LogIndex> {
    let status = sim.status(leader)?;
    let mut peers = status.peers.iter();
    peers.find(|(id, _)| *id == peer).map(|(_, p)| p.matched)
}

fn assert_log_entries(sim: &Sim, node: NodeId, expected: &[(u64, u64)]) {
    let actual = log_of(sim, node);
    assert!(
        actual == expected,
        "Node {node:?} log mismatch. Actual: {actual:?}, expected: {expected:?}"
    );
}

fn build_sim() -> Sim {
    let mut settings = Settings::script(5);
    settings.max_batch_entries = 1;
    // Election timeouts are drawn in [election_ticks, 2*election_ticks) per node,
    // from that node's core seed. A TICK-wide stagger is not enough to guarantee
    // that S1 campaigns first. So S1's first tick fires at time 1 and S1's
    // timeout fires by time ~16*TICK; S2 to S5's first ticks fire at time 10000,
    // well after S1 has already won term 2 and appended its no-op.
    settings.first_ticks = vec![1, 10000, 10000, 10000, 10000];

    let logs = (0..5).map(|_| log_with_snapshot(Term(1))).collect();
    Sim::with_logs(SEED, settings, logs).unwrap()
}

/// Steps a to c of §10.2, checking after each that the five logs equal the
/// table. Ends with S1 leader in term 4, S2 and S3 up, S4 and S5 down, and
/// S1's commit index at 1 (R4).
fn run_a_b_c(mut sim: Sim) -> Sim {
    // === Step a: S1 leads term 2, appends its no-op 2:2, reaches only S2, crashes.
    // S1 becomes leader the instant it has the votes; that very step appends the
    // no-op 2:2 and queues its first broadcast, which would carry 2:2 to every
    // peer. So cut S1 from S3, S4, S5 right then: 2:2 reaches only S2.
    until(&mut sim, 2000, "S1 leads in term 2", |s| {
        s.status(NodeId(1))
            .is_some_and(|st| st.role == Role::Leader && st.term == Term(2))
    });
    sim.cut(NodeId(1), NodeId(3));
    sim.cut(NodeId(1), NodeId(4));
    sim.cut(NodeId(1), NodeId(5));
    until(&mut sim, 200, "S1 and S2 have persisted 2:2", |s| {
        s.status(NodeId(1))
            .is_some_and(|st| st.persisted >= LogIndex(2))
            && s.status(NodeId(2))
                .is_some_and(|st| st.persisted >= LogIndex(2))
    });

    // S1 crashes. S3 and S4 are crashed with it, so that none of them campaigns
    // term 3 on its own in step b; S5 keeps running and will.
    sim.crash(NodeId(1), true, 0);
    sim.crash(NodeId(3), true, 0);
    sim.crash(NodeId(4), true, 0);

    assert_log_entries(&sim, NodeId(1), &[(1, 1), (2, 2)]);
    assert_log_entries(&sim, NodeId(2), &[(1, 1), (2, 2)]);
    assert_log_entries(&sim, NodeId(3), &[(1, 1)]);
    assert_log_entries(&sim, NodeId(4), &[(1, 1)]);
    assert_log_entries(&sim, NodeId(5), &[(1, 1)]);

    // === Step b: S5 wins term 3 with S3 and S4, appends its no-op 2:3, crashes.
    // S2 is isolated so it neither votes for S5 nor campaigns into the way.
    // Crash S2 right after the isolation cuts: while isolated S2 would keep
    // re-campaigning and inflating its term, and it would restart in step c
    // with an inflated hard state that refuses S1's term 4.
    sim.cut(NodeId(2), NodeId(3));
    sim.cut(NodeId(3), NodeId(2));
    sim.cut(NodeId(2), NodeId(4));
    sim.cut(NodeId(4), NodeId(2));
    sim.cut(NodeId(2), NodeId(5));
    sim.cut(NodeId(5), NodeId(2));
    sim.crash(NodeId(2), true, 0);

    // S5 campaigns term 3 while S3 and S4 are still down, so it gets no votes
    // yet and keeps re-campaigning. Bring S3 and S4 up, at hard term 2: S5's
    // RequestVote reaches them and they grant it, so S5 wins term 3 with S3
    // and S4.
    sim.start_again(NodeId(3)).unwrap();
    sim.start_again(NodeId(4)).unwrap();
    until(&mut sim, 1000, "S5 leads in term 3", |s| {
        s.status(NodeId(5))
            .is_some_and(|st| st.role == Role::Leader && st.term == Term(3))
    });

    // Block every link out of S5 before its no-op 2:3 is sent: the no-op's
    // broadcast would otherwise reach S1 and S2 while S5 is still up, and a
    // cut taken later cannot take back an in-flight message.
    sim.cut(NodeId(5), NodeId(3));
    sim.cut(NodeId(5), NodeId(4));
    sim.cut(NodeId(5), NodeId(1));
    sim.cut(NodeId(5), NodeId(2));

    // S5 persists its no-op 2:3 locally before it crashes.
    until(&mut sim, 100, "S5 persists its no-op 2:3", |s| {
        s.status(NodeId(5))
            .is_some_and(|st| st.persisted >= LogIndex(2))
    });
    sim.crash(NodeId(5), true, 0);
    // S3 and S4 are crashed with S5. While S3 sat alone it kept campaigning and
    // would restart step c with an inflated term that refuses S1's term 4. S4 is
    // down so that S1's term 4 is won with S2 and S3 only and the table keeps
    // S4 at 1:1.
    sim.crash(NodeId(3), true, 0);
    sim.crash(NodeId(4), true, 0);

    assert_log_entries(&sim, NodeId(1), &[(1, 1), (2, 2)]);
    assert_log_entries(&sim, NodeId(2), &[(1, 1), (2, 2)]);
    assert_log_entries(&sim, NodeId(3), &[(1, 1)]);
    assert_log_entries(&sim, NodeId(4), &[(1, 1)]);
    assert_log_entries(&sim, NodeId(5), &[(1, 1), (2, 3)]);

    // === Step c: S1 restarts, wins term 4 with S2 and S3, appends its no-op 3:4.
    // Messages to a down node are lost, so S1 must campaign term 4 with S2 and
    // S3 already up, and it must be the first to campaign in term 4: once S2 or
    // S3 has voted for itself in that term it refuses S1. S1 restarts at hard
    // term 2, so it campaigns term 3 first; S3, hard term 3, refuses it at once,
    // S2 is down, and S1's term-3 attempt dies on its own timer. When S1
    // re-campaigns in term 4, bring S2 and S3 up in the very next step: their
    // fresh timers are at least 8 ticks, so S1's term-4 RequestVote reaches
    // them first, and both grant it on the spot (S1's log ends at 4, theirs
    // at term 2). S1 leads term 4 before either of them can campaign.
    sim.heal();
    sim.start_again(NodeId(1)).unwrap();
    until(&mut sim, 200, "S1 campaigns in term 4", |s| {
        s.status(NodeId(1))
            .is_some_and(|st| st.role == Role::Candidate && st.term == Term(4))
    });

    // The design has the 3:4 batches to S2 and S3 lost ("The next one, with 3:4,
    // is lost ... The batch with 3:4 for S2 is lost as well, and S2 answers
    // the next heartbeat"). Our core retries a lost batch: an Accepted answer
    // in a later round clears the pending batch, so the next broadcast re-sends
    // it, roughly every 2 ticks. The script therefore drops every batch S1
    // sends to S2 or S3 that carries index 3: one-shot copies, armed now, while
    // S1 is still a candidate whose log ends at 2. Whatever step c does not
    // consume stays into step e, where it only delays 3:4; in step d S1 is
    // down and S5's batches don't match. Heartbeats (empty entries) and the
    // 2:2 batch are not dropped, so S2 and S3 keep answering them and never
    // campaign.
    for _ in 0..40 {
        sim.drop_next(|m: &Message| {
            m.from == NodeId(1)
                && m.to == NodeId(2)
                && matches!(&m.body, Body::AppendEntries { entries, .. } if entries.iter().any(|e| e.index == LogIndex(3)))
        });
        sim.drop_next(|m: &Message| {
            m.from == NodeId(1)
                && m.to == NodeId(3)
                && matches!(&m.body, Body::AppendEntries { entries, .. } if entries.iter().any(|e| e.index == LogIndex(3)))
        });
    }

    sim.start_again(NodeId(2)).unwrap();
    sim.start_again(NodeId(3)).unwrap();
    until(&mut sim, 200, "S1 leads in term 4", |s| {
        s.status(NodeId(1))
            .is_some_and(|st| st.role == Role::Leader && st.term == Term(4))
    });

    // S1's first message to S3 starts at index 3 and is dropped; when it backs
    // off, the 2:2 batch is accepted. S2 answers the heartbeats and confirms
    // 2:2; its 3:4 batches are dropped.
    // S1 has to know that both store 2:2. Before their answers arrive, its commit index is 1
    // with and without R4, and the assertion below would prove nothing.
    until(&mut sim, 500, "S1 knows that 2:2 is on S2 and S3", |s| {
        [2, 3]
            .iter()
            .all(|&n| matched(s, NodeId(1), NodeId(n)) == Some(LogIndex(2)))
    });

    assert_log_entries(&sim, NodeId(1), &[(1, 1), (2, 2), (3, 4)]);
    assert_log_entries(&sim, NodeId(2), &[(1, 1), (2, 2)]);
    assert_log_entries(&sim, NodeId(3), &[(1, 1), (2, 2)]);
    assert_log_entries(&sim, NodeId(4), &[(1, 1)]);
    assert_log_entries(&sim, NodeId(5), &[(1, 1), (2, 3)]);

    // 2:2 is on a majority (S1, S2, S3), but entry 2 is from term 2 and the
    // leader is in term 4: R4 keeps the commit index at 1.
    let s1 = sim.status(NodeId(1)).unwrap();
    assert_eq!(
        s1.commit,
        LogIndex(1),
        "at step c the commit index stays at 1: entry 2 is from term 2 and the leader is in term 4"
    );

    sim
}

/// Step d of §10.2: S1 crashes; S5 wins term 5 with S2, S3 and S4, and its
/// 2:3 replaces 2:2. No promise is broken, because 2:2 was never counted:
/// if the leader had committed it at c, it would be gone now.
#[test]
fn figure_8_step_d() {
    let mut sim = run_a_b_c(build_sim());

    // S1 crashes. S2 and S3 are crashed with it (S4 is already down): left
    // running, one of their fresh [8, 16) timers would campaign term 5 first
    // and steal the election from S5. S5 starts alone: it campaigns term 4,
    // gets no votes (every other node is down), and times out into term 5.
    // Only once S5 campaigns term 5 do S2, S3 and S4 start: S5's term-5
    // RequestVote is sent that very step, so it reaches them within a tick or
    // two, well before any of their timers can fire. They step up to term 5,
    // which clears their vote, and S5's log (ending 2:3) is up to date for
    // all three, so S5 wins term 5 with S2, S3 and S4, as the table has it.
    sim.crash(NodeId(1), true, 0);
    sim.crash(NodeId(2), true, 0);
    sim.crash(NodeId(3), true, 0);
    sim.start_again(NodeId(5)).unwrap();
    until(&mut sim, 200, "S5 campaigns in term 5", |s| {
        s.status(NodeId(5))
            .is_some_and(|st| st.role == Role::Candidate && st.term == Term(5))
    });
    sim.start_again(NodeId(2)).unwrap();
    sim.start_again(NodeId(3)).unwrap();
    sim.start_again(NodeId(4)).unwrap();
    until(&mut sim, 2000, "S5 leads in term 5", |s| {
        s.status(NodeId(5))
            .is_some_and(|st| st.role == Role::Leader && st.term == Term(5))
    });

    // The first batch to S2, S3 and S4 carries 2:3. It replaces 2:2 on S2 and S3.
    until(&mut sim, 200, "2:3 is on S2, S3 and S4", |s| {
        [2, 3, 4]
            .iter()
            .all(|&n| log_of(s, NodeId(n)).get(1) == Some(&(2, 3)))
    });
    assert_log_entries(&sim, NodeId(1), &[(1, 1), (2, 2), (3, 4)]);

    // 3:5 follows and commits 2:3 with it. No property broke.
    until(&mut sim, 200, "S5 commits 3:5", |s| {
        s.status(NodeId(5))
            .is_some_and(|st| st.commit == LogIndex(3))
    });
    until(&mut sim, 200, "3:5 is on S2, S3 and S4", |s| {
        [2, 3, 4]
            .iter()
            .all(|&n| log_of(s, NodeId(n)) == [(1, 1), (2, 3), (3, 5)])
    });
    // Nothing breaks afterwards either.
    sim.run_until(sim.now() + 500 * TICK, |_| false).unwrap();
    for node in [2, 3, 4, 5] {
        assert_log_entries(&sim, NodeId(node), &[(1, 1), (2, 3), (3, 5)]);
    }
    let s5 = sim.status(NodeId(5)).unwrap();
    assert_eq!(
        s5.commit,
        LogIndex(3),
        "3:5 is from term 5, the leader's current term"
    );
}

/// Step e of §10.2, in place of d: 3:4 reaches S2 and S3, the commit index
/// becomes 3, which commits 2:2 without a client waiting for it (R5). S5 can't
/// win any more: S1, S2 and S3 end with term 4 and refuse it.
#[test]
fn figure_8_step_e() {
    let mut sim = run_a_b_c(build_sim());

    // S1 does not crash; the later heartbeats carry 3:4 to S2 and S3.
    until(&mut sim, 500, "3:4 is persisted on S2 and S3", |s| {
        [2, 3].iter().all(|&n| {
            s.status(NodeId(n))
                .is_some_and(|st| st.persisted >= LogIndex(3))
        })
    });

    assert_log_entries(&sim, NodeId(1), &[(1, 1), (2, 2), (3, 4)]);
    assert_log_entries(&sim, NodeId(2), &[(1, 1), (2, 2), (3, 4)]);
    assert_log_entries(&sim, NodeId(3), &[(1, 1), (2, 2), (3, 4)]);
    assert_log_entries(&sim, NodeId(4), &[(1, 1)]);
    assert_log_entries(&sim, NodeId(5), &[(1, 1), (2, 3)]);

    // S1 learns of the Accepted answers only in a step after 3:4 landed on
    // S2 and S3, so wait for its commit index to catch up before checking.
    until(&mut sim, 500, "S1 commits 3", |s| {
        s.status(NodeId(1))
            .is_some_and(|st| st.commit >= LogIndex(3))
    });

    // N is 3, and entry 3 is from term 4, the leader's current term.
    let s1 = sim.status(NodeId(1)).unwrap();
    assert_eq!(
        s1.commit,
        LogIndex(3),
        "at step e the commit index becomes 3, which commits 2:2 as well"
    );

    // S5 can't win any more: S4 stays down, so S5's highest vote total is S5
    // and two of S1, S2, S3; and S1, S2 and S3 end at term 4 (3:4), up to
    // date against S5's stale 2:3, so they refuse its prevotes and its votes.
    // Its prevotes never step the cluster up (term 4 is not higher than 4),
    // S1 keeps leading, and the committed 3:4 survives on the three logs.
    sim.start_again(NodeId(5)).unwrap();
    let mut leader = sim.leader();
    for _ in 0..100 {
        sim.run_until(sim.now() + 20 * TICK, |_| false).unwrap();
        leader = sim.leader();
        assert_ne!(
            leader,
            Some(NodeId(5)),
            "S5 never leads: S1, S2 and S3 end at term 4 and refuse it"
        );
    }
    assert_eq!(
        leader,
        Some(NodeId(1)),
        "S1 keeps leading term 4 while S5's prevotes are refused"
    );
    assert_log_entries(&sim, NodeId(1), &[(1, 1), (2, 2), (3, 4)]);
    assert_log_entries(&sim, NodeId(2), &[(1, 1), (2, 2), (3, 4)]);
    assert_log_entries(&sim, NodeId(3), &[(1, 1), (2, 2), (3, 4)]);
    // S5, back up with its stale 2:3, reconciles with S1: its entry 2
    // (term 3) conflicts with 2:2 (term 2), so it is replaced together with
    // 3:4.
    assert_log_entries(&sim, NodeId(5), &[(1, 1), (2, 2), (3, 4)]);
}

/// R5: three nodes start with an entry of term 1 that nobody has committed. The new leader
/// commits it with its own no-op, without a client, within this many ticks.
#[test]
fn a_new_leader_commits_an_old_entry_without_a_client() {
    const LIMIT: u64 = 10;
    let old = || {
        let hard_state = HardState {
            term: Term(1),
            vote: None,
        };
        let entry = Entry {
            index: LogIndex(1),
            term: Term(1),
            payload: Payload::Command(vec![7]),
        };
        let body = Stored::Entries(vec![entry]);
        let mut log = MemLog::default();
        log.write(Record { hard_state, body }).unwrap();
        log.sync().unwrap();
        log
    };
    let logs = vec![old(), old(), old()];
    let mut sim = Sim::with_logs(SEED, Settings::script(3), logs).unwrap();
    until(&mut sim, 100, "a leader", |s| s.leader().is_some());
    let leader = sim.leader().unwrap();
    assert_eq!(sim.status(leader).unwrap().commit, LogIndex(0));
    until(&mut sim, LIMIT, "the old entry is committed", |s| {
        s.status(leader).is_some_and(|st| st.commit >= LogIndex(1))
    });
    let committed = sim.record().committed_entry(LogIndex(1)).unwrap();
    assert_eq!(committed.entry.term, Term(1));
    assert!(committed.by_term > Term(1));
}

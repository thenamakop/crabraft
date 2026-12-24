# ADR 0007: Serve linearizable reads with ReadIndex, not leases

- Status: Accepted
- Date: 2026-12-24 (proposed on 2026-12-21)
- Deciders: Maulik Gupta

## Context

A leader that has been partitioned away may not know it has been replaced; serving reads from its local state can return stale data. Ongaro's dissertation (chapter 6) describes three options: reads through the log, ReadIndex (confirm leadership with a heartbeat round, then serve after applying up to the recorded commit index), and leader leases (which depend on bounded clock drift).

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Reads through the log | Simplest correct option | Every read costs a log entry and disk sync |
| ReadIndex | Linearizable without log writes; no clock assumptions | One heartbeat round per read (batched) |
| Leader leases | Fastest reads | Correctness depends on clock drift bounds; hard to test honestly |

## Decision

ReadIndex, with reads batched behind one heartbeat round. The read index is the higher of two values: the commit index, and the index of the no-op that the leader appended at the start of its term. Only a round that started after the read arrived confirms it ([Raft core design](../designs/raft-core.md), section 12).

This differs from the dissertation in one point. There, the leader first waits until its no-op is committed, then notes its commit index, then starts a round. Here the index of the no-op is a lower bound, and the round starts at once. That needs no second list of waiting reads.

Reads never go through the log, except in a benchmark that measures the cost. Leases are out of scope for v0.1.0.

## Consequences

A scripted test must show that a deposed leader can't serve a stale read, and a mutant that serves local reads must be caught. The core doesn't limit the number of waiting reads, so the server does.

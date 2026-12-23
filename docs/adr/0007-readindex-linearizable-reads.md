# ADR 0007: Serve linearizable reads with ReadIndex, not leases

- Status: Proposed (resolve in Phase 1)
- Date: 2026-12-21
- Deciders: Maulik Gupta

## Context

A leader that has been partitioned away may not know it has been replaced; serving reads from its local state can return stale data. Ongaro's dissertation (chapter 6) describes three options: reads through the log, ReadIndex (confirm leadership with a heartbeat round, then serve after applying up to the recorded commit index), and leader leases (which depend on bounded clock drift).

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Reads through the log | Simplest correct option | Every read costs a log entry and disk sync |
| ReadIndex | Linearizable without log writes; no clock assumptions | One heartbeat round per read (batched) |
| Leader leases | Fastest reads | Correctness depends on clock drift bounds; hard to test honestly |

## Decision (proposed)

ReadIndex, with reads batched behind one heartbeat round. Log reads stay available as a fallback option for debugging. Leases are out of scope for v0.1.0.

## Consequences

A scripted test must show that a deposed leader cannot serve a stale read, and a mutant that serves local reads must be caught.

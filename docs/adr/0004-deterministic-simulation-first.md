# ADR 0004: Make deterministic simulation the primary test strategy

- Status: Proposed (resolve in Phase 1)
- Date: 2026-12-21
- Deciders: Maulik Gupta

## Context

Raft bugs appear under rare interleavings of crashes and partitions. Real-network tests find them by luck and can't replay them. FoundationDB and TigerBeetle made deterministic simulation the backbone of their testing: one seed reproduces one exact execution, including all faults.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Deterministic in-process simulator driving N sans-IO cores | Replayable seeds; thousands of runs per minute; full fault control | Doesn't test the real runtime and transport |
| Real processes plus fault injection only | Tests the real thing | Slow, non-reproducible |
| turmoil only | Real async code under simulated network | Less control over storage faults and scheduling of the core |

## Decision (proposed)

Simulation first, for the core and storage fault model. turmoil for the runtime and transport code. Real-process chaos and Maelstrom as end-to-end checks.

## Consequences

Strict determinism rules for `crabraft-core` and `crabraft-sim` (no wall clock, no threads, no hash-order output); trace-hash tests on Windows and Linux; every failing seed prints a replay command.

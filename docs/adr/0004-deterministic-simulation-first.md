# ADR 0004: Make deterministic simulation the primary test strategy

- Status: Accepted
- Date: 2026-12-24 (proposed on 2026-12-21)
- Deciders: Maulik Gupta

## Context

Raft bugs appear under rare interleavings of crashes and partitions. Real-network tests find them by luck and can't replay them. FoundationDB and TigerBeetle made deterministic simulation the backbone of their testing: one seed reproduces one exact execution, including all faults.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Deterministic in-process simulator driving N sans-IO cores | Replayable seeds; thousands of runs per minute; full fault control | Doesn't test the real runtime and transport |
| Real processes plus fault injection only | Tests the real thing | Slow, non-reproducible |
| turmoil only | Real async code under simulated network | Less control over storage faults and scheduling of the core |

## Decision

Simulation first, for the core, the storage, the state machine and the loop that connects them. turmoil for the runtime and transport code. Real-process chaos and Maelstrom as end-to-end checks.

Three choices belong to this decision ([simulation design](../designs/simulation-and-checking.md)):

- **One log implementation** on a small set of file operations. Real files and a simulated disk both provide these operations, so simulated crashes run the real format, rollover and recovery (section 7).
- **Randomness is looked up, not drawn in order.** Each choice has its own place in a random stream. Removing one event leaves the choices for all others as they were, which makes it possible to shrink a failure (section 4.3).
- **A fixed number of seeds in CI,** not a time limit. A slower machine must not test less without telling anyone (section 14.1).

## Consequences

Strict determinism rules for `crabraft-core`, `crabraft-node` and `crabraft-sim` (no wall clock, no threads, no hash-order output); trace-hash tests on Windows and Linux; every failing seed prints a replay command.

A failure is kept as a minimized schedule with a condition that its run must reach, not as a seed. After the next change of the code, the same seed can lead to another run and would test nothing.

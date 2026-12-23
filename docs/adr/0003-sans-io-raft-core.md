# ADR 0003: Write the Raft core as a sans-IO state machine

- Status: Proposed (resolve in Phase 1)
- Date: 2026-12-21
- Deciders: Maulik Gupta

## Context

Deterministic simulation requires full control over time, message delivery, crashes and randomness. If the core owns timers, sockets or files, the simulator cannot control them. etcd's raft library and TiKV's raft-rs both expose a "Ready" style interface: the caller feeds inputs and performs the outputs.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Sans-IO core with `tick` / `step` / `propose` / `read_index` and a `Ready` output | Deterministic; testable without mocks; the same core runs in the simulator, the server and the Maelstrom adapter | The caller must follow the persistence-ordering contract exactly |
| Async core built on tokio | Natural to write | Hard to make deterministic; tests depend on timing |
| Use an existing crate (openraft, raft-rs) | Mature | Defeats the learning goal; correctness work becomes integration work |

## Decision (proposed)

A sans-IO core. Randomness comes from an injected seeded RNG; time is ticks; all effects are returned in `Ready`; the runtime calls `advance()` after performing them.

## Consequences

The persistence-ordering contract (PLAN 4.3) becomes a first-class, simulator-enforced rule. Runtime code stays thin.

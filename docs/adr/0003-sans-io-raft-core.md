# ADR 0003: Write the Raft core as a sans-IO state machine

- Status: Accepted
- Date: 2026-12-24 (proposed on 2026-12-21)
- Deciders: Maulik Gupta

## Context

Deterministic simulation requires full control over time, message delivery, crashes and randomness. If the core owns timers, sockets or files, the simulator cannot control them. etcd's raft library and TiKV's raft-rs both expose a "Ready" style interface: the caller feeds inputs and performs the outputs.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Sans-IO core with `tick` / `step` / `propose` / `read_index` / `compact` and a `Ready` output | Deterministic; testable without mocks; the same core runs in the simulator, the server and the Maelstrom adapter | The caller must follow the persistence-ordering contract exactly |
| Async core built on tokio | Natural to write | Hard to make deterministic; tests depend on timing |
| Use an existing crate (openraft, raft-rs) | Mature | Defeats the learning goal; correctness work becomes integration work |

## Decision

A sans-IO core with the inputs `tick`, `step`, `propose`, `read_index` and `compact`. Randomness comes from an injected seed, and time is ticks. The core returns all effects in one `Ready` at a time. The caller performs them in a fixed order and then calls `advance()` ([Raft core design](../designs/raft-core.md), section 7).

`Ready` contains no events for traces. The caller sees every input and output and can read the state.

## Consequences

The persistence-ordering contract (PLAN 4.3) becomes a first-class rule that the simulator checks. It exists once in the code, in `crabraft-node`, so runtime code stays thin.

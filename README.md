# crabraft

**A Raft key-value store you can break on purpose.** crabraft replicates a key-value store across 3 or 5 nodes with the Raft consensus algorithm, written in Rust. Its main feature is the testing: a deterministic simulator throws partitions, crashes and message chaos at the cluster, and a linearizability checker searches every run for an answer that clients should never have seen.

> Status: **pre-alpha, in active development.** This README describes the planned v0.1.0; the [plan](docs/PLAN.md) has the full design and roadmap.

## Why this exists

Consensus code is famous for bugs that only appear under one unlucky interleaving of crashes and network splits. Reading the Raft paper is easy; getting every rule right is not. crabraft treats correctness as something to demonstrate, not assume:

- the consensus core is **sans-IO**: a pure state machine with no clock, network or disk, so a simulator can drive it deterministically from a seed;
- every simulated run checks Raft's safety properties after every step, and checks the clients' history for **linearizability**;
- a **mutation campaign** injects known Raft bugs on purpose and records which test catches each one and how fast;
- the real server is then checked from outside with **Jepsen's Maelstrom** under network partitions.

## Planned features (v0.1.0)

| Area | What |
| --- | --- |
| Consensus | Leader election, log replication, commitment with the current-term rule, PreVote and CheckQuorum, crash recovery |
| Storage | Write-ahead log segments with CRC32C framing, torn-write recovery, snapshots and log compaction |
| Client semantics | `put`, `get`, `append`, `cas`; exactly-once retries through client sessions; linearizable reads with ReadIndex |
| Testing | Deterministic simulator, fault schedules (partitions, drops, duplicates, reordering, crashes with unsynced-write loss, storage errors, pauses, clock skew), safety properties checked after every step, Wing–Gong linearizability checker, minimized schedules for failures, mutation campaign |
| Runtime | tokio server, framed TCP transport, `crabctl` CLI, local cluster and chaos scripts |
| External validation | Jepsen Maelstrom `lin-kv` with partitions; turmoil tests for the runtime |
| Insight | Trace visualizer: per-node roles and terms over time, messages, partitions |

## Architecture

```
  crabraft-server                          crabraft-sim
  clients, TCP, real files, real time      clients, network, disk and time are
                 │                         simulated; faults come from a seed
                 │                                       │
                 └───────────────────┬───────────────────┘
                                     ▼
 ┌─ crabraft-node: the same loop for both ──────────────────────────────┐
 │                                                                      │
 │  input ─► crabraft-core ─► Ready ─► store ─► send ─► apply ─► answer │
 │           (sans-IO Raft)              │                │             │
 │                               crabraft-storage    crabraft-kv        │
 └──────────────────────────────────────────────────────────────────────┘

 crabraft-check: linearizability of recorded client histories (simulated or real)
```

## Planned usage

```sh
# start a local 3-node cluster
./scripts/cluster.sh start 3        # or: .\scripts\cluster.ps1 start 3

crabctl put greeting hello
crabctl get greeting
crabctl status

# run the simulation sweep and replay a failing seed
cargo nextest run -p crabraft-sim
CRAB_SEED=4821 cargo nextest run -p crabraft-sim sweep_1
```

## Roadmap

| Phase | Deliverable |
| --- | --- |
| 0 | Cargo workspace, toolchain, CI, lints, cargo-deny |
| 1 | Reviewed designs: Raft core and simulation/checking |
| 2 | Leader election and the deterministic simulator |
| 3 | Log replication, commitment and all five Raft safety properties |
| 4 | Durable storage and crash recovery |
| 5 | KV state machine, exactly-once sessions, ReadIndex reads |
| 6 | Full fault model, linearizability checker, mutation campaign |
| 7 | Real runtime, CLI, process chaos, Maelstrom |
| 8 | Snapshots, compaction, benchmarks |
| 9 | Visualizer, write-up, v0.1.0 release candidate |

Out of scope for v0.1.0: cluster membership changes, multi-Raft sharding, production hardening.

## Design documents

- [Project plan](docs/PLAN.md)
- [Raft core, persistence contract, storage and recovery](docs/designs/raft-core.md)
- [Simulation, checking and mutants](docs/designs/simulation-and-checking.md)
- [Architecture decision records](docs/adr/)
- [Glossary](docs/GLOSSARY.md)

## License

[MIT](LICENSE) © 2026 Maulik Gupta

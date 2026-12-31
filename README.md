# crabraft

**A Raft key-value store you can break on purpose.** crabraft replicates a key-value store across 3 or 5 nodes with the Raft consensus algorithm, written in Rust. Its main feature is the testing: a deterministic simulator throws partitions, crashes and message chaos at the cluster, and a linearizability checker searches every run for an answer that clients should never have seen.

> Status: **pre-alpha, in active development.** This README describes the planned v0.1.0; the [plan](docs/PLAN.md) has the full design and roadmap. What holds today for crashes and power failures is under [Durability](#durability).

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

## Durability

This section describes what is built today: the log, its recovery and the creation of a node, in `crabraft-storage`. There is no server yet. The full list is in [section 13.10 of the Raft design](docs/designs/raft-core.md#1310-documented-limits).

**Simulated.** Crashes, power failures and storage errors happen on a simulated disk. A killed process keeps what it wrote. A power failure can keep, lose or mix what wasn't synced, and a new file can show zeros where data was lost. Recovery is also designed for old blocks there, but the simulated disk doesn't produce them yet.

Creating a node, recovery and the single file operations also run on real files in tests. Appending to the log and starting a new segment run only on the simulated disk. No test cuts the power, and no test kills a process while it writes. The test that kills the real program comes with that program, in Phase 7. Until then, what a killed process leaves behind is only simulated. The one test that kills a real process checks only that the lock on the folder is freed.

**Assumed.** A sync that reports success has made the data durable, and on Linux a folder sync has done the same for file names. A power failure during a write doesn't damage other bytes, not even in the same sector. Network file systems aren't covered, and neither is ext4 with `data=journal`.

**Not guaranteed on Windows.** The content of records is synced, but folder entries have no documented guarantee, so a power failure can lose whole files, or the node's whole folder. A missing folder or lock file, or a missing segment that the log needs, is detected, and the node refuses to start. A node that was in use can then look like one whose creation never finished, so never create a node again if its creation ever reported success. What happens after a failed `FlushFileBuffers` is unknown.

**Not detected by recovery.** In these cases a node starts, although it may have forgotten a promise or may break one:

- Its last records are damaged or gone, and nothing valid follows them. Recovery takes this for a write that didn't finish and cuts it, even if it had been synced.
- An older copy of its folder was put back.
- Another machine runs the same node id with its own folder.
- It was created again after its files were lost.
- The disk, or a layer above it, reported a sync that it didn't do, or skipped a write of unchanged bytes or a new length equal to the old one.

Some mistakes at creation aren't detected either: nodes created with different member lists, two clusters with the same cluster id and members, and creating again without deleting the folder after the create command said that it couldn't make the folder durable. After the last one, a later power failure can lose what the node had promised.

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

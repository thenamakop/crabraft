# crabraft: project plan

Version 1.0 · 21 December 2026 · Owner: Maulik Gupta

The engineering plan for crabraft v0.1.0: goals, architecture, the correctness argument, the test strategy, measurements and the order of work. Larger decisions are recorded as [ADRs](adr/); the two core designs are reviewed in Phase 1 and stored in `docs/designs/`.

---

## 1. Problem and motivation

Raft (Ongaro and Ousterhout, 2014) is the consensus algorithm behind etcd, Consul, CockroachDB and TiKV. The paper's Figure 2 fits on one page, but implementations keep shipping subtle bugs: committing entries from an old term, granting a vote before it is durable, serving stale reads from a deposed leader, applying a retried command twice. These bugs appear only under specific interleavings of partitions and crashes, so ordinary tests rarely see them.

crabraft's purpose is to implement Raft **and demonstrate its correctness under failure**, in a way a reviewer can reproduce:

- a deterministic simulator in which one seed reproduces one exact history;
- safety invariants checked after every simulated event;
- a linearizability checker over client histories;
- a mutation campaign that measures whether the tests catch known bugs;
- an external check with Jepsen Maelstrom.

## 2. Goals and non-goals

### Goals (v0.1.0)

| ID | Goal | Evidence |
| --- | --- | --- |
| G1 | A correct Raft core: election, replication, commitment, persistence | Five invariants checked after every event across seed sweeps |
| G2 | A linearizable KV API with exactly-once retries | Checker verdicts on simulated and real histories; scripted duplicate and stale-read tests |
| G3 | Durable storage that survives a crash at any write point | Crash-point tests; torn-write tests |
| G4 | Deterministic simulation with a rich fault model | Identical trace hashes across runs and operating systems |
| G5 | Tests that catch real bugs | Mutation campaign: 7 injected bugs, detector and seeds-to-detection for each |
| G6 | A real, runnable cluster | Local 3/5-node cluster, `crabctl` CLI, process-level chaos with checked histories |
| G7 | External validation | Maelstrom `lin-kv` with a partition nemesis |
| G8 | Honest performance numbers | `docs/BENCHMARKS.md` with method, hardware and raw data |
| G9 | Understandable behaviour | Trace visualizer; write-up |

### Non-goals (v0.1.0)

- Cluster membership changes (joint consensus or single-server changes).
- Multi-Raft sharding, transactions across keys.
- Leader leases (reads use ReadIndex, which needs no clock assumptions).
- Production concerns: authentication, TLS, metrics endpoints, rolling upgrades.
- Publishing crates to crates.io.

## 3. Correctness criteria

### 3.1 Raft safety properties (checked after every simulated event)

| Property | Statement (to be written as predicates in the design) |
| --- | --- |
| Election Safety | At most one leader can be elected in a given term |
| Leader Append-Only | A leader never overwrites or deletes entries in its log; it only appends |
| Log Matching | If two logs contain an entry with the same index and term, the logs are identical in all entries up through that index |
| Leader Completeness | If an entry is committed in a term, it is present in the logs of the leaders of all higher terms |
| State Machine Safety | If a server has applied an entry at an index, no other server ever applies a different entry at that index |

Plus implementation invariants: commit index never decreases on a node; applied index ≤ commit index; the persistence-ordering contract (section 4.3) is never violated.

### 3.2 Linearizability

Every completed operation appears to take effect atomically at some point between its invocation and its response, consistent with a single sequential KV. Operations whose outcome is unknown (timed out, connection lost) may or may not have taken effect, and the checker must allow both. A checker run that exceeds its search budget reports **Unknown**, never a pass.

## 4. Architecture

### 4.1 Crates

| Crate | Role | Depends on |
| --- | --- | --- |
| `crabraft-core` | Sans-IO Raft: `tick`, `step`, `propose`, `read_index`, `Ready` | nothing async, no I/O |
| `crabraft-kv` | Commands, state machine, client sessions | core types |
| `crabraft-storage` | `Storage` trait; `FileStorage` (WAL, hard state, snapshots); `MemStorage` with a fault model | core types |
| `crabraft-sim` | Simulator, nemesis, workloads, invariants, traces, minimizer | core, kv, storage (mem), check |
| `crabraft-check` | Histories, sequential KV model, linearizability checker | none of the above |
| `crabraft-server` | tokio runtime, transport, config, server binary | core, kv, storage |
| `crabraft-client` | Client library, `crabctl` CLI | kv types |
| `crabraft-maelstrom` | Maelstrom protocol adapter | core, kv |

### 4.2 Sans-IO core

The core is a deterministic state machine. Inputs: `tick()` (virtual time advances one unit), `step(message)`, `propose(command)`, `read_index(request)`. Output: a `Ready` value listing hard state and entries to persist, messages to send, committed entries to apply, snapshots, and read requests that became safe to serve. The runtime (or the simulator) performs the I/O and calls `advance()`. This is the pattern used by etcd's raft library and TiKV's raft-rs, and it is what makes deterministic simulation possible. See [ADR 0003](adr/0003-sans-io-raft-core.md).

### 4.3 Persistence-ordering contract

For every `Ready`, the runtime must, in order:

1. write hard state (term, vote, commit) and new log entries;
2. sync them to stable storage;
3. only then send the messages in that `Ready` (a vote or an `AppendEntries` success acknowledges durable state);
4. apply committed entries in index order;
5. call `advance()`.

The simulator enforces this contract and reports any outbound message that acknowledges unsynced state.

### 4.4 Client semantics

- Commands: `Put`, `Get`, `Append`, `Cas`.
- **Sessions**: each client has an id and increasing sequence numbers; the state machine stores the last applied sequence and response per client, so retries are answered without being applied twice (Ongaro's dissertation, chapter 6). Session expiry is deterministic (based on log index), never wall clock.
- **Reads** through ReadIndex: the leader records its commit index, confirms leadership with a heartbeat round acknowledged by a majority in its current term, waits until it has applied that index, then answers. A new leader serves reads only after its no-op entry commits. See [ADR 0007](adr/0007-readindex-linearizable-reads.md).

### 4.5 Storage

- WAL segments of framed records `[length u32][crc32c u32][payload]`, rolled over at a fixed size.
- Hard state in its own file, replaced atomically (write temp, sync, rename).
- Recovery scans segments, validates checksums, truncates a torn tail, and refuses corruption in the middle of the log.
- Windows note: directories can't be synced the way POSIX allows, and file-sync semantics differ; Phase 4 documents the durability actually achieved on each OS.
- `MemStorage` models written-versus-synced data so the simulator can lose unsynced writes on crash.

### 4.6 Transport and runtime

Length-delimited frames over TCP carrying versioned, serialized messages ([ADR 0006](adr/0006-tcp-framed-transport.md)); reconnect with backoff; a maximum frame size; decode errors close the connection. The server maps a tokio interval onto `tick()`, runs syncs off the async threads, and follows the contract in 4.3.

## 5. Test strategy

| Layer | What it proves | Where |
| --- | --- | --- |
| Unit and property tests | Local logic: log operations, codecs, session table | In-crate, proptest |
| Scripted scenarios | Known tricky cases, including the paper's Figure 8 | `crates/sim/tests` |
| Seed sweeps | Safety under random faults; thousands of seeds per CI run, more nightly | `crates/sim/tests` |
| Linearizability | Client-visible correctness of every simulated and real run | `crabraft-check` |
| Checker validation | The checker itself: hand-written histories and differential testing against brute force | `crabraft-check` tests |
| Crash-point tests | Recovery after a crash at every write and sync | `crabraft-storage` |
| Mutation campaign | The tests catch real bugs | Patches applied and reverted, results in the write-up |
| turmoil tests | Runtime and transport under deterministic network faults | `crabraft-server` tests |
| Process chaos | The real binary under kills and restarts, history checked | `scripts/chaos.*` |
| Maelstrom | External, independent linearizability check with partitions | Phase 7 |

### 5.1 Fault model (nemesis)

Network: random bipartitions, leader isolation, majority/minority splits, bridge partitions, message drop, duplication, reordering and delay spikes. Nodes: crash with loss of unsynced writes and an optionally torn last record, restart, pause (stops ticking), tick-rate skew. Schedules are generated from the seed.

### 5.2 Mutation campaign

| # | Injected bug | Expected detector |
| --- | --- | --- |
| 1 | Ignore the term check in RequestVote | Election Safety |
| 2 | Allow two votes in one term | Election Safety |
| 3 | Commit previous-term entries by counting replicas | Figure 8 test; Leader Completeness; checker |
| 4 | Skip conflict truncation in AppendEntries | Log Matching |
| 5 | Reply before persisting | Persistence contract; checker after crashes |
| 6 | Serve reads locally without ReadIndex | Stale-read test; checker |
| 7 | Drop session de-duplication | Duplicate-command test; checker |

Each row in the final table records the detector that fired, seeds to first detection and the size of the minimized failing scenario.

### 5.3 Flaky-test hygiene

nextest writes JUnit with retries off, so flakiness stays visible. flakehound, the companion project, analyzes these results in Phase 9.

## 6. Measurements

| Metric | Method |
| --- | --- |
| Ticks and wall time to first leader | Simulator, per cluster size, distribution over seeds |
| Seeds per second under full nemesis | Simulator sweep |
| Checker throughput and worst case | Fixed history corpus |
| WAL append throughput (sync per record, batched, none) | criterion and a dedicated benchmark |
| Recovery time for 1,000,000 entries, with and without snapshot | Benchmark |
| Client throughput and p50/p95/p99 latency (3 and 5 nodes; concurrency 1, 8, 64) | `crabctl bench` on localhost |
| Failover: client-observed unavailability after killing the leader | 20 trials, median and p90 |

Every number is reported with hardware (Intel Core i9-14900HX, 32 GB RAM), OS, power mode and versions, and only from runs that actually happened.

## 7. Phases

| Phase | Title | Main output | Estimate |
| --- | --- | --- | --- |
| 0 | Bootstrap | Workspace, toolchain pin, lints, nextest JUnit, cargo-deny, CI | 2–3 h |
| 1 | Design review | `raft-core.md`, `simulation-and-checking.md`, accepted ADRs, glossary | 3–5 h (interactive) |
| 2 | Election + simulator v0 | Deterministic elections across seeds | 2–3 days |
| 3 | Replication + commit | All five invariants; Figure 8 test | 3–4 days |
| 4 | Persistence | WAL, hard state, crash-point tests, ordering contract | 3–4 days |
| 5 | KV, sessions, reads | Exactly-once, ReadIndex, workloads | 2–3 days |
| 6 | Chaos + checker | Nemesis, validated checker, minimizer, mutation table | 4–6 days |
| 7 | Runtime + Maelstrom | Server, CLI, process chaos, turmoil, Maelstrom | 3–5 days |
| 8 | Snapshots + benchmarks | Compaction, `docs/BENCHMARKS.md` | 3–4 days |
| 9 | Visualizer + launch | Visualizer, write-up, release candidate | 3–4 days |

Total: about 7–9 weeks of part-time work, alongside flakehound.

## 8. Risks

| Risk | Mitigation |
| --- | --- |
| Subtle safety bugs | Invariants after every event, checker on every seed, mutation campaign, independent reviews of safety code |
| A wrong checker that passes everything | Hand-written histories, differential testing against brute force, mutants that must be caught |
| Non-determinism sneaking into the simulator | Determinism rules, trace hash tests on two operating systems |
| Windows durability semantics | Documented per OS; crash-point tests on both |
| Maelstrom tooling on Windows | Run inside WSL; documented fallback |
| Scope creep (membership changes, leases) | Explicit non-goals; roadmap entries instead |

## 9. Learning resources

- Raft paper (extended version): https://raft.github.io/raft.pdf, and the visualization at https://raft.github.io/
- Diego Ongaro's dissertation, *Consensus: Bridging Theory and Practice*: https://github.com/ongardie/dissertation
- etcd's Raft library (the `Ready` pattern): https://github.com/etcd-io/raft
- Porcupine, a fast linearizability checker, and its write-up: https://github.com/anishathalye/porcupine, https://anishathalye.com/testing-distributed-systems-for-linearizability/
- Jepsen Maelstrom: https://github.com/jepsen-io/maelstrom
- turmoil (deterministic simulation for tokio): https://github.com/tokio-rs/turmoil
- FoundationDB on simulation testing: https://apple.github.io/foundationdb/testing.html
- cargo-nextest JUnit output: https://nexte.st/book/junit

## 10. Definition of done for v0.1.0

- Goals G1–G9 met with evidence in phase reports.
- CI green on Ubuntu and Windows; nightly seed sweep green.
- Mutation table complete with all seven rows.
- `docs/BENCHMARKS.md` and `docs/WRITEUP.md` published with reproducible commands.
- Release checklist ready for the maintainer.

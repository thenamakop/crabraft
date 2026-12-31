# crabraft: project plan

Version 1.1 · 24 December 2026 · Owner: Maulik Gupta

The engineering plan for crabraft v0.1.0: goals, architecture, the correctness argument, the test strategy, measurements and the order of work. Larger decisions are recorded as [ADRs](adr/); the two reviewed designs are the [Raft core design](designs/raft-core.md) and the [simulation design](designs/simulation-and-checking.md). Where they are more precise than this plan, they count. The [glossary](GLOSSARY.md) explains the words.

---

## 1. Problem and motivation

Raft (Ongaro and Ousterhout, 2014) is the consensus algorithm behind etcd, Consul, CockroachDB and TiKV. The paper's Figure 2 fits on one page, but implementations keep shipping subtle bugs: committing entries from an old term, granting a vote before it is durable, serving stale reads from a deposed leader, applying a retried command twice. These bugs appear only under specific interleavings of partitions and crashes, so ordinary tests rarely see them.

crabraft's purpose is to implement Raft **and demonstrate its correctness under failure**, in a way a reviewer can reproduce:

- a deterministic simulator in which one seed reproduces one exact history;
- safety properties checked after every simulated step;
- a linearizability checker over client histories;
- a mutation campaign that measures whether the tests catch known bugs;
- an external check with Jepsen Maelstrom.

## 2. Goals and non-goals

### Goals (v0.1.0)

| ID | Goal | Evidence |
| --- | --- | --- |
| G1 | A correct Raft core: election, replication, commitment, persistence | Five safety properties checked after every step across seed sweeps |
| G2 | A linearizable KV API with exactly-once retries | Checker verdicts on simulated and real histories; scripted duplicate and stale-read tests |
| G3 | Durable storage: within the documented limits, after a crash at any file operation a node starts with all that it promised, or refuses to start | Crash-point and torn-write tests on a simulated disk; limits in the [Raft core design](designs/raft-core.md), section 13.10 |
| G4 | Deterministic simulation with a rich fault model | Identical trace hashes across runs and operating systems |
| G5 | Tests that catch real bugs | Mutation campaign: 29 injected bugs in the product and 25 in the test tools; detector and seeds-to-detection for each |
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

### 3.1 Raft safety properties (checked after every simulated step)

| Property | Statement |
| --- | --- |
| Election Safety | At most one leader can be elected in a given term |
| Leader Append-Only | A leader never overwrites or deletes entries in its log; it only appends |
| Log Matching | If two logs contain an entry with the same index and term, the logs are identical in all entries up through that index |
| Leader Completeness | If an entry is committed in a term, it is present in the logs of the leaders of all higher terms |
| State Machine Safety | If a server has applied an entry at an index, no other server ever applies a different entry at that index |

More properties cover the order of commit and apply, votes, sessions, stored state and the contract of section 4.3.

*Details:* [Raft core design](designs/raft-core.md), section 15, has all of them as predicates over the state of the nodes.

### 3.2 Linearizability

Every completed operation appears to take effect atomically at some point between its invocation and its response, consistent with a single sequential KV. Writes whose outcome is unknown (timed out, connection lost) may or may not have taken effect, and the checker must allow both. Reads without an answer say nothing and are left out. A checker run that exceeds its search budget reports **Unknown**, never a pass.

*Details:* [simulation design](designs/simulation-and-checking.md), sections 11 and 12.

## 4. Architecture

### 4.1 Crates

| Crate | Role | Depends on |
| --- | --- | --- |
| `crabraft-core` | Sans-IO Raft: `tick`, `step`, `propose`, `read_index`, `compact`, `Ready` | nothing async, no I/O |
| `crabraft-kv` | Commands, state machine, client sessions, the client's rules for repeats and results | core types |
| `crabraft-storage` | One log implementation on a small set of file operations; real files, and a simulated disk with a fault model | core types |
| `crabraft-node` | Order of work for a `Ready`, creation and start of a node, without I/O of its own | core, kv, storage |
| `crabraft-sim` | Simulator, fault schedules, workloads, properties, traces, minimizer | node, core, kv, storage, check |
| `crabraft-check` | Histories, sequential KV model, linearizability checker | none of the above |
| `crabraft-server` | tokio runtime, transport, config, server binary | node, core, kv, storage |
| `crabraft-client` | Client library, `crabctl` CLI | kv types |
| `crabraft-maelstrom` | Maelstrom protocol adapter | node, core, kv, storage |

### 4.2 Sans-IO core

The core is a deterministic state machine. Inputs: `tick()` (virtual time advances one unit), `step(message)`, `propose(command)`, `read_index(request)`, `compact(index)`. Output: one `Ready` at a time, listing term, vote and entries to persist, messages to send, committed entries to apply, snapshots, and read requests that became safe to serve. The caller, `crabraft-node`, performs the I/O and calls `advance()`. This is the pattern used by etcd's raft library and TiKV's raft-rs, and it is what makes deterministic simulation possible. See [ADR 0003](adr/0003-sans-io-raft-core.md).

*Details:* [Raft core design](designs/raft-core.md), sections 4 to 10.

### 4.3 Persistence-ordering contract

For every `Ready`, `crabraft-node` must, in order:

1. write the snapshot position, term, vote and new log entries (the commit index isn't stored);
2. sync them to stable storage;
3. only then send the messages in that `Ready` (a vote or an `AppendEntries` success acknowledges durable state);
4. apply committed entries in index order;
5. answer the clients;
6. call `advance()`.

The simulator checks this contract as the promises C1 to C5 and reports, for example, any outbound message that acknowledges unsynced state.

*Details:* [Raft core design](designs/raft-core.md), section 7.

### 4.4 Client semantics

- Commands: `Put`, `Append`, `Cas`. `Cas` can be refused in two ways: the key is missing, or the value didn't match. `Get` is a request, not a command, and never goes through the log.
- **Sessions**: each client has an id and increasing sequence numbers; the state machine stores the last applied sequence and response per client, so retries are answered without being applied twice (Ongaro's dissertation, chapter 6). Session expiry is deterministic (based on log index), never wall clock.
- **Reads** through ReadIndex: the leader notes the higher of its commit index and the index of its no-op, confirms leadership with a heartbeat round that starts after the read and is acknowledged by a majority in its current term, waits until it has applied that index, then answers. So a new leader answers reads only after its no-op is committed. See [ADR 0007](adr/0007-readindex-linearizable-reads.md).

*Details:* [Raft core design](designs/raft-core.md), sections 11 and 12.

### 4.5 Storage

- WAL segments of framed records, rolled over at a fixed size. Each record starts with 50 fixed bytes: length, CRC32C, segment id, position, sequence number, type, term and vote.
- Term and vote are part of every record. They have no file of their own ([ADR 0009](adr/0009-term-and-vote-in-the-log.md)).
- Recovery works in two steps: it reads and decides, and only then changes anything. It truncates a torn tail, refuses damage that valid records follow, and names the reason for every refusal. Damage that reaches the end of the log looks like a torn write and is cut ([ADR 0010](adr/0010-log-record-format-and-recovery.md)).
- Windows note: the content of records is synced, but folder entries have no documented guarantee, so a power failure can lose files; a lost segment that the log needs is detected.
- Power failures are only simulated, and they assume that a sync which reports success was done. A test that kills the real program comes in Phase 7. The Raft core design, section 13.10, says what may be claimed on each OS.
- A simulated disk tracks what was synced, so that a simulated power failure can lose, keep or mix the rest.

*Details:* [Raft core design](designs/raft-core.md), sections 13 and 14; [simulation design](designs/simulation-and-checking.md), section 7.

### 4.6 Transport and runtime

Length-delimited frames over TCP carrying versioned, serialized messages ([ADR 0006](adr/0006-tcp-framed-transport.md)); a handshake with node id and cluster fingerprint; reconnect with backoff; a maximum frame size; decode errors close the connection. A snapshot travels on a connection of its own. The server maps a tokio interval onto `tick()` and runs the loop of `crabraft-node`, with its syncs, on a thread of its own.

## 5. Test strategy

| Layer | What it checks | Where |
| --- | --- | --- |
| Unit and property tests | Local logic: log operations, codecs, session table | In-crate, proptest |
| Scripted scenarios | Known tricky cases, including the paper's Figure 8 | `crates/sim/tests` |
| Seed sweeps | Safety under random faults; a fixed, measured number of seeds per CI run, other seeds every night | `crates/sim/tests` |
| Linearizability | Client-visible correctness of every simulated and real run | `crabraft-check` |
| Checker validation | The checker itself: hand-written histories and differential testing against brute force | `crabraft-check` tests |
| Crash-point tests | Recovery after a crash at every file operation, on a simulated disk | `crabraft-storage` |
| Mutation campaign | The tests catch real bugs | Patches applied and reverted, results in the write-up |
| turmoil tests | Runtime and transport under deterministic network faults | `crabraft-server` tests |
| Process chaos | The real binary under kills and restarts, history checked | `scripts/chaos.*` |
| Maelstrom | External, independent linearizability check with partitions | Phase 7 |

### 5.1 Fault model

Network: random bipartitions, leader isolation, majority/minority splits, bridge partitions, message drop, duplication, reordering and delay spikes. Messages can also be held back and delivered much later. Nodes: killed process, power failure that loses, keeps or mixes unsynced writes, storage errors, slow disks, restart, pause, tick-rate skew. Schedules are generated from the seed.

*Details:* [simulation design](designs/simulation-and-checking.md), sections 5 to 8.

### 5.2 Mutation campaign

Known bugs are put into the code one at a time, and each must be caught by the detector that was named for it before. There are 29 mutants of the product ([Raft core design](designs/raft-core.md), section 17) and 25 of the test tools ([simulation design](designs/simulation-and-checking.md), section 16).

*Details:* [simulation design](designs/simulation-and-checking.md), section 16.2.

### 5.3 Flaky-test hygiene

nextest writes JUnit with retries off, so flakiness stays visible. flakeverdict, the companion project, collects these results from every CI run on `master` and from a nightly run of the same commit. Phase 9 analyzes the history. nextest runs every test in a process of its own, so a race between two tests of one program doesn't show there.

## 6. Measurements

| Metric | Method |
| --- | --- |
| Ticks and wall time to first leader | Simulator, per cluster size, distribution over seeds |
| Seeds per second under all faults | Simulator sweep |
| Checker throughput and worst case | Fixed history corpus |
| WAL append throughput (one sync per record, with one and with many entries in a record; without sync for comparison) | criterion and a dedicated benchmark |
| Recovery time for 1,000,000 entries, with and without snapshot | Benchmark |
| Client throughput and p50/p95/p99 latency (3 and 5 nodes; concurrency 1, 8, 64) | `crabctl bench` on localhost |
| Failover: client-observed unavailability after killing the leader | 20 trials, median and p90 |

Every number is reported with hardware (Intel Core i9-14900HX, 32 GB RAM), OS, power mode and versions, and only from runs that actually happened.

## 7. Phases

| Phase | Title | Main output | Estimate |
| --- | --- | --- | --- |
| 0 | Bootstrap | Workspace, toolchain pin, lints, nextest JUnit, cargo-deny, CI | 2–3 h |
| 1 | Design review | `raft-core.md`, `simulation-and-checking.md`, accepted ADRs, glossary | 3–5 h (interactive) |
| 2 | Election + simulator v0 | Deterministic elections across seeds, `crabraft-node`, nightly run | 2–3 days |
| 3 | Replication + commit | All five safety properties; Figure 8 test | 3–4 days |
| 4 | Persistence | WAL, recovery, crash-point tests, ordering contract | 3–4 days |
| 5 | KV, sessions, reads | Exactly-once, client rules, ReadIndex, workloads | 2–3 days |
| 6 | Chaos + checker | Full fault model, validated checker, minimizer, mutation table without the two snapshot mutants | 4–6 days |
| 7 | Runtime + Maelstrom | Server, CLI, process chaos, turmoil, Maelstrom | 3–5 days |
| 8 | Snapshots + benchmarks | Compaction, complete mutation table, `docs/BENCHMARKS.md` | 3–4 days |
| 9 | Visualizer + launch | Visualizer, write-up, release candidate | 3–4 days |

Total: about 7–9 weeks of part-time work, alongside flakeverdict.

## 8. Risks

| Risk | Mitigation |
| --- | --- |
| Subtle safety bugs | Properties checked after every step, checker on every seed, mutation campaign, independent reviews of safety code |
| A wrong checker that passes everything | Hand-written histories, differential testing against brute force, mutants that must be caught |
| Non-determinism sneaking into the simulator | Determinism rules, trace hash tests on two operating systems |
| Windows durability semantics | Limits documented per OS; a lost segment that the log needs is detected; power failures are only simulated |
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
- Mutation tables complete: 29 mutants of the product, 25 of the test tools.
- `docs/BENCHMARKS.md` and `docs/WRITEUP.md` published with reproducible commands.
- Release checklist ready for the maintainer.

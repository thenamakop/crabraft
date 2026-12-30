# Raft core, persistence contract, storage and recovery

- Author: Maulik Gupta
- Status: Accepted
- Date: 2026-12-24

This document defines how one crabraft node behaves: what the consensus core takes in and gives out, what must be on disk before a message leaves, and what a node may believe about its own files after a crash. Its companion, [`simulation-and-checking.md`](simulation-and-checking.md), defines how this behaviour is tested.

"Paper" means the extended Raft paper (Ongaro and Ousterhout, 2014). "Dissertation" means Ongaro's *Consensus: Bridging Theory and Practice* (2014). Sections 3 to 17 each end with their weakest point.

## 1. Overview

The core is Raft written as a state machine that never does anything by itself. It has no clock, network, disk or threads. The caller feeds it inputs and gets back one `Ready`, a list of work to do in a fixed order. The caller is one crate, `crabraft-node`, which the simulator, the server and the Maelstrom adapter share. So the code that is tested in simulation is the code that runs for real.

```text
             inputs                                     one Ready at a time
  tick ───────────┐                         ┌─► 1 write   snapshot, term, vote, entries
  step(message) ──┤      ┌────────────┐     ├─► 2 sync    (stop the node if this fails)
  propose(bytes) ─┼────► │ core::Node │ ────┼─► 3 send    messages
  read_index(id) ─┤      └────────────┘     ├─► 4 apply   snapshot, then committed entries
  compact(index) ─┘            ▲            ├─► 5 answer  applied writes, safe reads
                               └────────────┴── 6 advance
```

## 2. The problem

Raft's rules fit on one page, but implementations still commit entries from old terms, vote before the vote is stored, or serve reads from a leader that has been replaced. Such bugs need one exact order of crashes and messages. Two things make them hard to find. One is hidden inputs (clocks, threads, sockets), so that a failure can't be repeated. The other is an unclear line between what the algorithm promises and what the disk keeps. This design removes the hidden inputs and writes that line down as a contract.

## 3. Goals and non-goals

Goals:

1. A core whose behaviour depends only on its inputs and a seed.
2. A fixed order of work for every `Ready`, precise enough for a program to check.
3. Election, replication and commitment by the paper's rules, with every deviation named and justified.
4. PreVote and CheckQuorum behind one switch. Safety must hold with the switch on, off and mixed.
5. Exactly-once writes through client sessions, and linearizable reads through ReadIndex.
6. A log format from which a node recovers after a crash at any write, or refuses to start and says why.
7. Every safety rule written as a condition that code can evaluate.

When simplicity and speed conflict, simplicity wins. `BENCHMARKS.md` reports what that costs.

Non-goals for v0.1.0: membership changes and replacing a lost node; leader leases; reads from followers; more than one open request per session; a leader that sends before its own sync (dissertation §10.2.1); repairing a damaged log; protection against forged messages or log contents; rolling upgrades.

**Weakest point.** Without membership changes, a node that refuses to start can't be replaced. A 3-node cluster then runs with two nodes and tolerates no further failure.

## 4. Types

| Type | Definition | Notes |
| --- | --- | --- |
| `NodeId` | `u64` newtype | Fixed when the node is created |
| `Term` | `u64` newtype | 0 before the first election |
| `LogIndex` | `u64` newtype | The first entry is 1. 0 means "before the log" |
| `Round` | `u64` newtype | Numbers a leader's broadcasts within its term, from 1 |
| `ReadId` | `u64` newtype | Chosen by the caller, returned unchanged |
| `Payload` | `Noop` or `Command(bytes)` | The core never looks inside a command. Registering a client session is also a command |
| `Entry` | `index`, `term`, `payload` | |
| `HardState` | `term`, `vote: Option<NodeId>` | The commit index is not part of it (section 5) |
| `SnapshotMeta` | `index`, `term` | The last entry that the snapshot covers |

No type that is sent or stored contains `usize`, a floating-point number or a map with random order. Index and term arithmetic is checked, never wrapping.

**Sizes.** These are format constants, not settings. Changing one is a format change.

| Constant | Value | Rule |
| --- | --- | --- |
| `MAX_COMMAND_BYTES` | 1 MiB | The encoded command, including key, value and session fields. `propose` refuses more |
| `MAX_RECORD_BYTES` | 4 MiB | One log record |
| `MAX_FRAME_BYTES` | 4 MiB | One network frame |
| `ENTRY_OVERHEAD` | 64 bytes | Upper bound for what an entry adds to its payload: index, term, kind and length |
| `ENVELOPE_OVERHEAD` | 1 KiB | Upper bound for everything in a record or frame that isn't an entry |
| `MAX_MEMBERS` | 9 | Gives the segment header a fixed length (section 13.2) |

**How entries are counted.** An entry counts as its payload length plus `ENTRY_OVERHEAD`, whatever its encoding needs. If only payloads counted, a batch of one-byte commands would be many times larger on the wire than its count, and could exceed a frame. The same count is used in two places:

- *A message* takes entries, in order, while their total is at most `max_batch_bytes` and their number is at most `max_batch_entries`.
- *A record* takes entries, in order, while their total is at most `record_bytes`, and always at least one. This decides when a `Ready` is split into several records.

**`record_bytes` is a setting of the storage,** like `segment_bytes`, and not part of the format. The server's default is also the largest allowed value, `MAX_RECORD_BYTES − ENVELOPE_OVERHEAD`. Tests use small values, so that a `Ready` with a few entries is split. It may change between two starts of a node, because recovery doesn't depend on it: it checks lengths only against `MAX_RECORD_BYTES`, and every part of a split `Ready` is a complete record that says all that recovery needs.

A compile-time check proves that one entry with a maximum command fits in a record and in a frame. A test encodes an entry and an envelope with the largest possible value in every field, and checks both overhead bounds. Without these rules, a leader could store an entry that it can never send, and replication would stop there for good.

**Configuration** of the core, checked when a node is built:

| Field | Meaning | Check |
| --- | --- | --- |
| `id`, `members` | This node, and all node ids, sorted | `id` is a member; no duplicates; at least one, at most `MAX_MEMBERS` |
| `election_ticks` | Minimum election timeout *E*. The random timeout is drawn from *E* to *2E − 1* | More than twice `heartbeat_ticks` |
| `heartbeat_ticks` | Time between a leader's broadcasts | At least 1 |
| `stability_checks` | The switch for PreVote and CheckQuorum. On in the server and in the Maelstrom adapter. Only tests can change it | Meant to be the same on every node |
| `max_batch_bytes` | Upper limit for the counted size of the entries in one message | At least `MAX_COMMAND_BYTES + ENTRY_OVERHEAD`; at most `MAX_FRAME_BYTES − ENVELOPE_OVERHEAD` |
| `max_batch_entries` | Upper limit for the number of entries in one message. The server's default is 1,024. Seed sweeps draw it from the seed, and the Figure 8 test sets it to 1 (section 10.2) | At least 1 |

A majority is `members / 2 + 1`, with integer division.

**The server's defaults.** All of them can be configured:

| Setting | Default | Reason |
| --- | --- | --- |
| Length of a tick | 100 ms | With the next two rows, an election begins 1 to 2 seconds after the last heartbeat. A sync of a few hundred milliseconds doesn't cause one |
| `heartbeat_ticks` | 1 | |
| `election_ticks` | 10 | |
| Snapshot of the own state machine | After 10,000 applied entries since the last snapshot, or 64 MiB of them, whichever comes first. They are counted as described above | The core keeps every entry since the last snapshot in memory (section 5). With a number alone, 10,000 entries of the largest size would need about 10 GB |

These values are chosen, not measured. Phase 8 measures the time without a leader and the time of a recovery, and corrects them.

**Randomness.** The core receives a seed when it is built, and owns a ChaCha generator and its own function for drawing an integer from a range. It uses randomness only for election timeouts. The caller gives a new seed after every restart: the simulator derives it from the run's seed and the event that caused the restart, and the server takes it from the operating system.

**Weakest point.** The sizes are chosen, not measured. The relations between them matter for correctness; the values only affect memory and throughput.

## 5. State

**On every node, stored:** the term, the vote in that term, and the log. The log is a snapshot position (`index` and `term`, both 0 at first) followed by entries without gaps.

**On every node, in memory:**

| Field | After a restart | Meaning |
| --- | --- | --- |
| `role` | follower | follower, pre-candidate, candidate or leader |
| `leader` | none | The leader of the current term, if known |
| `commit` | snapshot index | Highest index known to be committed |
| `applied` | snapshot index | Highest index that the caller has applied |
| `persisted` | last index | Everything up to here is synced on this node |
| `elapsed` | 0 | Ticks since the last reset. On a leader: since the last CheckQuorum check |
| `timeout` | random | The current election timeout |

The commit index is not stored. Raft rebuilds it after a restart (dissertation §3.8), so storing it would add a recovery check and no safety. After a restart it is the snapshot index until a leader reports a higher one.

`applied` must be as durable as the state machine itself, as the dissertation's errata point out. Our state machine lives in memory and is rebuilt from the snapshot and the log, so both start again together.

**How `persisted` moves.** It goes down at once and comes up late:

- When entries are replaced, it drops to the index just before the first replaced entry, in the same step that replaces them. If it is already lower, it stays.
- When an installed snapshot replaces the whole log, it drops to 0.
- It is raised only in `advance`, to the last index that the finished `Ready` covered.

If it stayed high after a replacement, the new entries would count as stored although the disk still holds the old ones. They would be missing from `Ready.entries`, and the node would acknowledge entries that it never wrote.

**The election timer.** `elapsed` grows by one per tick. These events set it to 0, and no others do:

| Event | Also |
| --- | --- |
| The node starts | `leader` is none, new random `timeout` |
| `AppendEntries` or `InstallSnapshot` from the leader of the current term | `leader` is the sender |
| A vote is newly cast for another node. Repeating a vote already given doesn't count | Only possible while `leader` is none (section 8.2) |
| A pre-vote or an election begins | `leader` is none, new random `timeout` |
| A pre-candidate, candidate or leader becomes a follower | New random `timeout` |
| A candidate becomes the leader, and every CheckQuorum check of a leader | A leader has no election timeout |

A higher term sets `leader` to none but doesn't reset a follower's timer. A refused vote doesn't reset it either, so a candidate that can't win can't hold back one that can.

**"Heard from a leader within *E* ticks"** is used by X1 and X3 (section 6.1) and means exactly: `leader` is set and `elapsed < E`. The table shows why this is enough. While `leader` is set, the last reset came from a message of that leader. After a restart, and after casting a vote, `elapsed` is 0 but `leader` is none, so the condition is false. A restarted node therefore doesn't protect a leader until it hears from it again. That can cost an extra election, not safety.

**Pre-candidate and candidate:** the set of node ids that granted a vote.

**Leader:**

| Field | At the start of its term | Meaning |
| --- | --- | --- |
| `noop` | last index + 1 | Index of the empty entry that the leader appends when it is elected |
| `round` | 0 | Number of its last broadcast |
| `beat` | 0 | Ticks since its last broadcast |
| `broadcast_due` | true | The next `Ready` starts a new round |
| `reads` | empty | Waiting reads: id, read index, and the round that must be confirmed |
| per peer: `next` | last index + 1 | Next entry to send |
| per peer: `match` | 0 | Highest entry known to be stored there |
| per peer: `pending` | none | The last index and the round of a batch that isn't answered yet |
| per peer: `confirmed` | 0 | Highest round that this peer has answered |
| per peer: `active` | false | Whether it answered since the last CheckQuorum check |

"Last index" in this table is the one before the no-op is appended. The leader's own `match` is `persisted`. The leader therefore counts itself only for entries it has synced (dissertation §10.2.1), and a candidate counts its own vote only after the vote is synced (§9.3). Both changes happen in `advance`.

Votes and answers are kept per node id. A second answer from the same node changes nothing, whichever connection it came through.

**Weakest point.** The core keeps every entry since the last snapshot in memory. Until snapshots arrive in Phase 8, a node's memory grows with its log.

## 6. Messages

Every message has `from`, `to`, `term` and a body. `term` is always the sender's current term. There are seven bodies:

| Message | Fields | Sent by |
| --- | --- | --- |
| `PreVote` | `proposed_term`, `last_index`, `last_term` | A node that wants to know whether it could win |
| `PreVoteReply` | `proposed_term`, `granted` | Any node |
| `RequestVote` | `last_index`, `last_term` | Candidate |
| `VoteReply` | `granted` | Any node |
| `AppendEntries` | `prev_index`, `prev_term`, `entries`, `commit`, `round` | Leader. Without entries it is a heartbeat |
| `InstallSnapshot` | `index`, `term_at_index`, `round` | Leader, to a peer that needs entries the leader no longer has |
| `AppendReply` | `outcome` | The answer to `AppendEntries` and `InstallSnapshot` |

`outcome` is one of:

- `Accepted { match_index, round }`: my log equals yours up to this index, and it is synced.
- `Rejected { conflict_term, conflict_index, round }`: my log doesn't contain `prev_index` with `prev_term`; continue from this hint (section 9.3).
- `StaleTerm`: your term is over. The reply's own `term` says which one is current.

**`StaleTerm` has no `round`, on purpose.** Suppose a node led term 3, and a late message from that time reaches a peer that is already in term 5. The peer answers `StaleTerm` with term 5. If the old leader has meanwhile been elected in term 5, the answer arrives in its own current term, and a round number in it would come from term 3's count. It could confirm a read that the peer never confirmed. Without the field, that mistake can't be written in code.

A heartbeat is not a separate message type. One type means one rule for moving the commit index and one place where that rule can be wrong.

Messages may be lost, delayed, duplicated and reordered. The core never relies on delivery.

### 6.1 What `step` does with a message

The checks run in this order. The first one that applies decides.

| # | Condition | Action |
| --- | --- | --- |
| 1 | Not addressed to this node, sent by a non-member or by itself, or malformed (section 6.2) | Ignore, and tell the caller why |
| 2 | `PreVote` | Exception X1 |
| 3 | `PreVoteReply` whose `term` isn't higher than ours | Exception X2 |
| 4 | `RequestVote` with a higher term, while exception X3 applies | Ignore |
| 5 | Any message with a higher `term` | Take that term, clear the vote and the leader, become a follower. Then handle the message in the new term |
| 6 | `AppendEntries` or `InstallSnapshot` with a lower `term` | Reply `StaleTerm`, change nothing (X4) |
| 7 | `RequestVote` with a lower `term` | Reply `granted: false`, change nothing |
| 8 | Any reply with a lower `term` | Ignore |
| 9 | Same term | The table below |

**Same term, by role:**

| Message | Follower, pre-candidate, candidate | Leader |
| --- | --- | --- |
| `RequestVote` | Section 8.2 | Refused: its vote is its own |
| `VoteReply` | A candidate counts it. The others ignore it | Ignore |
| `AppendEntries`, `InstallSnapshot` | Become a follower of the sender, reset the timer, then section 9 | Evidence that safety is broken (section 6.3) |
| `AppendReply` | Ignore | `StaleTerm`: ignore, it answers a message from an earlier term of ours. Otherwise section 9.4 |

**Always true:** a message with a lower term never changes the log, the vote, the commit index or a `match`, and never confirms a read.

**The named exceptions** to "a higher term makes the node a follower" and "a lower term is refused":

- **X1, `PreVote`, any term.** It never changes the term, the vote or a timer. It is always answered, whatever this node's own switch says. It is granted only if all four hold: `proposed_term` is higher than our term; the sender's log is at least as up to date as ours; we aren't the leader; and we haven't heard from a leader within *E* ticks (section 5). Always answering matters: a candidate with the switch on would otherwise wait forever for a node with the switch off. The answer carries our term, so a sender that is behind catches up.
- **X2, `PreVoteReply` with an equal or lower term.** A node that is behind may still grant, so a lower term isn't a reason to ignore the reply. It counts only if we are a pre-candidate and `proposed_term` is our term plus one, and it changes nothing except that count.
- **X3, `RequestVote` with a higher term, switch on.** It is ignored without a reply if we lead, or if we have heard from a leader within *E* ticks (section 5). This way, a returning node can't depose a healthy leader (dissertation §4.2.3).
- **X4, `AppendEntries` or `InstallSnapshot` with a lower term.** The paper refuses these too. It is listed because the refusal must be *sent*. With X3, a node with a higher term can't get attention by asking for votes. The refusal is how the leader learns of the higher term and steps down.

Why X3 can't break safety: ignoring a message is the same as the network losing it, and Raft's safety holds however many messages are lost. X1 and X2 change no stored state. All of them affect only how quickly the cluster finds a leader.

### 6.2 The check for every field

Two kinds of message can't come from a node that follows this design. A *malformed* one contradicts itself, so row 1 catches it. An *impossible* one contradicts what this node knows, so it is caught where the message is handled. Both are ignored, and `step` returns the reason. In the simulator, where every node runs this code, either kind fails the run.

| Field | Malformed if | Impossible if, or why there is no further check |
| --- | --- | --- |
| `from`, `to` | `from` is not a member or is this node; `to` is not this node | |
| every term, index and round | Above 2⁶². No real cluster gets there, and below it no addition in the core can overflow | |
| `term` | 0, except in `PreVote` and `PreVoteReply`: before the first election a node's term is 0 | Compared with ours in section 6.1 |
| `proposed_term` in `PreVote` | Not `term + 1` | |
| `proposed_term` in `PreVoteReply` | 0; or granted although `term` isn't lower than it | Counts only if it is our term plus one (X2) |
| `granted` | | None: only a pre-candidate or candidate counts it, once per node id |
| `last_index`, `last_term` | Only one of them is 0; `last_term` above `term` in `PreVote`; `last_term` not below `term` in `RequestVote`, because a candidate has no entry of a term that has no leader yet | None: a wrong value can only win or lose this one vote |
| `prev_index`, `prev_term` | Only one of them is 0; `prev_term` above `term` or above the first entry's term | Differs from a committed entry: section 6.3 |
| `entries` | Indexes don't continue from `prev_index` without gaps; a term is 0, goes down or is above `term`; a command is larger than `MAX_COMMAND_BYTES` | Differs from a committed entry: section 6.3 |
| `commit` | | None: it is used only through a minimum with what the message covers (section 10.3) |
| `index`, `term_at_index` | Either is 0; `term_at_index` above `term` | Differs from a committed entry: section 6.3 |
| `outcome` | | None: decoding accepts only the three kinds, and each kind has its own rule (sections 6.1 and 9.4) |
| `round` | 0 | In a reply: higher than the leader's own `round`, so it was never sent |
| `match_index` | | Higher than the leader's last index. A leader never shortens its log, so no peer can match more. 0 is valid |
| `conflict_term`, `conflict_index` | `conflict_index` is 0 | None: they only choose where the leader looks next, within limits (section 9.3) |

### 6.3 Evidence that safety is already broken

If Raft works, these messages can't exist:

1. `AppendEntries` or `InstallSnapshot` from another node in a term that we lead.
2. The same from a node that isn't the leader we know for this term.
3. An entry, a `prev_term` or a snapshot's `term_at_index` that differs from an entry we have committed, at the same index.

**The node stops.** `step` returns `Stopped` with the evidence, and nothing that was still queued leaves the node. Either this node's committed log or the sender's is wrong, and going on could spread the damage.

- *Exit code.* The server ends with an exit code used only for a stopped core, different from the one for a failed sync and from the one for a refused start.
- *No automatic restart.* The documentation says that a service manager must not restart a node after this code. The node's files are readable, so it would start, vote and serve again, and the evidence might not come back. The message says to keep the data folders of all nodes.
- *In the simulator.* This stop always fails the run. It is never counted as a crash, and the node isn't restarted. After every input, the simulator first runs its own checks on all nodes and on its record of leaders and committed entries, and only then looks at the result of the input. So the report names the violated property first and the stop second. A stop without a violated property fails the run too: either a check is missing or this rule is wrong.

The same exit code and the same treatment in the simulator apply when a rule inside the core is broken (section 7.1). The reason tells the two apart.

### 6.4 Snapshot bytes

The core never sees a snapshot's bytes. `InstallSnapshot` names a position, and the caller moves the file.

**On the leader.** The message in a `Ready` is a request to the caller: "this peer needs the snapshot at this position". Heartbeats continue during the transfer, because the peer would otherwise start an election. The peer rejects each heartbeat, since it lacks the entries, and each rejection makes the core ask again. The caller therefore keeps **at most one outgoing transfer per peer**, and drops every request for a peer while a transfer to it is running. The rule belongs to the caller because only the caller knows whether a transfer is running or has failed. If a transfer fails, the next rejected heartbeat starts a new one, without a retry timer in the core. The caller ends a transfer that makes no progress, and keeps the file until no transfer reads it.

**How the server moves the file.** Each transfer has a TCP connection of its own, because a large file on the shared connection would hold up heartbeats and cause elections. The file travels in pieces of at most 1 MiB. Both sides give up after 10 seconds without a new piece. The sender then reports the transfer as failed, and the receiver deletes its partial file.

**On the receiver.** The caller passes `InstallSnapshot` to `step` only after three things: the file is complete, its checksum is right, and it is synced, on POSIX together with its directory. Until then the core doesn't know about it. A received file always gets a new name and never overwrites another.

**A file that the core didn't need.** The core may ignore the message, already have the entries, or have moved to a new term. The rule is the same in all cases: the caller may delete a received file only **after its `InstallSnapshot` was passed to `step`**, and after any `Ready` that resulted from it has been processed. Then it deletes the file if the log doesn't refer to it. If `step` left no work, there is no `Ready` to wait for. A file that is still arriving, or whose message still waits in the queue, is never touched. *One exception:* if the receiver has given up a transfer, or the checksum of the finished file is wrong, no message will ever be passed for it, so the file is deleted at once. Otherwise repeated failures would fill the disk. The same holds for the node's own snapshot: its file is safe from the moment it is created until `compact` has been called and any `Ready` that resulted has been processed. A start deletes every snapshot file that the log doesn't refer to, after it has decided to start. A deletion that fails is reported and breaks no promise.

**Weakest point.** X2 accepts replies with a lower term, which looks like a hole in the rule "always true" above. It is safe only because a pre-vote never leads directly to leadership. A test must show that a node with a majority of pre-votes still needs a majority of real votes. The second weak point is section 6.3: one faulty peer that sends such messages to everyone stops the whole cluster.

## 7. The interface and the `Ready` contract

### 7.1 Calls

| Call | Result |
| --- | --- |
| `Node::new(config, restored, seed)` | A follower, or an error if the configuration is invalid. `restored` holds the term, vote, snapshot position and entries that recovery found |
| `tick()` | One unit of time has passed |
| `step(message)` | Done, or ignored with a reason |
| `propose(bytes)` | The term and index of the new entry. Errors: not the leader (with the known leader), too large |
| `read_index(id)` | Accepted, or not the leader (with the known leader) |
| `compact(index)` | The caller holds a durable snapshot of its own state machine at `index`. The core drops the entries it covers. Does nothing if the snapshot position is already as high. Error if `index` isn't applied yet |
| `ready()` | The next `Ready`, or nothing if there is no work |
| `advance()` | The caller has finished the last `Ready`. This can create new work, so the caller calls `ready` again |
| `status()`, `log()` | Read-only views for traces, invariant checks and `crabctl status`. `status()` shows every field of section 5, including the votes that a candidate has counted and the waiting reads with their numbers |

Every input can also return two errors:

- `ReadyOutstanding`: an input arrived between `ready` and `advance`. Nothing changed. The caller must queue inputs during that time.
- `Stopped`: safety is broken (section 6.3), or a rule inside the core is. The core has stopped for good, and every later call returns the same error with its reason.

The core never panics on purpose. A panic inside an async task can end that task and leave the process running, whereas a returned error can be handled and tested. A message from another node, however strange, is never the cause of a panic. Two things enforce this: lints in `crabraft-core` forbid `unwrap`, `expect`, `panic`, unchecked indexing and unchecked arithmetic outside tests, and a property test sends random messages to `step` and fails on any panic.

The core doesn't log. It returns why a message was ignored, and `status()` and `log()` show its state.

The caller may pass several inputs before it calls `ready`. Their results are merged into one `Ready`. This is how several proposals share one record and one sync. The leader builds its `AppendEntries` messages when `ready` is called, so they also carry everything that arrived together.

`propose` returning an index is not a promise. The entry may still be replaced by a later leader. Section 11.4 says what the caller may tell the client.

### 7.2 What a `Ready` contains

| Field | Content |
| --- | --- |
| `hard_state` | Term and vote, if either changed |
| `snapshot` | A new snapshot position and its kind. *Install*: it replaces the whole log and the state machine. *Compact*: the entries it covers were dropped, the rest stays |
| `entries` | All entries above `persisted`. If the first index is at or below the last stored index, they replace everything from there on |
| `messages` | Messages to send |
| `committed` | Entries to apply, without gaps, starting at `applied + 1`, or after an installed snapshot if there is one |
| `reads` | Reads that are safe once `committed` has been applied: for each its id and its read index |
| `failed_reads` | The ids of reads that were waiting when the node stopped being the leader |

### 7.3 The order of work

For every `Ready`, the caller does the following, in this order. The caller is `crabraft-node`, so this order exists once in the code:

1. **Write** the snapshot position, then term, vote and entries. Everything between two syncs is one log record. A `Ready` that needs more than one record (section 4) is written as several, each synced before the next one starts, and each carrying the new term and vote (section 13).
2. **Sync.** If a write or a sync fails, the node stops. It doesn't retry, send, apply or call `advance`.
3. **Send** the messages. The caller doesn't wait for delivery.
4. **Apply.** If a snapshot is to be installed, replace the state machine with it, including the session table. Then apply `committed` in index order.
5. **Answer** the clients: writes whose entries were applied in step 4, and `reads`. Report `failed_reads`.
6. **Advance.**

If `hard_state`, `snapshot` and `entries` are all empty, steps 1 and 2 do nothing. Everything that is written also needs a sync, so there is no "write without sync" case.

**What each step promises:**

| Promise | Broken if |
| --- | --- |
| C1. When a message leaves, everything it claims is synced on the sender (table below) | Steps 2 and 3 are swapped, or step 2 is skipped |
| C2. An entry is applied only after it is synced on this node | Steps 2 and 4 are swapped, or step 2 is skipped |
| C3. The state machine's answer to a write leaves only after its entry has been applied. "Unknown" (section 11.4) isn't such an answer. A read is answered only after everything up to its read index has been applied | Steps 4 and 5 are swapped |
| C4. The core counts its own vote and its own entries only after `advance`, so only after the sync | Step 6 comes before step 2 |
| C5. A record that refers to a snapshot is written only after the snapshot file is durable | The sync of the file is skipped, or comes after `step(InstallSnapshot)` or `compact`. Step 1 then writes the record too early |

**What each message claims.** The simulator compares every message that leaves with what is synced on the sender:

| Message | Must be synced |
| --- | --- |
| every message | Its `term` |
| `RequestVote` | The sender's vote for itself in that term |
| `VoteReply`, granted | The vote for the receiver in that term |
| `AppendEntries` | The log up to `prev_index`, and every entry in the message |
| `AppendReply`, accepted | The log up to `match_index` |
| `InstallSnapshot` | The record of the snapshot at `index`, and by C5 the file |
| `PreVote`, `PreVoteReply`, `VoteReply` refused, `AppendReply` rejected or `StaleTerm` | Nothing besides the term |

C1 to C5 are what the simulator checks. Sending before applying isn't needed for safety. The order is fixed so that every run has one possible trace.

Breaking C4 alone can't cause a visible failure while C1 and C2 hold. Answers from other nodes arrive only after the sync, and a node without peers still applies only after it. C4 stays as a condition on the core's state, but a mutant that breaks only C4 would prove nothing.

**Messages from an earlier term.** Whenever its term rises, the core discards the messages it had queued in the old one. So every message in a `Ready` carries exactly the term that this `Ready` leaves on disk, and C1 can be checked by comparing each message with the stored state. Discarding is safe because it is the same as losing the message.

**Why one `Ready` at a time.** When an input arrives, everything in the log is either synced or was added since the last `advance`. The core needs one number for this, `persisted`, and no list of unfinished writes.

### 7.4 What a crash can interrupt

| Crash after | What the node finds at its next start | What others have seen |
| --- | --- | --- |
| part of step 1 | The old state, or a first part of the new one together with the new term and vote | Nothing from this `Ready` |
| step 2 | The new state | Nothing from this `Ready` |
| part of step 3 | The new state | Some of the messages, all backed by stored state |
| steps 4 and 5 | The new state. The state machine is rebuilt | All messages, perhaps some answers to clients |

**Weakest point.** A slow sync blocks everything, including heartbeats, so a slow disk can cause an election. That is safe. The runtime reduces the effect: after a sync it first handles the messages that were already waiting, then at most one tick, and it drops missed ticks. Otherwise a node could start an election although the leader's heartbeat is waiting in its queue.

## 8. Election

Labels such as R1 are the rule numbers in the rule table near the end of this document.

### 8.1 How an election runs

1. A follower's `elapsed` reaches its `timeout`.
2. **Switch on:** it becomes a pre-candidate. Term and vote stay as they are. It counts itself and sends `PreVote` with `proposed_term` = term + 1 to all others. With a majority of grants it goes on to step 3.
   **Switch off:** it goes to step 3 at once.
3. It becomes a candidate: term + 1, vote for itself, new random timeout. It queues `RequestVote` to all others. They leave after the sync (C1), and its own vote counts from `advance` on (C4).
4. With votes from a majority of node ids it becomes the leader. In the same step it appends a no-op entry (R5), and the next `Ready` starts round 1.
5. If its timeout ends first, it goes back to step 2. A pre-candidate does the same.

A node sends each `RequestVote` once. A lost one isn't repeated; the next election replaces it.

### 8.2 When a vote is granted

After the checks in section 6.1, the term of the request equals ours. The vote is granted if both conditions hold:

1. We have already voted for this candidate in this term. Or we haven't voted in this term, and we don't know its leader (R1).
2. The candidate's log is at least as up to date as ours: its `last_term` is higher, or the terms are equal and its `last_index` is at least ours (R2).

A new vote sets `vote`, makes a pre-candidate a follower, and resets the timer. The reply leaves after the vote is synced.

"We don't know its leader" isn't in the paper; etcd has the same condition. If this term has a leader, it already has a majority, so this candidate can't win and refusing costs nothing. It can't break safety, because a refused vote is like a lost one. **It is not a safety rule:** its only purpose is the definition in section 5. If a node could vote while `leader` is set, that vote would reset the timer and look like a message from the leader.

### 8.3 Four cases

| Case | What the rules do |
| --- | --- |
| **Split vote.** Four nodes, two candidates in term 5, two votes each | Nobody has 3 votes. Both wait for their own random timeout. The first one to finish starts term 6 (with the switch on, after a pre-vote that the others grant because they know no leader). Its request carries a higher term, so the other candidate becomes a follower with a free vote in term 6. If both finish at almost the same time, the vote can split again, with new random timeouts |
| **The term changes in the middle.** A candidate in term 5 receives any message with term 7, except those under X1 | Row 5: it takes term 7, clears its vote and the leader, drops the votes it counted and its unsent requests, and becomes a follower. Grants for term 5 that arrive later have a lower term and are ignored (row 8). They can't be mistaken for votes in a later term: a voter's reply carries the voter's current term, and a reply that was still queued when that term rose was discarded |
| **Restart as candidate.** It crashes in term 5 | *Before the sync:* no request had left, so it returns in term 4 as if nothing had happened. *After the sync:* it returns as a follower in term 5 with its vote for itself. The votes it had counted are gone, and late grants are ignored because it isn't a candidate. It refuses every other candidate of term 5. It can only be elected in term 6 or later, so a restart never gives a term a second leader. A leader that restarts is in the same position |
| **One node.** | The majority is 1. The pre-vote succeeds at once. As a candidate it sends nothing. After the sync of term and vote, `advance` counts its vote, and it leads. The no-op is synced by the next `Ready`, and that `advance` commits it. The rules need no special case, but the caller must call `ready` again after `advance` |

### 8.4 A leader without a majority steps down

With the switch on, a leader checks every *E* ticks whether a majority, counting itself, has answered since the last check. Accepted and rejected `AppendReply` messages count. If not, it becomes a follower in the same term, forgets that it was the leader, and fails its waiting reads. A leader that is cut off steps down at most 2*E* ticks after the last answer it received.

It keeps its vote, so it can't vote for anyone else in this term, and it can't lead this term again.

**Weakest point.** Nothing limits the number of split votes in a row; each one only becomes less likely. A test can therefore demand a leader only within a generous number of ticks, and the number must be written down before the sweep. Without the switch there is a worse case: a leader that can send but not receive keeps all others quiet with its heartbeats and never commits anything. That state is safe and lasts as long as the fault.

## 9. Replication and snapshot install

### 9.1 What the leader sends, and when

When the caller asks for a `Ready`, the leader does this for every peer:

- **A broadcast is due** (after `heartbeat_ticks`, after its election, or because a read arrived): the round goes up by one, and every peer gets one `AppendEntries`. The round also goes up if there are no peers.
- **No broadcast is due, but the peer lacks entries,** its `next` is above the leader's snapshot index, and it has no unanswered batch: it gets one `AppendEntries` with entries. It carries the number of the last round.

Every message starts at `next`, so `prev_index` is `next − 1`. It carries entries only if no batch is `pending` for that peer. So each peer has **at most one unanswered batch**, and what is proposed in the meantime goes into the next one.

A batch counts as answered in two ways:

- the peer's `match` reaches the last index of the batch; or
- the peer answers a later round, still without these entries. Then the batch was lost or overtaken, and it is sent again.

Lost messages therefore need no timer of their own: the next heartbeat finds them.

If `next` is at or below the leader's snapshot index, the leader no longer has the entry before `next`. Then the peer gets messages **only with broadcasts**: a heartbeat whose `prev_index` and `prev_term` are the snapshot position. Without this limit, `ready` would return another heartbeat after every `advance`, without end. If the peer accepts, normal replication continues after the snapshot. After **any** `Rejected` that leaves `next` at or below the snapshot index, the leader asks the caller for a snapshot transfer (section 6.4).

### 9.2 What the follower does

The sender is the leader of our term (section 6.1). S is our snapshot index.

1. **Find the starting point.**
   - `prev_index` below S: entries up to S are committed and covered by our snapshot. Skip them, and continue as if `prev_index` were S. If nothing is left, nothing is appended.
   - `prev_index` above our last index: reject, our log is too short.
   - We have another term at `prev_index`: reject. If that entry is committed, stop instead (section 6.3).
2. **Go through the entries in order.**
   - Same index, same term: we have it. Skip it.
   - Same index, another term: a real conflict. Remove this entry and everything after it, lower `persisted`, and append from here on. If the entry is committed, stop instead (section 6.3).
   - Beyond our last index: append.
3. **Calculate what this message covers:** `covered` = `prev_index` + number of entries, but at least S.
4. **Move the commit index** by section 10.3.
5. **Reply** `Accepted { match_index: covered }`.

**Nothing is removed unless step 2 finds a conflict (R6).** Example: a follower has stored entries 4 and 5 and acknowledged both. Then an older message arrives that was delayed and carries only entry 4. Entry 4 matches and is skipped; entry 5 stays. The reply says 4. The leader's `match` stays at 5, because it never goes down. If the follower cut its log after the last entry of every message, it would delete entry 5, and a write might be lost that a majority had acknowledged.

**Why `covered` and not our last index:** the message proves nothing about entries after `covered`. They may be leftovers from an earlier leader.

**`prev_index` below the follower's snapshot.** Example: S is 10, and a delayed message brings entries 8 to 12. Entries 8 to 10 are skipped, 11 and 12 are handled as usual, and the reply is 12. If the message brings only 8 and 9, the reply is 10. That claim is true: our snapshot holds only committed entries, and the leader has all of them (Leader Completeness).

### 9.3 Finding the common point quickly

A rejection carries a hint:

| Why | `conflict_term` | `conflict_index` |
| --- | --- | --- |
| Our log is too short | 0 | Our last index + 1 |
| Another term at `prev_index` | Our term there | The first index of that term in our log, but never at or below our commit index |

The leader chooses `target`:

- `conflict_term` is 0, or **the leader has no entry of that term:** `target` = `conflict_index`. None of the follower's entries of that term can match, so all of them are skipped at once.
- The leader has entries of that term: `target` = the index after its last one. Its snapshot position counts as an entry.

Then `next` = max(`match` + 1, min(`next`, `target`)), and the pending batch is cleared.

*Why the search ends.* `target` is never above the `prev_index` that was rejected, so each answer to the current message moves `next` down by at least one. If the log is too short, `conflict_index` is at most `prev_index` by definition. If the leader has entries of `conflict_term`, all of them are before `prev_index`: if one were at or after it, Log Matching would give both logs the same entry at `prev_index`, and there would have been no conflict.

*What the two limits are for.* They only save messages. A delayed rejection could otherwise move `next` below entries that are known to match, or up past the common point. Both correct themselves with the next answers. The first would also cost an unneeded snapshot transfer if `next` fell to the snapshot index. No safety rule and no progress depends on the limits, so they have no mutant.

Example, with entries written as terms:

```text
index      1 2 3 4 5 6 7 8 9 10 11
leader     1 1 1 4 4 5 5 6 6 6
follower   1 1 1 2 2 2 3 3 3 3  3
```

| Leader sends `prev` | Follower has there | Hint | Leader's next `next` |
| --- | --- | --- | --- |
| 10, term 6 | term 3 | term 3, first index 7 | 7: it has no term 3 |
| 6, term 5 | term 2 | term 2, first index 4 | 4: it has no term 2 |
| 3, term 1 | term 1 | accepted | |

Three messages instead of eight. The hints affect only speed. The check at `prev_index` decides what is accepted, so a wrong hint costs messages, never correctness.

### 9.4 What the leader does with an answer

For `Accepted` and `Rejected` in its own term, after the checks in section 6.2:

1. Mark the peer `active`, and raise `confirmed` to the answer's round if that is higher.
2. `Accepted`: raise `match` to `match_index` if that is higher, and `next` to at least `match` + 1. `match` never goes down (R8).
3. `Rejected`: move `next` as in section 9.3.
4. Check whether the commit index can move (section 10.1), and then whether waiting reads are safe (section 12.1).

A rejection also counts for `active` and `confirmed`. The peer lacks an entry, but it did recognize this leader in this term.

### 9.5 Installing a snapshot

The follower handles `InstallSnapshot` after the caller has the complete, synced file (section 6.4):

| Case | Action | Reply |
| --- | --- | --- |
| **a.** `index` is at or below our commit index | Change nothing | `Accepted` with our commit index |
| **b.** Our log has an entry with this index and term | Raise the commit index to `index`. Keep the whole log, and apply the entries normally | `Accepted` with `index` |
| **c.** Otherwise | Replace the log with the snapshot position. Commit index = `index`, `persisted` = 0. `Ready.snapshot` tells the caller to install it, and `applied` becomes `index` in `advance` | `Accepted` with `index`, after the sync |

*Why b is safe:* a snapshot covers only committed entries, and by Log Matching everything before a matching entry is the same. *Why c may drop entries above `index`:* either our log ends before `index`, or our entry there has another term than the committed one, so nothing after it was committed.

In case c, the state machine is replaced as a whole, **including the session table (R10)**. In cases a and b the file isn't needed and is deleted by the rule in section 6.4. If our own snapshot or a committed entry has another term at `index`, the node stops (section 6.3).

**Weakest point.** One unanswered batch per peer limits a follower to `max_batch_bytes` per round trip. This was chosen because it is easy to check; the benchmarks must show the cost. So a follower with a long backlog needs many round trips, and while new writes keep arriving it may stay behind for a long time although every step works. A test must not take that for a deadlock: it first stops the load and then allows a number of ticks that follows from batch size, delay and backlog. A second limit concerns snapshots: if the leader compacts its log again before a transfer has finished, the follower may need another snapshot right after it. Each one moves the follower forward, but nothing guarantees that it catches up under steady load. Phase 8 tests a slow transfer under load.

## 10. Commitment

### 10.1 When the leader commits

After every accepted answer and in every `advance`:

1. Sort the peers' `match` values and the leader's own `persisted`. N is the highest index that a majority has reached.
2. If N is above the commit index **and entry N is from the leader's current term**, the commit index becomes N (R4).

All entries before N are committed with it. If entry N is from an older term, nothing happens. There is no need to look at lower indexes: terms never go up towards the start of the log, so those entries are from older terms too.

A new leader appends a no-op at once (R5). Without it, entries from older terms would stay uncommitted until a client writes something.

Followers learn the new commit index from the next `AppendEntries`, at the latest from the next heartbeat. Only the leader answers clients, so the delay isn't visible to them.

### 10.2 Figure 8, step by step

This is the paper's Figure 8 with our no-op. Entries are written `index:term`. The scripted test uses exactly this case, with `max_batch_entries` = 1 and the switch off.

Every node starts from a snapshot that covers `1:1`. That keeps S1's commit index at 1 when it restarts in step c. If `1:1` were an ordinary entry, the restart would set the commit index to 0 (section 5).

| Step | What happens | S1 | S2 | S3 | S4 | S5 |
| --- | --- | --- | --- | --- | --- | --- |
| a | S1 leads term 2, appends its no-op 2:2, reaches only S2, crashes | 1:1 2:2 | 1:1 2:2 | 1:1 | 1:1 | 1:1 |
| b | S5 wins term 3 with S3 and S4, appends its no-op 2:3, crashes before sending it | 1:1 2:2 | 1:1 2:2 | 1:1 | 1:1 | 1:1 2:3 |
| c | S1 restarts, wins term 4 with S2 and S3, and appends its no-op 3:4. S3 gets only 2:2 (explained below) | 1:1 2:2 3:4 | 1:1 2:2 | 1:1 2:2 | 1:1 | 1:1 2:3 |
| d | S1 crashes. S5 wins term 5 with S2, S3 and S4, and its 2:3 replaces 2:2 (its own no-op 3:5 follows) | 1:1 2:2 3:4 | 1:1 2:3 | 1:1 2:3 | 1:1 2:3 | 1:1 2:3 |
| e | Instead of d: 3:4 reaches S2 and S3 | 1:1 2:2 3:4 | 1:1 2:2 3:4 | 1:1 2:2 3:4 | 1:1 | 1:1 2:3 |

- **Why S1 needs term 4:** S3 and S4 have already voted for S5 in term 3, so S1 can't win that term.
- **Why S3 has only 2:2 at c:** the first message to S3 starts at index 3. S3 rejects it, because its log ends at 1, and S1 continues from index 2. With `max_batch_entries` = 1, that batch holds only 2:2. The next one, with 3:4, is lost. The limit in bytes couldn't separate the two entries, because it must have room for one entry of maximum size. The batch with 3:4 for S2 is lost as well, and S2 answers the next heartbeat, which confirms 2:2.
- **At c,** 2:2 is on S1, S2 and S3, a majority. N is 2, but entry 2 is from term 2 and the leader is in term 4. The commit index stays at 1, and no client hears that 2:2 was stored.
- **At d,** S5 can win: its last entry has term 3, and S2 and S3 end with term 2. Replacing 2:2 breaks no promise, because nobody made one. If the leader had counted 2:2 at c, a committed entry would now be gone.
- **At e,** N is 3, and entry 3 is from term 4. The commit index becomes 3, which commits 2:2 as well. S5 can't win any more: S1, S2 and S3 end with term 4 and refuse it.

The no-op doesn't prevent d. It makes sure that e can happen without waiting for a client.

*Larger batches don't remove the danger.* S3 would then receive 2:2 and 3:4 together. S3 would refuse S5 in step d, but S5 still wins with S2 and S4, and 2:2 is replaced. The term check is needed for every batch size. The limit of 1 is there to reproduce the paper's picture.

### 10.3 The follower's commit index

After `AppendEntries` is accepted: commit index = max(commit index, min(the message's `commit`, `covered`)) (R7). A rejected message doesn't move it.

**A message without entries** follows the same rule, with `covered` = `prev_index`. Example: a follower has 1:1, 2:2 and a leftover 3:2. The leader of term 3 has 1:1, 2:2 and 3:3, and its commit index is 3. It sends a heartbeat with `prev_index` 2, term 2, `commit` 3. The follower accepts and moves its commit index to min(3, 2) = 2. If it used its own last index, it would commit and apply 3:2, which the leader never had.

The commit index never goes down. A delayed message with a lower `commit` changes nothing.

**Weakest point.** Random runs rarely reach steps a to d in this order, so a sweep alone can't be trusted to notice a missing term check. The scripted Figure 8 test must drive each step, and it must check at c that S1's commit index is 1. Without the term check it is 2 at that point.

## 11. Client sessions

Sessions belong to the state machine in `crabraft-kv`. The core only orders entries.

**What is in the log.** Four commands: `RegisterClient`, `Put`, `Append` and `Cas`. **`Get` is never a logged command.** Reads go only through ReadIndex (section 12), so there is one read path to check, and a read can't be affected by session rules. If Phase 5 wants to compare the cost of a logged read, that path is built for the benchmark only. No client can reach it.

### 11.1 What a session is

A client first sends `RegisterClient`. The log index of that entry becomes its client id, so an id is never used twice. After that, every write carries the client id and a sequence number. Numbers start at 1, and the client sends the next one only when it no longer waits for the previous one.

For each session, the state machine stores the last sequence number, the answer to it, and the log index of its last use. The answers to writes contain no values, only what happened, so a session stays small:

| Command | Possible answers |
| --- | --- |
| `Put`, `Append` | Done. A missing key is created |
| `Cas` | Done; **key missing**; **value didn't match** |

The two refusals of `Cas` are stored as different answers, because a retry must get the same one as the first attempt. Maelstrom's `lin-kv` workload needs the difference: error 20 if the key doesn't exist, and 22 if the value doesn't match. Both are definite errors there: the operation didn't happen.

### 11.2 Applying a write

When the entry at index *i* carries client id *c* and sequence number *n*:

| Condition | Result |
| --- | --- |
| No session *c* | Not executed. Answer: session expired |
| *n* equals the last number of *c* | Not executed. Answer: the stored answer |
| *n* is lower than the last number | Not executed. Answer: old request |
| *n* is higher | Execute it, store *n* and the answer |

In the last three cases, *c* is marked as used at *i*. A gap in the numbers is allowed. It means that the client gave up waiting for a write; if that write arrives later, it is old and isn't executed. A command that can't be decoded changes nothing and gets an error, the same on every node.

**A duplicate that arrives before the first copy is applied.** A client sends number 7, gets no answer, and sends it again. The leader doesn't search its log for duplicates; it appends both, say at 10 and 12. Entry 10 is executed and its answer stored. Entry 12 finds the same number and returns the stored answer. If entry 10 is lost because the leader changed, entry 12 is the one that is executed. If the session expired between the two, entry 12 finds no session and isn't executed. In each case the write happens at most once, and the decision is made when entries are applied, where all nodes see the same order.

### 11.3 Expiry at the same log index on every node

The table holds at most `MAX_SESSIONS` = 1,024 sessions. When a `RegisterClient` entry is applied to a full table, the session with the lowest "last used" index is removed first. Each entry uses at most one session, so no two sessions have the same index and there is never a tie.

This depends only on the entries up to that index and on a constant. There is no clock, and the leader decides nothing. A node that applies an entry a day later removes the same session at the same log index. A node that starts from a snapshot does too, because the snapshot contains the whole table with its "last used" indexes (R10).

`MAX_SESSIONS` is part of the format. If two nodes used different limits, their states would drift apart without any Raft rule being broken. Tests use a smaller limit, the same on every node of a run. Reads don't count as use, because they aren't in the log.

A late or duplicated `RegisterClient` creates a session that nobody uses. It counts towards the limit, and can expire another client's session.

### 11.4 What a client may be told

`propose` returns an index and a term. The caller keeps the request under that pair until one of these happens:

| What happens | What the client is told |
| --- | --- |
| An entry is applied at that index, with that term | The answer of the state machine |
| An entry is applied at that index with another term, or an installed snapshot covers the index | Unknown |
| The node stops being the leader | Unknown, at once |
| `propose` returned "not the leader" | Not the leader, with the known leader |
| The server already holds 1,024 waiting client requests | Busy. The request never reaches the loop, so nothing was proposed |
| The process stops | Nothing: the connection closes |

**The limit of 1,024 waiting requests** belongs to the server and counts reads, writes and registrations together. It protects memory. The core has no such limit.

The client library turns this into a result for its user:

| The library sees | Result of the write |
| --- | --- |
| The state machine's answer | Done, or refused by the command itself (a `Cas` with a missing key or another value) |
| "Not the leader", "unknown", a closed connection or a timeout | It tries again with **the same sequence number** until the deadline. After that: outcome unknown |
| "Busy" | It waits a moment and tries again with the same sequence number until the deadline. After that: outcome unknown |
| "Session expired" | Outcome unknown, always. The write is never sent again in a new session |
| "Old request" | Nothing. It answers a write that the library no longer waits for, whose outcome it has already reported as unknown |
| The command is too large, checked before sending | Failed: it was never sent |

A write that ends after "not the leader" or "busy" stays unknown even after a first attempt, because an earlier copy in the network can still arrive at a leader. A write counts as failed only if it was never sent.

A read is repeated after "busy" in the same way. If its deadline passes, it ends as *no answer*: it changed nothing and says nothing.

A write that ends as unknown may still take effect later. In a recorded history it stays open until the end, even if the same client has gone on with the next number.

**Weakest point.** 1,024 registrations are enough to expire every idle session, and each `crabctl` write registers one. A client whose write is open at that moment gets "outcome unknown" although nothing failed. The limit is chosen, not measured. It protects memory, not clients.

## 12. Reads

A read doesn't go through the log. The leader proves that it was still the leader after the read arrived, waits until its state machine is recent enough, and answers from memory.

### 12.1 The rule

When `read_index(id)` arrives at a leader, it stores the read with two numbers:

- **read index** = max(commit index, `noop`)
- **round** = its last round + 1. That round starts with the next `Ready`, so all of its messages leave after the read arrived. Reads that arrive before the same `Ready` share it.

The read is safe when both hold:

1. A majority, counting the leader itself, has `confirmed` at least that round.
2. The commit index has reached the read index.

The leader checks both at three moments, and at no others: **when a read arrives, after every answer from a peer** (section 9.4), **and in every `advance`**. The leader itself counts as confirmed for every round, so on a cluster of one node only the second condition matters. A read that is safe is put into the next `Ready.reads`. The caller answers it after applying `committed`, so the state machine has reached the read index (C3).

### 12.2 Why it is correct

*No newer leader existed when the read arrived.* Every node in the confirming majority was still in our term when it answered, and it answered after the read had arrived. A leader of a higher term needs votes from a majority, which shares a node with ours. That node would have been in the higher term before it answered us. Terms are synced and never go down, so it couldn't have answered in ours.

*The read index covers every write that was finished when the read arrived.* Such a write was committed in our term or in an earlier one. If it was committed in our term, we committed it ourselves, so it is at or below our commit index. If it was committed in an earlier term, it was in our log when we were elected (Leader Completeness), so it is below `noop`.

### 12.3 Three cases

| Case | What the rules do |
| --- | --- |
| **A delayed reply from an earlier round (R9).** The leader is in round 8 when a read arrives, so the read needs round 9. Then a reply to round 7 arrives late | `confirmed` for that peer becomes at most 7. The read keeps waiting. The reply proves only that the peer followed us at some time after round 7 was sent, which may be before the read. Replies from earlier terms are dropped (section 6.1), and `StaleTerm` carries no round (section 6) |
| **A read before the no-op is committed.** A new leader has commit index 3 and entries up to 9, its no-op is 10 | The read index is 10, not 3. A previous leader may have committed and answered writes up to 9, and we can't know that yet. The read waits until entry 10 is committed and applied. If the leader used 3, it would return an old value |
| **The leader loses its role with reads waiting,** through a higher term or section 8.4 | All waiting reads go to `failed_reads` at once, and the client may send them again elsewhere: a read changes nothing, so repeating it is harmless. A read for which both conditions already held stays valid and is still answered, even if the role is lost before the next `Ready`. Its proof doesn't depend on what happens later |

**One deviation from the dissertation.** §6.4 lets the leader wait until its no-op is committed, *then* note its commit index, *then* start a round. etcd does the same. Our rule uses the index of the no-op as a lower bound and starts the round at once. That gives one formula for all reads and no second list of held reads. It rests on the argument in section 12.2: everything that was committed before this leader's term is below its no-op.

A cut-off leader with the switch off never confirms a round, so its reads wait until the clients give up. With the switch on, section 8.4 ends the wait.

**Weakest point.** R9 is hard to test. A cut-off leader starts a new round every few ticks, so an old confirmation is soon too old to do harm even if the rule is broken. The bug shows when a leader is paused and replaced, and then handles a read right after it wakes up. The test must create that situation on purpose, and must check that the old leader still believed it was leading. Also, waiting reads have no limit in the core. The server limits them, together with all other waiting requests (section 11.4).

## 13. Storage and recovery

### 13.1 Files

One folder belongs to one node. It holds:

| File | Content |
| --- | --- |
| `LOCK` | Empty. A running node holds an exclusive lock on it (K10) |
| `segment-<id>.wal` | A part of the log. Ids start at 1 and go up by 1. Written as 16 hex digits, so names sort in order |
| `snapshot-<number>.snap` | A snapshot, taken here or received. The number is one above the highest in the folder. A file is always created new, never overwritten. The number is written as 16 hex digits too. |

Term and vote are in the log, not in a file of their own. One sync then covers the vote and the entries, in one order, and no rename is needed.

A segment is full once its length reaches `segment_bytes` (8 MiB by default, at least 1, very small in tests) and it holds at least one record of type *entries* or *snapshot*. Without the second condition, a very small value would make every new segment full at once. This is a threshold, not a maximum: the record that crosses it stays whole, so one large record always fits. The next record goes into a new segment (section 13.4). `segment_bytes` may change between two starts of a node; it isn't part of the format.

### 13.2 Record format

All fixed fields are little-endian. Every record starts with the same 50 bytes:

| Offset | Bytes | Field | Rule |
| --- | --- | --- | --- |
| 0 | 4 | length | Length of the whole record, 50 to `MAX_RECORD_BYTES`. Checked before anything else is read, so 0 is invalid (K6) |
| 4 | 4 | checksum | CRC32C over the length field and everything after the checksum (K6) |
| 8 | 8 | segment id | Must equal the id in the file name (K7) |
| 16 | 8 | position | Must equal the offset of this record in the file (K7) |
| 24 | 8 | sequence number | One higher than the record before it, across segments (K7) |
| 32 | 1 | type | 1 header, 2 created, 3 entries, 4 link, 5 snapshot |
| 33 | 8 | term | The current term when the record was written |
| 41 | 1 | voted | 0 or 1 |
| 42 | 8 | vote | Node id, 0 if `voted` is 0 |

The body follows:

| Type | Body | Bytes | Written when |
| --- | --- | --- | --- |
| header | magic (8), format version (2), cluster id (8), node id (8), number of members (1), member ids (9 × 8, unused ones are 0), snapshot reference (1 + 36), last index (8), last term (8) | 152 | First record of every segment. Record length 202 |
| created | none | 0 | Second record of segment 1, once. Record length 50 |
| entries | A postcard list of entries: index, term, payload | up to the limit in section 4 | A `Ready` has new entries, or only a new term or vote. Then the list is empty |
| link | id of the next segment | 8 | Last record of a full segment. Record length 58 |
| snapshot | kind (1): install or compact; snapshot reference (36) | 37 | A `Ready` has a new snapshot position. Record length 87 |

A **snapshot reference** is index (8), term (8), file number (8), file length (8) and the CRC32C of the file (4). In a header, one byte in front of it says whether there is one.

**H = 202 + 50 = 252 bytes** is the length of a segment 1 that holds only the header and the created record. Section 13.8 depends on it being fixed.

**Fixed values.** The magic number is the eight bytes `crabraft`, and the format version is 1. In a header, the byte in front of the snapshot reference is 1 if there is one, and otherwise 0, followed by 36 zero bytes. The kind of a snapshot record is 1 for install and 2 for compact.

In every future format, the first 50 bytes of a record, the magic number and the format version stay at these positions, so that a newer or older file is recognized instead of being taken for damage. After the version, postcard is used only for the entries. Variants are only added at the end, and bytes left over after decoding are an error.

**Why every record repeats term and vote.** It protects no vote: if the last records are damaged, the copies in them are damaged too. It gives one format, lets recovery take the state from the last valid record, makes old segments deletable, and keeps a split `Ready` safe (section 13.5).

### 13.3 The rules

| # | Rule | Without it |
| --- | --- | --- |
| K1 | Sync before any message that depends on the data | A vote is sent, power fails before the sync, the node restarts and votes for someone else in the same term: two leaders |
| K2 | A failed sync stops the node and is never retried. The same holds for a write that fails or can't be completed, a file that can't be created, a failed directory sync and a full disk. Only the failed deletion of a file that is no longer needed (an old segment or a snapshot) doesn't stop the node | *Sync:* ext4, XFS and Btrfs mark the page clean although the sync failed. The retry reports success, the entry is acknowledged, power fails, the entry is gone. *Write:* half a record stays, and good records after it make the next start refuse. *Directory sync:* the new segment disappears with its acknowledged entries |
| K3 | At every start, after the decision to start and before the core runs: cut the broken tail, write the last-written valid record again with the same bytes, sync. If that fails, stop | A sync fails and the node stops. The restarted node reads the record from the page cache and acknowledges it. Power fails: the promise is lost |
| K4 | Everything between two syncs is one record. No record starts before the previous sync succeeded | Two unsynced records, power fails, only the second reaches the disk. The node refuses to start after an ordinary crash |
| K5 | Cut a broken tail. Refuse if a valid record follows a broken one | Cutting in the middle drops acknowledged entries |
| K6 | The checksum covers the length, a length below 50 is invalid, and the maximum is checked before reading | The file ends in zeros after a power failure. CRC32C of nothing is 0, so they would read as endless valid empty records |
| K7 | Segment id, position and sequence number are stored in each record and covered by its checksum | A torn record holds client data that looks like a record. The node refuses to start after an ordinary power failure |
| K8 | Rollover: create segment k+1 with its header, sync it (on POSIX also the folder), write the link at the end of k, sync k, then use k+1 | The entry of the new file is lost, the log seems to end at k, and acknowledged entries vanish silently. If the link came first, a crash in between would leave a link to nothing |
| K9 | A missing or empty folder, or one whose creation didn't finish, is refused | A node votes, its folder is lost, it restarts as if new and votes again in the same term: two leaders |
| K10 | Take an exclusive lock on `LOCK` before reading any record. If another process holds it, or the file is missing, refuse. Only if it is missing, the log is read without a lock, to choose the reason of the refusal | An operator starts the node twice. Both processes read the same term, and each grants its vote to a different candidate |
| K11 | Recovery first reads everything and decides, changing nothing. Only a decision to start is followed by changes. Without proof that creation finished, the decision is to refuse. A refused start changes no file | A used node's log is damaged from the created record on. The start cuts it, then refuses. The folder now looks like an unfinished creation, creating again is allowed, and the vote is erased |

**K2.** A full disk stops a node instead of making it read-only. If every disk is full, the cluster stops, and nothing acknowledged is lost.

**K3.** By K4, record n + 1 exists only if the sync of record n succeeded. So at most one record is in doubt: the last one *written*. If segment k+1 holds only its header, that is the link at the end of k, because the header was written first. Writing the same bytes again makes the pages dirty, so the next sync has something to do. A sync alone isn't enough, because after a failed sync the pages count as clean.

**K7.** The fields must be stored, not only covered by the checksum. The search for a later valid record (section 13.6) then compares a few bytes at each offset and calculates a checksum only on a match. Records are accepted only in sequence; the search only chooses between cutting and refusing. A client that forges a record can at worst cause a refusal.

**K10.** Rust's `File::try_lock` is used (stable since 1.89): `flock` on Linux, `LockFileEx` on Windows. The lock ends when the file is closed, so a killed process leaves nothing to clean up. `LOCK` is created only when the node is created. If a normal start created a missing lock file, someone who had deleted it under a running node could start a second node. Network file systems aren't covered.

### 13.4 Writing

**A normal `Ready`:** one record of type *entries* with the new term, vote and entries, then one sync. If the entries exceed `record_bytes` (section 4), they are split into several records, each synced before the next (K4), and each with the new term and vote. If there is a snapshot position, its record is written and synced first.

**Conflicts don't cut the file.** A record whose first entry has an index at or below the last index replaces everything from that index on. Replaying the records in order gives the same log as in memory. Only recovery shortens a file, and only by a broken tail.

**Rollover from k to k+1** happens before a record is written to a full segment. The link gets sequence number s and the new header s + 1, because numbers follow the order of reading, not of writing.

*Which values the link and the header carry.* Term, vote, snapshot reference, last index and last term are those of **the last synced record**, even if the `Ready` that causes the rollover has a new term or new entries. Those appear for the first time in the next record, in k+1. So the header always agrees with the records before it, and a crash in the middle of a rollover leaves no trace of a term that was never synced as part of a record of its own.

**Snapshots** follow K8's pattern: the file is written, synced, on POSIX also its folder, and only then does a record refer to it (C5). *Install* means: forget all earlier entries, whatever their index. *Compact* means: forget entries up to the snapshot index and keep the rest.

**Deleting old segments.** Segments 1 to k may be deleted when a replay that starts at k+1 finds everything: a synced snapshot reference in k+1 or later covers the last index in the header of k+1. Deletion goes from the oldest up and ends at the first failure.

### 13.5 Example: replaced entries, and a crash between two parts

A follower has entries 1 to 3 from term 1. The leader of term 2, for which it voted (B), gave it entries 4 and 5, which never reached a majority. The leader of term 3 now sends its own entries 4 and 5.

| Seq | Record | Log after replaying it |
| --- | --- | --- |
| 1 | header: term 0, no vote | empty |
| 2 | created: term 0, no vote | empty |
| 3 | term 1, vote A, entries 1:1 2:1 3:1 | 1:1 2:1 3:1 |
| 4 | term 2, vote B, entries 4:2 5:2 | 1:1 2:1 3:1 4:2 5:2 |
| 5 | term 3, no vote, entries 4:3 5:3 | 1:1 2:1 3:1 4:3 5:3 |

- **Crash after the sync of record 5, before the reply.** Recovery replays 1 to 5 and gets term 3 and the new entries. The leader hears nothing, sends them again, they match, and the node acknowledges 5.
- **Crash before that sync, record 5 torn.** Recovery cuts it: term 2, vote B, entries 4:2 and 5:2 are back. Nothing was promised in term 3.
- **Record 5 split into 5a (4:3) and 5b (5:3), crash between them.** Recovery gives term 3 and 1:1 2:1 3:1 4:3, as if the leader had sent one entry.

The last case is safe for three reasons:

1. *What 5a removed was never committed.* Only entries that conflict with a legitimate leader's log are replaced, and that leader has every committed entry.
2. *It can't become committed later through our old acknowledgement.* The new leader won with votes from a majority. Any majority that stores the old entry shares a voter with it. If that voter stored the entry first and voted afterwards, it would have refused a candidate whose log is less up to date. If the candidate's last entry has a later term than the old entry, the same argument applies to the leader of that term, back to the first leader after the old one. If the voter voted first, it has the higher term and refuses the entry from the old leader.
3. *Nothing in 5b was promised,* because messages leave only after the last sync.

5a must carry the new term. With the old one, the record would contradict itself: entry 4:3 in a record of term 2. The next start would refuse it (F10), after an ordinary crash.

### 13.6 Recovery, step one: read and decide

Nothing is changed in this step (K11). Every "refuse" names a reason from section 13.9.

1. **Folder and lock.** The folder is missing or empty: refuse (F1). `LOCK` is missing: refuse in any case, and read on only to choose the reason: F2 if the log is complete, otherwise the reason that the log gives. The lock is held: refuse (F3).
2. **Choose the segments.** Take the highest id and go down while the ids are continuous. Segments below a gap are leftovers of a deletion, and step two deletes them. Point 6 finds out if one of them was still needed.
3. **Read the records in order.** A record is *valid* if its length is allowed and fits in the file, its checksum is right, and segment id, position and sequence number are the expected ones. Two headers are judged **without** their sequence number: the first header that is read, whose number is taken as given, and the header of k+1 behind a segment without a valid link, whose number point 5 judges. Everything else is *broken*, including a record with a right checksum but a wrong segment id, position or sequence number: after a power failure, a new file may show old blocks of a deleted one. A valid record that can't be decoded is never the result of a crash: refuse (F9).

   **A valid link ends its segment.** Bytes behind it are ignored: the search of point 4 isn't run for them, and step two leaves them alone. They can be the rest of an old tail whose cut was never synced. Nothing behind a link was ever promised, because the header of the next segment must have the number after the link.
4. **At a broken record.** The search isn't run for a header, or for the created record of segment 1: points 5 and 7 decide. For every other broken record, in any segment, look at every later offset of the same file for a record with this segment id, the matching position, a sequence number that is at least the expected one, an allowed length and a right checksum. A link counts too. If there is one, refuse (F8): valid data follows the damage, so this isn't an unfinished write. If there is none, the rest of the segment is a broken tail. In the highest segment, step two cuts it. In an earlier segment, point 5 decides.
5. **At the end of segment k, when k ends with a valid link or k+1 exists.** The table is used only after the search in point 4 has found nothing. Without a link, only the header of k+1 is looked at:

   | k ends with a valid link | k+1 | Meaning |
   | --- | --- | --- |
   | no | is the highest segment and has at most 202 bytes. Its header is broken, or is valid and its sequence number is **at most** 2 higher than the last valid one in k | A crash during rollover. Step two removes k+1, and cuts a broken tail of k |
   | no | the same, but the sequence number of the valid header is **more than** 2 higher | The header was written when k was complete, so records of k are missing: refuse (F8) |
   | no | longer, or not the highest segment | The link was synced before k+1 was used, so it is damaged: refuse (F8) |
   | yes | valid header with the next sequence number | Normal |
   | yes | missing, or its header is anything else | Refuse (F7), also if records follow the header. A valid header that can't be decoded is F9 (point 3) |

   The number is 2 higher because the link would have the one in between. This comparison finds damage to the last record of k, which the search can't find, because nothing valid follows it.

   **A number that is too low is treated like a broken header.** Records that are missing at the end of k make the last valid number smaller, so they can only make the header's number look too high. A lower number comes from an older header. *Example:* a rollover writes the header of k+1 with number 13, and the node crashes before the link. The restart deletes k+1. `segment_bytes` was raised before this restart, so k isn't full any more and gets records up to number 19. The next rollover writes a header with number 21, the power fails before its sync, and the new file shows the old block with number 13. Refusing here would stop a node after an ordinary power failure. The old header says no more about k than a torn one, so the limit in section 13.10 for torn headers holds for it too.

6. **Replay.** Check that each step makes sense. Refuse (F10) if:
   - an entry's index leaves a gap after the last index;
   - an entry's term is below the term of the entry before it, or above the record's term;
   - a record's term goes down;
   - the vote changes or disappears within one term (from none to a vote is allowed);
   - a header disagrees with what the records before it gave;
   - a record stands where its type doesn't belong, for example a second header, or a link names another segment than the next one. Points 5 and 7 come first where they apply;
   - the entries of one record don't have consecutive indexes;
   - an entry has index 0, or an index at or below the snapshot position;
   - a compact record has an index above the last index, or the snapshot position goes down;
   - a compact record gives another term than the log has at its index, as far as that term is known;
   - the term of a snapshot is above the term of its record, or below the term of the snapshot before it;
   - a header contradicts itself: its snapshot index is above its last index, its snapshot term above its last term, or its last term above its own term.

   *When reading starts above segment 1,* the first header gives the starting state: term, vote, snapshot reference, last index L and its term. The entries between the snapshot index and L aren't there, because their segments were deleted. During the replay, the log may have this hole:
   - An entry's term is compared with the entry before it only if the term of that one is known: it is present, it is the snapshot position, or it is entry L of the first header and hasn't been replaced.
   - A record that starts at or below L removes the missing entries from there on, like any others.
   - A snapshot record covers the missing entries up to its index. An installed snapshot covers all.

   After the last record, every index above the snapshot position up to the last one must have an entry. A hole that is left means that a needed segment is gone: refuse (F7).

   *Example.* The first header says: no snapshot, last index 3, term 2. Then come a record with 3:1 and 4:3, and a compact record for index 4. Entry 3:1 replaces 3:2, and the term of entry 2 isn't known, so nothing is compared. The snapshot covers entries 1 and 2, and the node starts. Comparing 3:1 with the last known term, 2, would refuse a healthy log at every start.
7. **Proof of creation.** If reading starts at segment 1, it must begin with a valid header and a valid created record: otherwise refuse (F4). If it starts at a higher segment, its valid header is the proof, because only a running node writes one. If that header is broken, refuse (F7).
8. **Identity.** Magic number and format version must be known (F5). Cluster id, node id and member ids must equal the configuration (F6). Both are checked as soon as the first header is read.
9. **Snapshot file.** The file of the last snapshot reference must exist with the right length and checksum: otherwise refuse (F11).

An error while reading a file is a refusal too (F12).

### 13.7 Recovery, step two: change

Only after the decision to start, in this order:

1. Remove a leftover k+1 from a rollover: cut it to length 0, sync it, delete it, and on POSIX sync the folder.
2. Cut the broken tail.
3. Write the last-written valid record again with the same bytes (K3).
4. Sync every segment that steps 2 and 3 touched.
5. Delete old segments below a gap, and snapshot files that the log doesn't refer to.
6. Start the core with term, vote, snapshot position and entries.

A failure in steps 1 to 4 stops the node (K2), including a failure to delete the empty k+1: its name would block the next rollover. It isn't a refusal, so its exit code is the one for failed storage. A failure in step 5 is reported and changes nothing else.

The cut must be synced before the first new record. Otherwise the old bytes could come back behind a new, shorter record after a power failure. *One case stays open.* If that sync fails, the node stops. If only the process ends, the next start finds a file that is already short, has nothing to cut, and its sync may not cover the earlier cut. After a power failure the old bytes can then come back behind the new records. They belong to a record that was never acknowledged. A start treats them like any broken tail, and ignores them behind a link.

*Why k+1 is emptied before it is deleted.* On Windows a deletion has no documented durability. If the node repeats the rollover right after the restart, the new header has the same bytes as the old one. If a power failure then brought back the old file in place of the new one, its header would look valid, and the acknowledged records of the new k+1 would be gone unnoticed. An empty file has no valid header, so the link in k points to nothing usable, and the node refuses (F7).

If the process is killed in step two, the next start reads the same records and decides the same: steps 1 and 2 remove only what recovery ignores, and step 3 changes no byte. After a power failure, the last-written record can be missing if it had never been synced. Then the next start gives the state without it. Nothing was promised for it, because the core hadn't started.

### 13.8 Creating a node, and its identity

Creation is a command of its own, never part of a normal start (K9). It takes the cluster id, the node id and the member ids.

| Step | Action | A normal start after a crash here | Creating again |
| --- | --- | --- | --- |
| 1 | Make the folder, or accept an empty one | Refuses: F1 | Allowed |
| 2 | Check N3. Create `LOCK` if it is missing, take the lock, check N3 again | Refuses: F4 | Allowed |
| 3 | Delete an unfinished segment 1, if there is one. Create segment 1 as a new file, write the header, sync it | Refuses: F4 | Allowed |
| 4 | On POSIX, sync the folder and its parent | Refuses: F4 | Allowed |
| 5 | Write the created record | Broken: refuses, F4. Readable: starts, and K3 writes and syncs it again first | Allowed only if it is broken |
| 6 | Sync, print the fingerprint, report success | Starts | Refused: already created |

The created record works like the link: it is written only after everything before it is durable, so reading it proves that the earlier steps finished. A failure at any step stops the creation (K2).

The table shows the result after a killed process. After a power failure before step 4 is complete, parts of the folder can be missing, so the refusal can also be F1 (section 14). Creating again is allowed in the same cases.

*Why the old segment 1 is deleted first.* A new file gets a new directory entry, which the folder sync of this attempt must write. If the old file were used again, a folder sync that failed in the first attempt might not be repeated by the system. Deleting it is safe, because N3 has shown that the file can't contain a vote.

*The same problem with the folder itself.* If the sync of the **parent** fails in step 4, the next attempt would find the folder there and change nothing in the parent. The sync of the **folder** has the same problem with `LOCK`: the next attempt finds it and doesn't create it again, so its name may never become durable, and after a power failure the node refuses with F2. So when either sync fails, the create command says: `couldn't make <folder> durable. Delete the folder, then run the create command again`. That is safe, because no created record exists yet. Only the create command prints this, and only then. A refused start never advises deleting a folder.

**N3. When creation may be repeated:** only if the lock is free, and the folder holds nothing but `LOCK` and a segment 1 of at most H = 252 bytes without a valid created record. Either may be missing. The check comes before anything in the folder is created or deleted, so a refused creation changes nothing either. Anything else, or one byte more, is refused, even if every record in the file is unreadable.

*Why this can't erase a vote.* A node runs only with proof of creation, so its first vote is in a later record. That record is synced before the vote leaves (K1), so by then segment 1 is longer than H, or a later segment exists. No refused start can shorten a file (K11). Without N3, a damaged log would look like an unfinished creation.

**N1. Fingerprint.** The CRC32C of cluster id, format version and sorted member ids, shown as 8 hex digits. All fields are little-endian: cluster id (8 bytes), format version (2), then every member id (8 each). Nodes and clients compare it on every connection. If it differs, the connection is closed with a clear error on both sides.

- It is a detector, not a safety rule. If nodes 1 and 2 are created with members {1,2,3} and nodes 3 to 5 with {1,2,3,4,5}, each group has a majority of its own list, and each can elect a leader without the other. N1 only makes this visible when the groups meet.
- A mismatch never stops a running node. Closing a connection is the same as losing messages. Otherwise one stray node could stop a healthy cluster.
- The creation command prints it, and the documentation says to compare it on all nodes before the first start. Only that step catches the mistake before it does harm.
- It is part of a client's configuration, next to the addresses. Every `crabctl` call is a new process, so learning it from the first node would notice nothing.

**N2. Node ids on connections.** The handshake names the node id. The core ignores a message that isn't addressed to it or doesn't come from a member, and counts votes and answers per node id (section 5). Without it, an address list that points id 3 at node 2's address would let one node's vote count as two.

Addresses are never stored, so a node can move to another address.

### 13.9 Refusing to start

A refused start has its own exit code. There is no repair command and no `--force`.

| Exit code | Meaning |
| --- | --- |
| 20 | Refused to start: the data folder can't be trusted, or isn't this node's |
| 21 | Storage failed (K2), while starting or running. A restart is allowed, and K3 applies |
| 22 | The core stopped (section 6.3). Don't restart automatically |

Every refusal prints: the reason, the file, the byte offset, the record number, what was expected and what was found, the last good index and term, and why the node doesn't go on: it may have promised something that it can no longer prove. Then the next steps: keep the folder, check that a majority of the cluster runs, and never start this node id with an empty or copied folder.

| # | Reason | Message (first line) |
| --- | --- | --- |
| F1 | Folder missing or empty | `no data in <folder>. If the create command never reported success for this node, run it. If it ever did, this node's data is gone: don't create it again` |
| F2 | `LOCK` missing | Log valid: `LOCK is missing but the log is complete. Make sure that no process uses this folder, then create an empty file named LOCK`. Otherwise: the reason that the log gives |
| F3 | Lock held | `another process is using <folder>` |
| F4 | No proof that creation finished | Creating again is allowed (N3: nothing but `LOCK` and a segment 1 that is missing, or is at most 252 bytes and has no valid created record): `creation didn't finish. If the create command never reported success, run it again. If it ever did, this node's data is gone: don't create it again`. Otherwise: `the start of segment 1 is damaged or isn't a crabraft log. This node may have been used, so it can't be created again` |
| F5 | Unknown format: the first header has a right checksum, but another magic number or format version | `<file> has format <a>, this program needs <b>` |
| F6 | Other identity | `this folder belongs to node <a> of cluster <b> with members <c>, but the configuration says ...` |
| F7 | Segment missing | `segment <id> is missing or its header is damaged` |
| F8 | Damage before the end of the log | `record <seq> is damaged, but valid data follows it` |
| F9 | Record can't be decoded | `record <seq> has a right checksum but an unknown type or content` |
| F10 | Records contradict each other | `record <seq> doesn't follow from the records before it: <which rule>` |
| F11 | Snapshot missing or damaged | `snapshot <number> is missing or damaged` |
| F12 | File can't be read | `reading <file> failed: <error of the system>` |

### 13.10 Documented limits

**What causes a refusal other than a crash.** None of these is repaired:

| Situation | Refusal |
| --- | --- |
| The folder was deleted, or the configuration points to another place | F1 |
| `LOCK` was deleted. On Windows, a power failure soon after creation can also lose its directory entry | F2 |
| The node was started twice | F3 |
| Damage to the header or created record of segment 1 | F4 |
| A log of another version of this program | F5 |
| A file of another program under the name of a segment: it has no valid checksum | F4 for segment 1. For a later one: F7 if the segment before it ends with a link, otherwise F8. *Exception:* at most 202 bytes after a segment without a link look like an interrupted rollover. The file is removed and the node starts, without losing anything of its own |
| A folder copied from another node, or an edited member list | F6 |
| A segment that the log still needs was deleted by hand. On Windows, a power failure during rollover can lose the directory entry of a new segment | F7 |
| Damage to a synced record that isn't the last one, except a segment header or the created record | F8 |
| Damage to the header of a later segment that is in use | F7 |
| A segment was renamed or copied within the folder: its header names another segment | As the row above |
| A fault in this program or in a program that writes the format | F9, F10 |
| A snapshot file was deleted or damaged. On Windows, a power failure can lose its directory entry | F11 |
| A failing disk, or missing file permissions | F12 |

**What isn't detected:**

| Situation | What can happen |
| --- | --- |
| Everything from some record to the end of the last segment is damaged or missing, and no valid record follows. The same for the last full segment, if a crash during rollover left a next segment with a torn header, or with an old one from an earlier attempt | Recovery takes it for an unfinished write and cuts it. If it had been synced, entries, term or vote are forgotten. A single node can't notice this |
| An older copy of the node's own folder is restored | Later votes and entries are gone: a second vote in one term, or a committed entry lost |
| The same node id runs on two machines, each with its own folder | Two votes in one term. The lock covers one folder only |
| Nodes are created with different member lists | Two groups can each elect a leader (N1) |
| Two clusters have the same cluster id and members | Their fingerprints are equal |
| Creation is repeated after the files were lost | The node forgets its votes. The command and the documentation say: never create a node again if it ever reported success. On Windows a power failure can lose files of a used node, which then looks like an unfinished creation. That is why the messages of F1 and F4 ask whether creation ever reported success |
| The sync of the folder or of its parent failed during creation, and creation was repeated without deleting the folder | If the file system doesn't repeat the failed sync, a name can be missing after a power failure. After the parent's sync it is the whole folder: F1, and everything the node promised is gone. After the folder's own sync it is the name of `LOCK`: F2. Which file systems behave like this isn't checked |
| The disk or a layer above it reports a sync that it didn't do, or skips writes with unchanged content, or a new length equal to the old one | K1 and K3 don't hold |
| ext4 with `data=journal` | The first sync succeeds and the failure appears at the next one, so a record that was already acknowledged can be the bad one |
| Windows after a failed `FlushFileBuffers` | Unknown. The study behind K2 and K3 covers Linux only |
| A power failure during a write damages other bytes in the same sector | A synced record could be lost, either when the next record is added or when K3 writes the last one again. We assume that every byte is afterwards either old or new |
| After a power failure, a new file shows zeros or old blocks where data was lost | Nothing, as long as segment id, position and number are compared (K7, section 13.6) |

**What the documentation may claim.** A killed process: *tested* on Linux and Windows, once the test exists. A power failure on Linux: *simulated*, and *assumed* that file system and disk honour a sync. A power failure on Windows: record contents are synced, directory entries have no documented guarantee, and a lost segment that the log needs is detected.

**Weakest point.** The first line of the second table. A node whose last records are damaged after they were acknowledged starts normally and has forgotten a promise. The fault model excludes this, so no test can show that it is harmless, because it isn't.

## 14. Crash points

Phase 4 turns this list into tests. At each point, the test does three things where they make sense: a crash before the operation, a crash after it with any part of the unsynced data kept, and the operation returning an error. Each is run with a killed process (the page cache survives) and with a power failure (it doesn't). After a crash, *starts* means: the node starts, and has either the state before the `Ready` or a first part of the new one, and everything it promised. An error always stops the node with exit code 21, unless the table says otherwise.

| # | Operation | Next start after a crash here |
| --- | --- | --- |
| **Normal work** | | |
| WR1 | Write a record | Starts. A torn record is cut |
| WR2 | Sync the segment | Starts. After an error: starts, and K3 writes the record again |
| WR3 | Between two parts of a split `Ready` | Starts with the first part, and with the **new** term and vote. The test uses a `Ready` that raises the term, is split, and has an entry of the new term in its first part |
| **Rollover** | | |
| RO1 | Create the file of k+1 | Starts. k+1 is deleted |
| RO2 | Write its header | Starts. k+1 is deleted |
| RO3 | Sync k+1 | Starts. k+1 is deleted |
| RO4 | Sync the folder (POSIX) | Starts. k+1 is deleted |
| RO5 | Write the link at the end of k | Starts. Torn: link cut, k+1 deleted. Complete: k+1 is used |
| RO6 | Sync k | As RO5 |
| RO7 | First record in k+1 | As WR1 |
| **Own snapshot** (Phase 8) | | |
| SN1 | Create the snapshot file | Starts. The file is deleted |
| SN2 | Write it | Starts. The file is deleted |
| SN3 | Sync it | Starts. The file is deleted |
| SN4 | Sync the folder (POSIX) | Starts. The file is deleted |
| SN5 | Write the snapshot record (compact) | Starts with the old or the new position |
| SN6 | Sync the segment | As SN5 |
| SN7 | Delete the old snapshot file | Starts. An error is only reported |
| SN8 | Delete an old segment | Starts. After a power failure, any of the deleted segments may be back, in any combination. An error is only reported |
| **Received snapshot** (Phase 8) | | |
| IN1 | Create the received file | Starts. The file is deleted |
| IN2 | Write it, in several parts | Starts. The file is deleted |
| IN3 | Sync it | Starts. The file is deleted |
| IN4 | Sync the folder (POSIX) | Starts. The file is deleted |
| IN5 | Write the snapshot record (install) | Starts with the old log or with the snapshot |
| IN6 | Sync the segment | As IN5 |
| IN7 | Write the entries of the same `Ready` | Starts with the snapshot, with or without the entries |
| IN8 | Delete a file that the core didn't need | Starts. An error is only reported |
| **Recovery, step two** | | |
| RE1 | Cut a leftover k+1 to length 0 | Starts, same result |
| RE2 | Sync k+1 | Starts, same result |
| RE3 | Delete k+1 | Starts, same result. If the deletion doesn't survive, an empty k+1 is there: it is removed again |
| RE4 | Sync the folder (POSIX) | Starts, same result |
| RE5 | Cut the broken tail | Starts, same result |
| RE6 | Write the last record again | Starts, same result |
| RE7 | Sync the touched segments | Starts, same result |
| RE8 | Delete old segments and unused snapshot files | Starts, same result. An error is only reported |

**Creation** has its own table, because a power failure can remove what isn't synced yet. "F1 or F4" means that both are right. Creating again is allowed wherever the refusal is F1 or F4.

| # | Operation | Next start after a killed process | Next start after a power failure |
| --- | --- | --- | --- |
| CR1 | Make the folder | F1 | F1 |
| CR2 | Create `LOCK` | F1 without the file, F4 with it | F1 or F4 |
| CR3 | Delete an unfinished segment 1 (only when creating again) | F4 | F1 or F4 |
| CR4 | Create segment 1 | F4 | F1 or F4 |
| CR5 | Write the header | F4 | F1 or F4 |
| CR6 | Sync segment 1 | F4 | F1 or F4 |
| CR7 | Sync the folder and its parent (POSIX) | F4 | Before it: F1 or F4. After it: F4 |
| CR8 | Write the created record | Torn: F4. Complete: starts | F4, or starts if the whole record reached the disk |
| CR9 | Sync segment 1 | Starts | Before it: as CR8. After it: starts |

On Windows there is no folder sync. After a power failure, F1 and F4 are possible at every point, even after creation has reported success. F2 needs a complete log, so it is possible only once the created record is written (CR8), also after success. After F2, creating again is refused: the log is complete, and the message says what to do.

More tests belong to this list. *A refused start changes nothing:* for every reason F1 to F12, the test builds the situation from section 13.10, starts the node, and compares every byte of the folder before and after. *A deletion that doesn't survive:* after RE3, the test repeats the rollover, adds acknowledged records to the new k+1, and brings the emptied old file back in its place. The node must refuse (F7). *The last record is written again (K3):* the sync fails at WR2, at RO6 and at SN6, one test each. The process restarts without a power failure, the node acknowledges more records, and then the power fails. The node must start with everything it acknowledged. After RO6, the record to write again is the link in k, not the header of k+1.

*Replay from a later segment:* the example in section 13.6, point 6, and the same with a hole that no snapshot covers (F7).

*Random chains:* single crash points don't show what a second or third fault does to the result of the first. A seeded test therefore mixes failed syncs, killed processes, power failures, rollovers, snapshots and deleted segments in long chains, also during recovery. On POSIX, no run may refuse, and none may lose a synced record. On Windows a run may refuse, but never lose a synced record without a refusal.

*Recovery is repeatable:* after a killed process at every RE point, a second recovery gives the same state as an uninterrupted one. After a power failure there, it gives the same state, or the state without the one record that was never synced. "Same result" in the table means this.

**Weakest point.** The list is complete only for the operations that the code really performs. The storage layer must therefore number its own operations, and the test must fail if it meets an operation that isn't in this list, or if a point of the list never occurs.

## 15. Invariants

### 15.1 What they are evaluated on

The checks run after every input and after every step of the order of work. They use four things:

- **The node's state,** from `status()` and `log()`: `role`, `term`, `vote`, `commit`, `applied`, `persisted`, `snap` (snapshot position), `last`, and `entry(i)`.
- **`sm_applied(n)`:** the last index that the state machine of n has applied. The core's `applied` follows only in `advance`, after the clients were answered.
- **`durable(n)`:** term, vote, snapshot position and log that recovery would find if the power failed on node n now. The simulated disk calculates it from the synced bytes. A directory entry counts as durable after the folder sync on POSIX, and on Windows as soon as its file is synced, because losing it there is a documented limit (section 13.10). **If this recovery would refuse while the node runs, that is a violation itself.** During creation, F1 and F4 are the right results.
- **The record:** the simulator's own memory, outside all nodes. It only grows. A crash, a restart or a compacted log removes nothing from it.

| Part of the record | Filled when |
| --- | --- |
| `leader[term]` | A node is seen as leader of that term |
| `vote[node, term]` | A node sends a granted vote. A candidate's vote for itself: as soon as `durable(n)` holds it, because a cluster of one node sends no message |
| `entry[index, term]` = payload and term of the entry before it | An entry is first seen in any log |
| `committed[index].entry` and `committed[index].by_term`, the term of the leader that committed it. The entry's own term can be lower | A leader's commit index first covers it |
| `state[index]` = checksum of the whole state machine, with its sessions | A node has first applied up to that index |
| `session[index]` = client id, sequence number, executed or not, and the answer | A node has first applied a write at that index |

**`state[index]` must be cheap,** because it is needed after every applied entry. The state machine keeps the checksum up to date: it is the wrapping 64-bit sum of one XXH64 per key with its value and one per session with its content. An entry changes at most one key and two sessions, so only those parts are subtracted and added. When a snapshot is installed, and at the end of a run, the sum is calculated from the full content and compared. That finds a snapshot that lacks something, and a mistake in the updates.

If the simulator compared only the current logs, a crash or a snapshot could remove the evidence of a violation. That is why every property below compares a node with the record, not with another node.

### 15.2 The predicates

"Leader" means `role = leader`. `have(n, i)` means `snap.index < i ≤ last`: the entry is in the log, not only in the snapshot.

| Property | Predicate | Evaluated |
| --- | --- | --- |
| **Election Safety** | For every leader n: `leader[n.term] = n.id` | After every input |
| **One vote per term** | For every vote of n in term t, sent or found in `durable(n)`: `vote[n, t]` is empty or the same candidate | Before a message leaves, and after every sync |
| **Elected by a majority** | For every leader n: `vote[v, n.term] = n.id` for a majority of the nodes v | When a node becomes leader |
| **Leader Append-Only** | If n was leader of term t before the input and still is: `last` didn't go down, and every entry i that it had and still has (`have(n, i)`) is unchanged | After every input |
| **Log Matching** | For every n and every i with `have(n, i)`: `entry[i, entry(i).term]` equals the payload of `entry(i)` and the term of the entry before it | For every new entry in a log |
| **Leader Completeness** | For every leader n and every i with `committed[i].by_term < n.term`: `i ≤ n.snap.index`, or `n.entry(i) = committed[i].entry` | When a node becomes leader, for all i. When an entry is first committed, for all current leaders of higher terms |
| **State Machine Safety** | When n applies entry e at i: `committed[i].entry = e`, and afterwards the checksum of its state machine equals `state[i]`. When n installs a snapshot at i: the same comparison with `state[i]` | At every apply and install |
| **Order of indexes** | `snap.index ≤ applied ≤ commit ≤ last` and `persisted ≤ last` | After every `advance` |
| **Commit order** | Between two restarts, `term`, `snap.index`, `applied` and `commit` never go down. For every i ≤ `commit` with `have(n, i)`: `entry(i) = committed[i].entry` | After every input |
| **Apply order** | The next applied index is `sm_applied(n)` + 1. Installing a snapshot at i sets `sm_applied(n)` to i | At every apply |
| **Stored state** | Term, vote, snapshot position and log of n equal `durable(n)` | Directly before every `advance`. In `advance` itself, a node without peers can become leader and append its no-op |
| **Session order** | When n applies a write of client c with number k at index i. If it was executed: k is higher than every number of c that was executed at a lower index, according to `session`. If `session[i]` already exists: client, number, "executed or not" and answer are the same | At every apply |
| **Restart** | After a start of n: term, vote, snapshot position and log equal the last `durable(n)` from before the node ended, or that state with the one record that was being written (K4). If n ends again during recovery, both stay allowed | After every start except the first |
| **Recoverable** | The first step of recovery on `durable(n)` doesn't refuse | After every sync, except during creation |
| **Read freshness** | When a read is answered: `sm_applied(n)` is at least the highest index in `committed` at the moment when the read arrived | At every answer |

The promises of section 7.3:

| Promise | Predicate | Evaluated |
| --- | --- | --- |
| **C1** | For every message m that n sends: `m.term = durable(n).term`, and the row for m in the table "What each message claims" holds on `durable(n)`. For entries, index and term are compared | Before a message leaves |
| **C2** | When n applies entry e at i: `durable(n)` has e at i | At every apply |
| **C3** | When a write whose entry is at i gets the state machine's answer: `sm_applied(n)` ≥ i. "Unknown" doesn't count. When a read is answered: `sm_applied(n)` ≥ its read index | At every answer |
| **C4** | If a candidate counts itself: `durable(n)` has this term with a vote for itself. For a leader: the logs of n and `durable(n)` are equal up to `persisted` | After every input |
| **C5** | For every snapshot reference in a record that is written: the file exists in synced form, with the length and checksum of the reference | Before the record is written |

### 15.3 Compacted logs and restarts

| Property | The log is compacted | The node has restarted |
| --- | --- | --- |
| Election Safety, One vote per term, Elected by a majority | Not affected | The record keeps leaders and votes. A second leader or vote after a restart is found |
| Leader Append-Only | Only entries still in the log are compared. The others were compared while they were there | The node is no longer leader, so there is nothing to compare. Lost entries are found by Stored state and by C1 before the restart |
| Log Matching | The first entry after the snapshot is compared using the snapshot's term as "the term before it" | The recovered log is checked like a new one |
| Leader Completeness | An index inside the snapshot counts as present. State Machine Safety has checked that the snapshot has the right content | The record keeps the committed entries |
| State Machine Safety | The checksum covers what the entries no longer show | The state machine is rebuilt and checked again at every index |
| Commit order | Only entries in the log are compared | `commit` and `applied` start again at the snapshot index. `term` must be at least `durable(n).term` from before the crash |
| Apply order | `sm_applied(n)` starts at the snapshot index | The same: the state machine starts from the node's snapshot, or from nothing, so the first applied index is the snapshot index plus 1 |
| Session order | The record keeps the numbers when the entries are gone | The node applies the same entries again. An index that is in `session` already is compared with its row and isn't a second execution |
| C1 to C5 | `durable(n)` includes the snapshot position. An index inside it counts as stored | `durable(n)` is what the restart begins with |

**Why Log Matching can be checked without comparing two logs.** If an index and a term always belong to the same payload and the same preceding term, then two logs that share an entry also share the one before it, and so on to the start. That is the property itself, and it also covers logs that never existed at the same time.

**Order of checks.** After an input, these predicates are checked first, then the result of the input. A stop by section 6.3 is therefore reported after the property that was violated.

**Weakest point.** The record believes the first node that shows an entry as committed. If that first node is wrong, the violation is reported at the second one, which may be right. The report must therefore show both nodes and the events that led to both entries. The predicates also say nothing about clients: only the linearizability checker sees a wrong answer.

## 16. Rule table

"Sweep" means random seeds with all invariants. "Script" means a test with a fixed order of events. Mutants are defined in section 17.

### 16.1 Raft

| Rule | Section | Test | Mutant | Phase |
| --- | --- | --- | --- | --- |
| R1 One vote per term, stored before the reply | 8.2, 7.3 | Sweep: One vote per term, Election Safety, C1. Script: a voter crashes after the sync, and a second candidate asks | M2, M5 | 2 |
| R2 Refuse a candidate whose log is less up to date | 8.2 | Unit test of the comparison: term first, then index. Sweep: Leader Completeness | M15 | 3 |
| R3 Higher term: become a follower. Lower term: refuse | 6.1 | Unit test for every row of 6.1. Script: late votes and late replies. Sweep: Elected by a majority | M1, M22 for lower terms. None for a higher term: a node that ignored it would only fall behind, and the unit test checks every row | 2 |
| R4 Commit by counting only entries of the own term | 10.1 | Script: Figure 8 | M3 | 3 |
| R5 No-op at the start of a term | 8.1, 12.1 | Script: a read before the no-op is committed, with a majority that answers the round without having stored the no-op. Script: an old entry is committed without a client | M14, M28 | 3, 5 |
| R6 Remove entries only from the first real conflict | 9.2 | Script: a delayed heartbeat, and a delayed, shorter message (M8). Sweep: Log Matching, Commit order (M4) | M4, M8 | 3 |
| R7 The follower's commit index is limited by what the message covers | 10.3 | Script: a heartbeat with a leftover entry. Sweep: Commit order | M9 | 3 |
| R8 `match` never goes down; replies from other terms are ignored | 9.4, 6.1 | Unit test: replies in every order. Sweep | M22 for the replies. None for `match`: a lower value only causes entries to be sent again, because the commit index never goes down | 3 |
| R9 Only rounds that started after the read count | 12.1 | Script: a paused leader and a delayed reply | M6, M10 | 5 |
| R10 Sessions are part of the state machine and of every snapshot | 9.5, 11.3 | Script: a duplicate before the first copy is applied (Phase 5), and after an installed snapshot (Phase 8). Script: the first copy of a write arrives after the client's next write was executed, and isn't executed any more. Sweep: State Machine Safety, Session order | M7, M11, M29 | 5, 8 |

### 16.2 Exceptions to the term rule

| Rule | Section | Test | Mutant | Phase |
| --- | --- | --- | --- | --- |
| X1 A pre-vote is always answered and changes nothing | 6.1 | Script: every reason to grant or refuse. Script: one node is cut off, and the only node that can win needs the pre-vote of a node without the switch. Sweep with mixed switches: a leader within the limit | None: it affects only how fast a leader is found. The script with the cut-off node must fail without it. The mixed sweep can't, because the healed period cuts no node off. If the nodes with the switch are a majority, they can elect one of their own. If they aren't, they never lead, so the best log is on a node without the switch, and that node needs no pre-vote | 2 |
| X2 A pre-vote reply with a lower term counts only as a pre-vote | 6.1 | Script: a majority of pre-votes without real votes gives no leader | None: no state is changed. The script fails if the reply does more | 2 |
| X3 A vote request is ignored while a leader is heard | 6.1 | Script: a returning node doesn't depose the leader. Count of unneeded elections with the switch on and off | None: the same as a lost message, so nothing can break safety | 2 |
| X4 A message from an old leader gets an answer | 6.1 | Script: a node with a higher term returns, switch on. The leader steps down, and the cluster elects one again | None: it affects only progress. The script fails without the answer | 2 |

### 16.3 Log and recovery

| Rule | Section | Test | Mutant | Phase |
| --- | --- | --- | --- | --- |
| K1 Sync before the message | 7.3, 13.3 | Sweep and crash points WR1, WR2: C1, Stored state | M5, M21 | 4 |
| K2 A failed sync, write or file creation stops the node | 13.3 | Every crash point, with an error | M16 | 4 |
| K3 Write the last record again at the start | 13.7 | Script: failed sync at WR2, at RO6 and at SN6, each followed by a restart, acknowledged records and a power failure. Random chains | M12 | 4, 8 |
| K4 One record per sync | 13.4 | Crash points WR2 and WR3. Script: a node starts again with a smaller `record_bytes`, and its log has records above the new value. It must start with all of them | M18, M26 | 4 |
| K5 Cut the tail, refuse the middle | 13.6 | Script: damage in every record, once each, in five states: one segment, a leftover k+1 without a link (header valid, and header torn), a link with a k+1 that holds only its header, a used k+1 | M17, M23, M24 | 4 |
| K6 Length checks | 13.2 | Unit test: zeros at the end, lengths 0, 49 and above the maximum, a changed length | None: with segment id and position in the record, zeros are refused for more than one reason, so no single change can be seen. The unit test checks each condition alone | 4 |
| K7 Segment id, position and number in each record | 13.2, 13.6 | Script: a torn record whose client data is a copy of a record. Script: old blocks of a deleted segment, as described in `simulation-and-checking.md`, section 7.2 | M20 | 4 |
| K8 Order of a rollover | 13.4 | Crash points RO1 to RO7, and RE1 to RE4. Script: a deletion that doesn't survive (M25). Script: `segment_bytes` is raised between two starts, and the unsynced header of k+1 shows the one of an earlier attempt, with a lower number. The node must start with all acknowledged records. Random chains that change `segment_bytes` and `record_bytes` at restarts | M19, M25 | 4 |
| K9 Refuse a missing, empty or unfinished folder | 13.6 | Refusals F1 and F4 | None: the refusal test checks the rule itself | 4 |
| K10 Lock before reading | 13.3 | Two processes on both systems. Refusals F2 and F3 | None: the same reason as K9 | 4 |
| K11 Decide first, then change | 13.6, 13.7 | Every refusal: all bytes of the folder are compared. Script: replay from a later segment (Phase 8) | M13 | 4, 8 |

### 16.4 Identity

| Rule | Section | Test | Mutant | Phase |
| --- | --- | --- | --- | --- |
| N1 Compare the fingerprint on every connection | 13.8 | Two nodes, and a client and a node, with different member lists: the connection closes, both keep running | None: a detector, not a safety rule | 7 |
| N2 Messages and votes belong to node ids | 5, 6.2, 13.8 | Unit test: the same node answers twice. Handshake test with a wrong address | None: the unit test checks the count itself | 2, 7 |
| N3 When creation may be repeated | 13.8 | Every crash point CR1 to CR9, then creation again. A used folder without `LOCK`: refused, and no file is created. A used log with every record damaged: the start is refused, and creating again afterwards is refused too | M13 | 4 |

### 16.5 Other behaviour that needs a test

| Rule | Section | Test | Mutant | Phase |
| --- | --- | --- | --- | --- |
| P1 Installing a snapshot keeps the entries after a matching one | 9.5 | Script: case b with acknowledged entries above `index` and a commit index below it, then an election. Unit test for the cases a and c. The sweep reports how often a, b and c occurred, and fails if a or c never did. Case b needs an old batch that arrives during a transfer, which random runs rarely produce, so the script covers it | M27 | 8 |
| P2 A leader without a majority steps down | 8.4 | Script: a cut-off leader is a follower within 2*E* ticks, in the same term, and its waiting reads fail. Rejections alone keep a leader in office | None: it affects only progress. The script fails without it | 2, 5 |
| P3 The node stops when safety is broken | 6.3 | Unit test for each of the three cases: `Stopped`, no message leaves, and every later call returns the same error | None: a right run never gets there. The unit test checks the stop itself | 2, 3, 8 |

D1 to D5 (determinism) and T1 to T7 (honest tests) belong to `simulation-and-checking.md`. This design supports them with a seed as the only source of randomness (section 4), no maps with random order, and `status()` and `log()` for the record.

**Weakest point.** Thirteen of the 31 rules have no mutant, or none for a part of them. For those, the only evidence that a test works is that it was seen failing once, so the ticket for each must ask for that.

## 17. Mutants

Each mutant is one change to code that is otherwise right. *Must be caught by* names what has to catch it: a script, because random runs reach the situation too rarely, or a sweep. A script and a sweep may both be named; then each must catch it.

| # | Exact change | Fault it needs | Expected detector | Must be caught by |
| --- | --- | --- | --- | --- |
| M1 | 6.1, row 8: a candidate counts a granted `VoteReply` with a lower term | It loses an election, starts the next one, and an old vote arrives late | Elected by a majority. Election Safety fails only if another candidate also wins that term | Script and sweep |
| M2 | 8.2: remove condition 1 for followers and pre-candidates. A new vote replaces the old one | Two candidates in one term | One vote per term, C1 if both votes are in one `Ready`, Election Safety | Sweep |
| M3 | 10.1: remove "entry N is from the leader's current term" | Figure 8 | S1's commit index at step c, then Leader Completeness when S5 is elected in step d | **Script** (Figure 8) |
| M4 | 9.2, step 2: at a conflict, keep our entry and go on with the next one | A leader replaces entries of an earlier one | Log Matching, Commit order or Leader Completeness, whichever is reached first | Sweep |
| M5 | 7.3: the caller, `crabraft-node`, swaps steps 2 and 3 | None for C1. A crash between the two for a visible failure | C1 | Sweep |
| M6 | 12.1: `read_index` puts the read into `reads` at once, with the commit index as read index | A replaced leader that still believes it leads | Read freshness, checker | Script and sweep |
| M7 | 11.2: a write with the last sequence number is executed again | A duplicated client message | Test of duplicates, checker | Script and sweep |
| M8 | 9.2: before step 2, remove all entries after `prev_index`, and lower `persisted` as step 2 does | A follower has stored entries 4 and 5. (i) A delayed heartbeat with `prev_index` 3. (ii) Its commit index is 5, and a delayed message brings only entry 4 | (i) Stored state: the disk still has 4 and 5. (ii) Order of indexes: `commit` is above `last` | Script for both, and sweep |
| M9 | 10.3: use our last index instead of `covered` | A leftover entry and a message that doesn't reach it | Commit order, then State Machine Safety | Script and sweep |
| M10 | 12.1: the round of a read is the last round, without + 1 | A leader that was confirmed, paused, replaced, and gets a read right after it wakes up. The read is answered in the next `Ready`, because its round is already confirmed | Read freshness, checker | **Script** (paused leader) |
| M11 | The snapshot is written without the session table | A duplicate after an install or a restart | State Machine Safety (checksum of the state), checker | Script and sweep, Phase 8 |
| M12 | 13.7: leave out step 3, keep step 4 | A failed sync at WR2 or RO6, a restart, an acknowledgement. A kill alone isn't enough: the pages are still unwritten, so the sync works | *Stored state*, at the start | Script |
| M13 | 13.6 and 13.7: cut the broken tail before point 7 is checked | A used node with everything from the created record on damaged | Comparison of all bytes before and after a refused start | Script |
| M14 | 12.1: the read index is the commit index | A new leader gets a read before its no-op is committed, and a majority answers the round of the read **without having stored the no-op**: the batch with the no-op is lost, and a later heartbeat arrives. If the no-op arrives with that round, it is committed in the same step, and the mutant gives the right answer | Read freshness, checker | Script and sweep |
| M15 | 8.2: remove condition 2 | A candidate without a committed entry, with the switch off or mixed. With the switch on everywhere, the pre-vote usually stops it first | Leader Completeness | Sweep |
| M16 | 13.3, K2: after a failed sync, sync again and go on if that succeeds | A failed sync | C1 | Script and sweep |
| M17 | 13.6, point 4: always cut at the first broken record | Damage to a synced record that isn't the last one | Refusal F8 is expected, but the node starts | Script |
| M18 | 13.4: write all parts of a split `Ready`, then sync once | A power failure after the last write and before the sync, which keeps only a later part | Crash point WR2: the node refuses after an ordinary crash | Script |
| M19 | 13.4: write and sync the link before k+1 is created | A crash between the two | Crash points RO1 to RO4: the node refuses after an ordinary crash | Script |
| M20 | 13.6, point 4: the search accepts a record with a right checksum without comparing segment id, position and number | A torn record whose client data is a copy of a record | The node refuses after an ordinary crash | Script |
| M21 | 5: `persisted` isn't lowered when entries are replaced | A leader replaces synced entries | C1, because the reply claims entries that weren't written. Then Stored state | Sweep |
| M22 | 6.1, row 8: a leader handles an `AppendReply` with a lower term like one of its own term | A former leader leads again and gets old replies | An impossible round (section 6.2) | Sweep |
| M23 | 13.6, point 4: the search is skipped when k+1 exists | A damaged record in the middle of k, and a leftover k+1 with a torn header. With a valid header, the comparison of numbers refuses too, so the mutant would survive | Refusal F8 is expected, but the node starts without acknowledged records | Script |
| M24 | 13.6: a sequence number of a leftover k+1 that is too high doesn't lead to a refusal. Two versions, and each must be caught: (i) point 5 doesn't compare it; (ii) point 5 treats a number that is too high like a broken header, as it does with one that is too low | The last record of k is damaged, and a leftover k+1 exists. Example: record 11 is damaged, the last valid one is 10, and the header of k+1 has number 13 | As M23 | Script |
| M25 | 13.7, step 1: k+1 is deleted without being emptied | A restart during a rollover, a repeated rollover, acknowledged records in the new k+1, and a deletion that doesn't survive | Refusal F7 is expected, but the node starts without acknowledged records | Script |
| M26 | 13.4: every part of a split `Ready` except the last carries the old term and vote | A crash at WR3, with a new term and an entry of it in the first part | Crash point WR3: the node refuses (F10) after an ordinary crash | Script |
| M27 | 9.5: case b is handled like case c | A transfer for index 7 runs. Meanwhile the follower stores and acknowledges 8 to 10, and its commit index is still below 7 | Script: its last index after the install is still 10. Leader Completeness after an election | Script |
| M28 | 8.1, step 4: no entry is appended. `noop` is the last index | An entry of an older term on a majority, and no client | Script: the entry is committed within the limit | Script |
| M29 | 11.2: a write with a number lower than the last one is executed too | A client gives up a write, its next one is executed, and then the copy of the first arrives | Session order. The checker can't see it: for it, the first write is unknown and may take effect at any time | Script and sweep |

**Not used as mutants,** because they change nothing that can be seen: counting the own vote or the own entries before `advance` (C4, section 7.3); leaving out the limits on `next` (section 9.3); lowering `match` (R8).

**The term check on a vote request has no mutant.** Leaving it out doesn't break Election Safety in this design. A reply always carries the voter's own term, so a candidate that asked with a lower term steps down instead of counting the vote. The check that matters is on the reply, and that is M1.

`simulation-and-checking.md` adds the mutants of the simulator and the checker, and fixes the seed lists. A mutant that isn't caught by the test named here is a finding, even if another test catches it.

**Weakest point.** The expected detectors are predictions. The campaign in Phase 6 must record which detector fired first, and correct this table where a prediction was wrong.

## 18. Alternatives considered

| Alternative | Why not |
| --- | --- |
| Term and vote in a file of their own, replaced by rename | Two files to keep in order, and no documented durability for the rename on Windows |
| Term and vote in two alternating slots | Works, but adds a second format and a second recovery path |
| Writing every vote twice, with two syncs | Protects against damage in a short window that the fault model excludes, and costs a sync per vote |
| The leader sends before its own sync (dissertation §10.2.1) | Rejected by author: a readable core comes first. One rule holds for every role |
| Getting damaged entries back from other nodes | Changes the consensus protocol |
| Always cutting at the first broken record | Drops acknowledged entries |
| Syncing again after a restart without rewriting | The pages may count as clean, so the sync may do nothing |
| A repair command or `--force` | Rejected by author: an operator could break a promise that the node made |
| No PreVote and CheckQuorum | Rejected by author: a cut-off leader would keep its clients waiting forever |
| Never deleting segment 1, because it holds the created record | One segment of up to 8 MiB stays forever, and recovery must accept a hole after it. The header of a later segment proves the same (section 13.6, point 7) |
| Syncing the folder after every deleted segment, and refusing every gap | Doesn't work on Windows, and a failed sync would stop a node over a file it no longer needs |
| A heartbeat message of its own | A second rule for moving the commit index |
| Several unanswered batches per peer | Faster on slow links, but it needs a window per peer. The benchmarks decide whether it is worth it |
| The core carries snapshot bytes, whole or in chunks | One frame is too small for a snapshot, and chunks add transfer state to both roles |
| Ignoring evidence that safety is broken | A node that may be wrong would go on voting and serving reads |
| Reads through the log | A log entry and a sync for every read, and a second read path to check |
| Holding a read until the no-op is committed (dissertation §6.4) | A second list of waiting reads. The bound in section 12.1 gives the same guarantee |
| Voting in a term whose leader is known, as in the paper | Useless for the candidate, and needs one more field |
| Events inside `Ready` for traces | The caller already sees every input and output, and can read the state |

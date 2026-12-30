# Simulation, checking and mutants

- Author: Maulik Gupta
- Status: Accepted
- Date: 2026-12-24

This document defines how crabraft is tested: how a whole cluster runs inside one program from one number, which faults it meets, what is checked while it runs, how the clients' view is judged, and how we show that these tools notice a broken Raft. Its companion, [`raft-core.md`](raft-core.md), defines the behaviour that is tested. "Raft design" means that document, and "FDB paper" means Zhou et al., *FoundationDB: A Distributed Unbundled Transactional Key Value Store* (SIGMOD 2021).

Rules are numbered D1 to D5 (determinism) and T1 to T7 (honest tests). Section 15 lists them all. `M` numbers are mutants of the product, defined in the Raft design. `H` numbers are mutants of the test tools, defined in section 16.

## 1. Overview

A run starts from a **schedule**: a list of faults and client operations with their times. The simulator creates a cluster, plays the schedule in virtual time, ends all faults, and demands that the cluster works again. After every step it compares the nodes with its own record. At the end, the checker decides whether the answers that clients got can be explained by one simple key-value store.

```text
 seed ──► settings + schedule ──► simulator ─────────────────────────────► result of the run
                                    │  virtual time, one event at a time
                                    │
             ┌──────────────────────┼──────────────────────┐
             ▼                      ▼                      ▼
      network (section 5)    nodes 1..n               clients (section 11)
      cut, lose, delay,      ┌───────────────────┐    rules for repeats and
      double, hold           │ crabraft-node     │    unknown results
                             │  core, kv, storage│           │
                             └────────┬──────────┘           ▼
                                      ▼                   history ──► checker
                             simulated disk (section 7)              (section 12)
             │                      │
             └────► record and checks after every step (section 9)
             └────► trace and its hash (section 10)
```

Everything inside `crabraft-node` is the code of the real server. Everything around it is replaced.

## 2. The problem, goals and non-goals

A test tool can fail without anyone noticing. A simulator may run code that the server doesn't use. A sweep may promise partitions that never cut a message. A checker may give up and count that as a pass. Each of these makes the results look better. So this design has two jobs: finding bugs in the product, and showing that the tools would find them.

Goals:

1. Consensus, storage, state machine, the order of work and the client's rules are the same code in simulation and in the server. What the simulation doesn't cover is listed.
2. The same schedule gives the same run on Windows and Linux.
3. Every failure can be repeated from one line, and shrunk to a schedule that says when it no longer tests what it was made for.
4. A run passes only if it ends in one of the ways that section 8.5 calls a pass. Everything else fails, or is counted against a limit that was written down before.
5. Every kind of fault, every property and every tool is shown to work, by a count or by a mutant that it catches.

Non-goals for v0.1.0: measuring speed in simulation; simulating tokio, TCP or the operating system; choosing schedules by code coverage; checking all possible schedules; damage to synced data, faults during creation, and Windows directory rules in cluster runs (the storage tests cover these three); operations on several keys.

**Weakest point.** Random schedules show the presence of bugs, never their absence. A pass means: this many runs, with these counts, found nothing.

## 3. Which code runs where

| Code | Crate | Simulation | Server |
| --- | --- | --- | --- |
| Consensus | `crabraft-core` | yes | yes |
| State machine, sessions, the client's rules | `crabraft-kv` | yes | yes |
| Log format, rollover, creation, recovery | `crabraft-storage` | yes | yes |
| Order of work, creation and start of a node, the requests that wait for an answer | `crabraft-node` | yes | yes |
| Simulated disk | `crabraft-storage` | yes | no |
| Clock, network, schedule, record, workload, minimizer | `crabraft-sim` | yes | no |
| Histories, sequential model, checker | `crabraft-check` | yes | recorded histories only |
| Real file operations and the folder lock | `crabraft-storage` | **no** | yes |
| Encoding of messages, frames, TCP, handshake, tick timer, configuration, exit codes | `crabraft-server` | **no** | yes |

The simulator can't vouch for the last two rows. The real file operations are covered by contract tests (section 7.6). The rest is covered by unit tests, turmoil, tests with real processes, and Maelstrom.

### 3.1 The shared loop

The order "write, sync, send, apply, answer, advance" (Raft design 7.3) is the contract that most of the safety argument rests on. If the simulator, the server and the Maelstrom adapter each had their own loop, the tests would prove it only for the simulator's copy. So the loop is its own crate, `crabraft-node`. It is synchronous and has the same bans as the simulator: no clock, threads, files, network or hash maps.

A node object is given two things from outside:

- **Files:** the file operations of section 7.1.
- **Exit:** two functions, "send this message" and "give this answer to that client".

| Call | Meaning |
| --- | --- |
| `create(files, identity)` | Creates a node folder (Raft design 13.8) |
| `start(files, config, seed)` | Lock, recovery, then the core. Returns a node object, a refusal, or a storage error |
| `enqueue(input)` | A message, a client request, or from Phase 8 a received snapshot or the end of an outgoing transfer. It only waits in the queue |
| `tick()` | Remembers that a tick is due. Two missed ticks count as one |
| `step(exit)` | Does **one** step of work and says which |
| `status()`, `log()`, `state()` | Read-only views of the core and the state machine |

One `step` is one of these:

| Step | Content |
| --- | --- |
| Feed | One waiting input goes to the core. The step returns what the core answered, for example "ignored: malformed". Answers that need no `Ready` leave at once, see below |
| Store | One log record is written and synced, with a rollover if it is needed |
| Send | All messages of the `Ready` go to the exit |
| Apply | One entry, or one snapshot, goes to the state machine |
| Answer | All answers that follow from the applied entries and the safe reads go to the exit, and so do the failed reads of the `Ready` |
| Advance | The `Ready` is finished. If the node stopped being the leader, "unknown" goes to every client whose write waits |
| Idle | Nothing to do |
| Ended | The node has stopped, with the reason. Every later call returns the same |

**The order of inputs** is part of the loop, because the Raft design (7.4) needs it. When no `Ready` is open, the loop notes how many inputs are waiting. It feeds exactly those, then the due tick if there is one, and then works through every `Ready` until the core has no more. Inputs that arrive in the meantime wait for the next round. So a tick is never starved by a steady flow of messages, and a waiting heartbeat is always handled before the tick that could start an election.

The test for it is a unit test of `crabraft-node`: a heartbeat waits, a tick is due, and this tick would reach the election timeout. There must be no election. The loop can only order what it knows, so the server enqueues everything that it has received before it calls `tick` and `step`. Phase 7 tests that.

**The loop owns the waiting requests.** It keeps each write under its pair of index and term, and each read under its `ReadId` (Raft design 11.4). *Not the leader* is answered in the *Feed* step in which `propose` or `read_index` refuses. *Unknown* for a write is answered in the *Feed* or *Advance* step in which the node stops being the leader. Failed reads are exactly those that the core reports in `failed_reads`, and they are answered in the *Answer* step (Raft design 7.3). A read that was already safe isn't among them and still gets its value. So all answers that the checker judges come from the code of the server.

**From Phase 8,** the loop also does the work around snapshots (Raft design 6.4), with three more steps: *Receive* writes and syncs a finished transfer and then feeds its message; *Compact* writes and syncs a snapshot of the own state machine and calls `compact`; *Clean up* deletes the files that nobody needs any more. *Compact* and *Clean up* begin only at the end of a round, before the next inputs are fed: no `Ready` is open, and the core has no work left for one. The exit gets a third function, "start this transfer".

**The loop knows which transfers are running.** There is at most one per peer (Raft design 6.4). Every "start this transfer" is followed by exactly one input "the transfer to peer p has ended", with *done* or *failed*, also if the receiver gives up or the checksum is wrong. The only exception is a sender that has itself ended or restarted: a new node object begins without running transfers. Until this input comes, the loop drops every further request for the peer, and *Clean up* deletes no snapshot file that the transfer reads. *Done* means only that the transfer is over, not that the peer has installed the snapshot. So the loop frees the peer in both cases, and the next rejected heartbeat starts a new transfer if the peer still needs one.

**Two inputs are handled differently from the others.** Both wait in the queue like every input and keep their place in the order.

- *The end of an outgoing transfer* never reaches the core. When its turn comes, the *Feed* step frees the peer, and that is all it does.
- *A received snapshot* is handled by a *Receive* step in place of a *Feed* step. It writes and syncs the file, and then passes `InstallSnapshot` to the core.

The simulator calls `step`, looks at everything, and calls `step` again. The server calls `step` until it returns *Idle* and then waits for input. It runs the loop on one thread of its own.

**Weakest point.** The server's design is now bound to a synchronous loop: one slow sync blocks the node, and there is no way to send while a sync is running. That is what the Raft design demands for v0.1.0, but a later version that sends before its own sync would have to change the crate that everything depends on.

## 4. The simulator

### 4.1 Time and events

Time is a `u64` count of **units**. A normal tick is 1,000 units. There are no fractions and no floating-point numbers.

Waiting events are kept in a `BTreeMap` with the key (time, number). Every event gets the next number when it is created, so two events at the same time have a fixed order: the one created first comes first. The simulator takes the first event, sets the time to it, handles it completely, and takes the next.

Kinds of events: a message arrives; a node's tick; a node's sync time is over; an entry of the schedule begins or ends; a client's timer; a step of the run's end (section 8.3).

A run has a **maximum number of events**. Reaching it fails the run. This finds endless loops without looking at a real clock.

### 4.2 Handling a node

For each node the simulator keeps:

| Field | Meaning |
| --- | --- |
| state | running, paused or down |
| busy until | The end of the current sync |
| tick period | Units between two ticks, 1,000 without skew |
| start number | Grows by one with every start of the node. Tells a crash from an error (section 7.4) |
| node object | Gone while the node is down |

When a running node has work and isn't busy, the simulator calls `step` again and again. After each step it runs the checks of section 9. After the first *Store* step of a `Ready`, the node is busy for its **sync time** *S*, and the simulator goes on with other events. Further syncs of the same `Ready` take no time, even if it is split into several records. From Phase 8, the syncs of the steps *Receive* and *Compact* take no time either: a transfer already has a duration of its own. So the work of one `Ready` takes at most *S*, a value that section 8.3 relies on.

While a node is busy or paused, messages and requests are put into its queue, and ticks only set "a tick is due". While it is down, both are lost.

After a restart, the first tick comes one full period after the start. The first ticks differ (section 6.4) because with equal ones a calm run stays in lockstep, and a tick directly after a heartbeat (section 8.3, second condition) never happens.

Steps without a sync take no time. So a run explores different orders of messages, faults and syncs, but not a slow state machine.

### 4.3 Randomness

All randomness comes from the seed of the run (D1). The generator is ChaCha8 from `rand_chacha`. Its 32-byte key is the seed as 8 little-endian bytes, followed by 24 zero bytes. We build the key ourselves, so that no library decides how a small seed is stretched.

ChaCha has 2⁶⁴ separate streams for one key, and it can jump to any position in a stream. Each purpose has its own stream:

| Purpose | Stream number | Used |
| --- | --- | --- |
| Settings of the run | 1 | In order, before the run |
| Schedule | 2 | In order, before the run |
| Seed for a node's core at its first start | 3 | **Looked up** at the position of the node id |
| One entry of the schedule: first two core seeds, for the restart that it causes and for a possible second one, then its details, for example which unsynced bytes survive | 2⁶³ + the entry's own number | In order, within this entry |
| Network, one per direction of a link | 2⁶² + sender × 2¹⁶ + receiver | **Looked up**, see section 5.1 |

**Why separate streams aren't enough.** The minimizer (section 13) removes entries from the schedule and runs again. Suppose the network drew its choices in turn from one stream. A run with one message less would then give every later message another fate, and the failure would vanish for a reason that has nothing to do with the removed entry. So the fate of a message is looked up by link and time. Everything that the removed entry didn't touch stays as it was.

**The seed of a restart belongs to the entry that caused it.** Only crashes and storage errors end a node, so every restart has exactly one such entry. An entry can end the node a second time, during the recovery after the first end (section 6.2). Both seeds are always drawn, even if there is no second end, so that the numbers after them never move. If the seed came from the start number instead, removing one crash would renumber all later starts of the node and change their election timeouts. The start number only tells a crash from an error (section 7.4).

A script has no schedule (section 6.5). It numbers its crashes and storage errors from 0, in the order in which they happen, and uses the same streams with these numbers.

The core draws its election timeouts in turn from its own generator (Raft design 4). There a removed event can still shift later timeouts, but only on the same node and only until its next restart.

**Drawing from a range.** A number below *n* is the upper 64 bits of the 128-bit product of a random `u64` and *n*. It always uses exactly one `u64`. The result is not perfectly even: a value can be more likely than another by at most *n* in 2⁶⁴. That doesn't matter for tests. The usual correction draws again in rare cases, and then the number of draws would vary.

**Weakest point.** The simulator is single-threaded and gives every step a definite order. Bugs that come from real parallel work inside the server, for example between its network tasks and the node's thread, can't appear here.

## 5. The network

### 5.1 The way of a message

A message enters the network when the node gives it to the exit. Clients use the same network, with addresses from 1,001 up. The checks come in this order:

1. **Cut?** If the link from sender to receiver is cut at this moment, the message is lost. Messages that are already on their way still arrive.
2. **Fate.** The weather of the link at this moment gives the chances and the range of delays (section 6.2). The choices are looked up in the link's stream at block (time of sending × 2²⁰ + place), where *place* counts the messages that were sent on this link at the same time, starting at 0. A block is 16 words of 32 bits. The words are used for: lost or not, delay, doubled or not, delay of the copy, delay after being held.
3. **Held?** If a hold is active on the link, the message or its copy waits (section 6.3).
4. Otherwise it becomes an event at the time of sending plus its delay, which is at least one unit.

Many messages on one link at one time are normal: a follower that was paused for 100 ticks answers 100 heartbeats in one *Send* step. There is room for 2²⁰. One more would reuse a block and give two messages the same fate, so it stops the run with an internal error. A test sends 100 replies in one step.

Different delays put messages in another order. There is no separate fault for that.

When a message arrives at a node that is down, it is lost. If the node has restarted in the meantime, it is delivered: Raft must bear that, and it is harder than what TCP connections do.

### 5.2 Snapshot transfers (Phase 8)

A transfer moves a file, so it doesn't use the weather. Its duration is a setting of the run (section 6.4). It fails if the link **from the sender to the receiver** is cut when it begins or ends, if one of the two nodes is down at one of these moments, or if one of them ended in between.

When the duration is over, two things happen at the same time. If the transfer didn't fail, the receiver gets the content through `enqueue`, and its step *Receive* writes and syncs the file. In every case the sender gets "the transfer has ended", with *done* or *failed* (section 3.1), unless it ended or restarted in between. The server's transport must give the loop the same input.

**Weakest point.** Messages are passed as values, not as bytes. A mistake in their encoding can't be found here. The property tests of the encoding and the real cluster must find it.

## 6. Faults

### 6.1 The schedule

The schedule is made before the run. It is a list of entries, sorted by time. Each entry has a time, a kind, its arguments, and its own number, which chooses a stream for its details (section 4.3). The generator numbers the entries once, and removing one doesn't renumber the others.

Two rules make every shortened list a valid schedule:

- **An entry is harmless in any state.** Crashing a node that is down does nothing. Only entries with an effect are counted, see the end of section 6.2.
- **An entry contains its own end.** A crash includes the time until the restart, and a partition includes its duration. So no list can end a fault that never began, and removing one entry can't leave another one without an end.

**Targets.** An entry names a node, or "the leader". The leader can't be known in advance, so it is chosen when the entry begins: the running node with the role leader and the highest term. If there is none, the entry has no effect. The trace records the chosen node.

### 6.2 Kinds of entries

| Kind | Arguments | What happens |
| --- | --- | --- |
| **Crash** | target; *killed* or *power failure*; operation number *k*; time until restart; possibly a second end | The process ends at its *k*-th operation after the time of the entry (section 7.4). With *k* = 0 it ends at once, between two steps |
| **Storage error** | target; *k*; time until restart; possibly a second end | The first file operation from the *k*-th on that can fail returns an error (section 7.3). The node must stop by itself. It is restarted **without** a power failure |
| **Pause** | target; duration | No steps. Inputs wait, ticks aren't added up. A sync that is running still ends |
| **Slow disk** | target; duration; sync time | *S* of this node changes |
| **Tick rate** | target; duration; period | Between 500 and 2,000 units per tick, so between double and half speed |
| **Partition** | shape; duration | Links are cut, see below |
| **Weather** | all links or one direction of one link; duration; chance of loss and of doubling in thousandths; range of delays | Replaces the calm weather |
| **Hold** | one direction of a link; duration; *all* or *copies* | See section 6.3 |
| **Operation** | client; key; kind | Work for a client (section 8.2) |

**A second end** makes recovery fail too. The entry then names its kind (*killed*, *power failure* or *storage error*) and an operation number *k*₂ of at least 1, counted from the first operation of the recovery that follows the first end. So the entry itself decides how each end happens; the first kind says nothing about the second. After the second end, the node starts again after the same time until restart, and this recovery isn't disturbed by the entry any more. If the recovery finishes with fewer than *k*₂ operations, there is no second end.

**Times and waiting.** The time until restart counts from the moment when the process ends, not from the time of the entry. An entry waits for its *k*-th operation only during the start of the node in which it began. If the node ends for another reason first, or the healed period begins, it is dropped and has no effect.

**Overlaps.** A fault is active as long as at least one entry covers it. If the values differ, the entry that began last counts. If both forms of a hold are active on a link, *all* counts.

**When an entry has an effect.** This is known only when it happens, not when the entry begins. The first effect of each entry is an event of its own in the trace (section 10.2), and only this event is counted.

| Kind | Its first effect |
| --- | --- |
| Crash | The process has ended because of it. A second end is counted separately |
| Storage error | An operation has returned an error because of it. The node must then end, except after a failed deletion (section 7.4). If it doesn't end, there is no restart and no second end |
| Pause | A step or a tick was held back |
| Slow disk | A sync took the other time |
| Tick rate | A tick came after the other period |
| Partition | A message was cut |
| Weather | A message was lost or doubled, or its delay was above the calm maximum |
| Hold | A message or a copy was held back |
| Operation | The client started it |

**Shapes of a partition:** two random halves; one node alone, among them the leader; a majority and a minority, with the leader on a chosen side; a bridge, where two groups can't talk to each other but one node talks to both; one direction only, where a node can send but not receive, or the reverse. With several partitions, a link is cut if any of them cuts it. Client addresses are placed on a random side.

**Tick rates and settings.** Two nodes can differ by a factor of 4. A slow leader keeps a fast follower only if *E* is larger than 4 × `heartbeat_ticks` plus twice the largest delay in ticks, plus the time spent in syncs. The Raft design only asks for more than 2 × `heartbeat_ticks`. A narrower setting is safe, but the cluster may elect again and again while the skew lasts. The settings of the runs lie on both sides of that line on purpose.

### 6.3 Held messages

A random delay rarely makes a vote arrive exactly one election too late. A hold does. While it is active, messages on one direction of a link are kept back. When it ends, they are all delivered, each with a new short delay, so their order can change.

- ***All:*** the messages themselves wait. The receiver misses them for a while.
- ***Copies:*** every message is delivered normally, and a copy of it waits. The cluster works on without a gap, and old votes and replies arrive much later.

Which bugs this can reach:

| Mutant | How |
| --- | --- |
| M1, late vote | A granted vote waits until the candidate has started its next election |
| M10, stale read | The answers to round *r* wait. A new leader commits a write. The old leader gets a read, and then the answers arrive. With the switch on, the old leader steps down after at most 2*E* of its own ticks, so this needs the switch off, a pause, or a slow leader |
| M27, case b of a snapshot install | An old batch waits while the transfer runs (Phase 8) |

The campaign measures each of the three with the same seeds, with and without holds. Holds *help* with a mutant if more of the *N* seeds detect it with holds than without. The fault stays if it helps with at least one of the three. Otherwise it is removed again. The decision is final after Phase 8, because M27 needs snapshots. The scripts cover all three in any case.

### 6.4 How a schedule is generated

Too many faults hide bugs as well as too few: nothing commits, so nothing can go wrong. The FDB paper (section 4) warns of a small state space "caused by an excessive fault rate". Therefore each run first chooses which kinds of faults it uses at all, each with a chance of one half, and then a rate for each chosen kind. A few runs have no faults.

The settings are drawn first, then the schedule:

| Setting | Range |
| --- | --- |
| Nodes | 1, 3, 4 or 5; mostly 3 and 5 |
| Switch for PreVote and CheckQuorum | on, off, or different on each node |
| `heartbeat_ticks` | 1 to 4 |
| `election_ticks` *E* | 2 × `heartbeat_ticks` + 1 to 8 × `heartbeat_ticks` |
| `max_batch_entries` | 1, 2, 3, 8 or 64 |
| `segment_bytes` | 1 to 4,096 |
| `record_bytes` | 200, 500, or the maximum |
| Snapshot after this many applied entries (Phase 8) | 5 to 50 |
| Duration of a snapshot transfer (Phase 8) | 1 to 20 ticks, the same for all transfers of a run |
| Length of the faulty period | 200 to 600 ticks |
| Clients | 1 to 5 |
| Keys | 1 to 4 |
| Operations per key | 10 to 40 |
| `MAX_SESSIONS` | 1,024; in a quarter of the runs 2 to 4, the same on every node |
| Client's waiting time for one try, *W* | 8 ticks |
| Client's deadline for one operation | 2*E* + *n* × *W* ticks, with *n* nodes |
| Calm weather | Delay of 1 to 500 units, no loss, no doubling |
| Normal sync time *S* | 250 units |
| First tick of each node | 1 to 1,000 units after its first start, drawn for each node |

The schedule is drawn from these ranges:

| Part of the schedule | Range |
| --- | --- |
| Entries for each chosen kind of fault | 1 to 6 |
| Operation number *k* of a crash or storage error | 0 in a quarter of the entries, otherwise 1 to 30. For a storage error always 1 to 30 |
| Kind of a crash | *Killed* and *power failure*, half each |
| Second end | In a quarter of the crashes and storage errors, with *k*₂ from 1 to 10 and the three kinds equally often |
| Time until restart | 1 to 50 ticks |
| Pause | 1 to 100 ticks |
| Slow disk | 10 to 100 ticks, with *S* from 500 to 5,000 units |
| Tick rate | 20 to 200 ticks, with 500 to 2,000 units per tick |
| Partition | 10 to 150 ticks |
| Weather | 10 to 150 ticks; loss and doubling each 0 to 300 thousandths; delay from 1 unit up to a maximum between 500 and 10,000 units |
| Hold | 5 to 100 ticks, then a new delay of 1 to 500 units |
| Operations | 40% `Get`, and 20% each of `Put`, `Append` and `Cas` |

**Why `record_bytes` is small.** An entry of a run counts between 100 and 200 bytes. With the server's default of almost 4 MiB, no run would ever split a `Ready`, and the order of its parts (K4) would be tested only by scripts.

**Why *W* = 8 ticks.** In calm weather, a write that doesn't wait behind another one needs at most 6*D* + 8*S* = 5 ticks: the way to the leader, the leader's own sync, the end of the batch that is still on its way, the round trip with the follower's sync, and the answer (*D* = 0.5 and *S* = 0.25, section 8.3). So a try that ends without an answer usually means that something went wrong, and doesn't come from an impatient client. One round trip between two nodes, *R*, is 3 ticks. Compared with an election, 8 ticks can be long or short: a timeout lies between *E* and 2*E*, so between 3 and 64 ticks. With a small *E* the client sleeps through whole elections. With a large one it asks up to 8 times during one.

**Why this deadline.** 2*E* is one full election timeout, and *n* × *W* is time to try every node once. So a client survives one election, and usually not two in a row. A shorter deadline would turn every change of leader into unknown writes, which weaken the checker. A longer one would keep the client busy with one operation for most of the run.

**Why so few operations.** The effort of the checker depends on the number of operations per key, on how many overlap, and on how many are unknown (section 12). The ranges for clients, keys and operations are where the work starts. Phase 6 may change them after measuring the steps of the checker (section 14.5).

**A small `MAX_SESSIONS`** makes sessions expire while their client is still active. That write ends as unknown (Raft design 11.4), and the client registers again for its next operation. It is the same value on every node, because it is part of the state's format.

**All settings stay the same for the whole run,** even after a restart. `segment_bytes` and `record_bytes` may change between two starts of a real node; the storage tests cover that (Raft design 16.3, K8).

The ranges are chosen, not measured. The counts of section 8.4 decide whether they are useful. They may be changed until the campaign begins, each time in a commit of its own that contains the new counts. A commit that changes them while a seed fails isn't allowed (T1): the change would move the failure out of sight.

### 6.5 Scripts

A script is a test with a fixed order of events, for example Figure 8. It uses the same simulator and the same checks, but no schedule. It can run the cluster until a condition holds, cut links, hold or drop single messages, crash a node at an operation, send requests, and put a message of its own into the network. It can start the nodes from logs that it gives them. A script must also assert that the dangerous situation was reached, for example that the old leader still believes it leads.

**Weakest point.** The kinds of faults are the ones we thought of. The FDB paper (section 4) reports bugs that came from an operating system whose real contract was weaker than believed, and no simulator built on that belief can find them.

## 7. The simulated disk and crashes

### 7.1 File operations

`crabraft-storage` has one implementation of the log. It works on a small set of operations. These operations have two implementations: real files and the simulated disk.

| Operation | Notes |
| --- | --- |
| make a folder | Used only by creation |
| create a file | Fails if the name exists |
| write bytes at a position | Also needed for writing the last record again (K3) |
| set the length | Cuts a file |
| sync a file | |
| sync a folder | On Windows it does nothing and reports "not supported". Also used for the parent folder during creation |
| delete a file | |
| list the names with their lengths | Sorted by name |
| read a whole file | |
| take the lock | On the file `LOCK` |

There is no "rename", because the log doesn't need it.

The simulated disk is a public module of `crabraft-storage`, because both the simulator and the crash-point tests of that crate use it. The server never does.

**Phases 2 and 3** come before the log on files. Until then, `crabraft-storage` keeps a list of records in memory: the synced ones, and at most one that is written but not synced (K4). A power failure keeps or drops that one. The function that turns records into term, vote, snapshot position and log is written once, in Phase 2, and recovery uses the same function in Phase 4. Phase 4 then puts the bytes and the file operations under it and deletes the list. The interface above stays the same, so the project never has two storage versions to choose from.

### 7.2 What the disk remembers

For each file, the disk keeps the **synced** content and a list of **pending** changes in order. A read shows both together. A change is a write or a new length. The names in a folder work the same way: a synced list, and pending creations and deletions.

| Event | Effect |
| --- | --- |
| Sync of a file | Its pending changes become synced |
| Sync of a folder (POSIX) | Its pending names become synced |
| Killed process | Nothing changes. The next start reads everything, also what was never synced |
| Power failure | For every pending change, chance decides how much of it survives. Then nothing is pending any more |

**What survives a power failure.** Every pending change is judged on its own, so a later write can survive while an earlier one is lost. A write is cut into pieces at random places, and each piece survives or not. The surviving changes and pieces are applied in their order to the synced content. A new length that survives cuts the file, and a later piece can make it longer again. A write beyond the old end also makes the file longer, and this is judged on its own: if it survives, the file reaches the end of the write even if its last pieces are lost. If not, the file ends behind the last piece that survived. Bytes that didn't survive read as their old value. Beyond the old end there is no old value. There, chance picks one of two contents for each lost piece:

- **zeros**, or
- **old blocks:** the bytes that a deleted file had at the same offset, and zeros where that file was shorter. The disk remembers the last bytes of every deleted file at each offset, including those that were cut off before the deletion. If a deleted segment exists, it takes one of those, otherwise any deleted file.

So torn records, gaps, zeros and valid records of another segment can all appear at the end of a file. A pending creation that is lost takes the file with it, even if its content was synced. Inside the old length, every byte is either old or new; this is an assumption of the Raft design (13.10).

**Old blocks are the reason for K7** (Raft design 13.3 and 13.6, point 3). The test is a script of the storage tests: a segment is deleted, the next record of a newer segment is torn, and the lost part shows old blocks that contain a whole old record. The node must start. With M20, which doesn't compare segment id, position and number, it refuses (F8). The same script with zeros must start in both versions, which shows that zeros alone would miss the mutant. In cluster runs, used segments are deleted only from Phase 8 on. Before that, only the header of a leftover segment can come back.

**Two sets of rules for folders.** With the POSIX rules, a sync of the folder makes names durable. With the Windows rules there is no such sync, so a name stays pending until the next power failure decides. All cluster runs use the POSIX rules, on both systems. With the Windows rules a node may refuse to start for a documented reason. The runs would then have to accept refusals, and a wrong refusal would no longer be noticed. The Windows rules are used only by the random chains of the storage tests, where a refusal is allowed and a silent loss isn't.

### 7.3 Errors

| Operation that fails | State afterwards |
| --- | --- |
| Sync of a file | Its pending changes become **abandoned**: reads still show them, and a power failure still keeps or drops them by chance, but no later sync covers them. The next sync reports success. Writing the same bytes again creates a new pending change |
| Sync of a folder | The same for its pending names |
| Write, set the length | Any part may have been done |
| Create a file | The file may exist or not |
| Delete a file | The file is still there |

A full disk isn't a kind of its own: the node sees a write that fails.

When a newer change of the same place is synced, it replaces the abandoned one for good.

The first row is how ext4, XFS and Btrfs behave (Raft design, K2). For folders, no source says what file systems do, so the disk assumes the worse case.

Reading, listing and locking don't fail by injection. A refusal because of an unreadable file (F12) is tested in the storage tests.

### 7.4 A crash is not an error

Both can happen at every operation. Operations are numbered consecutively within each start of a node: file operations, messages that are given to the exit, and answers. So a crash between the first and the second message of a `Ready` can be tested too.

| | Crash (killed or power failure) | Error |
| --- | --- | --- |
| Meaning | The process is gone | The process lives and is told that something failed |
| Who ends the node | The simulator | The node itself. K2 demands it |
| The operation itself | Isn't done, is done in part, or is done completely, by chance. A message or an answer is either sent or not | Fails, as in section 7.3 |
| Later file operations of this start | All return an error and change nothing | Work as usual. If the node uses them, the run fails |
| Later messages and answers of this start | Vanish at the exit. What is already in the network still arrives | If there are any, the run fails |
| What `step` returns | Doesn't count. The node object is dropped | Must be *Ended* with the storage error (exit code 21) |
| Afterwards | The lock is free, and the node restarts after the time in the entry | The same |

**How the two are told apart.** Every start of a node has a number. The simulator keeps "alive" or "crashed" for each number, and both the disk and the exit ask it. After a crash, the node's code gets an ordinary error from its next file operation and can't tell that it is simulated. It must not be able to: a branch that knows about simulated crashes would never run in the server. When `step` returns, the simulator looks at its own note. If this start has crashed, it drops the object without checking what it did. If not, the result counts in full.

The checks on a crashed node end with the crash. What the record knows about it stays (T2).

*One exception for errors:* K2 lets a node go on when it can't delete a file that is no longer needed. Then `step` reports the failed deletion, and nothing else is expected.

The rules for waiting and for the second end are in section 6.2.

A crash or an error during recovery works the same way, because recovery uses the same file operations. It comes from the second end of an entry: a restart is one event, so no new entry can begin in the middle of it.

### 7.5 `durable(n)`

The Raft design (15.1) compares a running node with `durable(n)`, the state that recovery would find if the power failed now and nothing pending survived. The disk builds this image from the synced content and synced names, and runs the first step of recovery on it. That step changes nothing.

**When it is calculated:** after every successful sync of a file or folder of n. In between, the result can't change, because it depends only on synced bytes and names. C1 therefore uses the stored result for each message instead of reading the log again.

**Cost.** Each calculation reads the whole synced log. A run costs the number of syncs times the average length of the log, which grows with the square of the length of the run. *Example by calculation:* 300 records of 150 bytes with one sync each are 150 × (1 + 2 + … + 300) = 6.8 MB per node, or 34 MB for five nodes. If Phase 4 measures that this takes more than a quarter of the sweep's time, only the newly synced bytes are read after each sync, and the full calculation is done at every rollover, at every crash and at the end of the run.

**Does recovery judge itself?** No. Its result is compared with the state of the running core (*Stored state* in the Raft design), so a mistake in recovery shows while the node is still healthy.

### 7.6 Contract tests

The same list of steps runs on the simulated disk and on real files in a temporary folder, on both systems, and the visible results are compared: contents, lengths, names and kinds of errors. It covers every operation of section 7.1, creating an existing file, writing beyond the end, cutting and then growing a file, deleting and creating the same name again, and a second process that tries to take the lock. Without a power failure, both must behave the same.

**Weakest point.** What a power failure leaves on a real disk is assumed, not tested. The simulated disk is built from papers and manuals. If a real system keeps less than they say, every run here can pass and the server can still lose data.

## 8. A run

### 8.1 The three parts

1. **Creation.** All nodes are created and started without faults. A crash during creation rightly leads to a refusal, so the storage tests cover it (Raft design 14, CR1 to CR9).
2. **The faulty period.** The schedule is played.
3. **The healed period.** All faults end, the cluster must make progress, and the results are collected.

### 8.2 The work of the clients

Each client has a list of operations from the schedule and does one after the other. An operation starts at its time in the schedule, or when the one before it has ended, if that is later.

- **Values are unique.** Every write has a value that no other write of the run has. Without that, a stale read looks right if the same value was written twice, and a lost write looks right if the next one wrote the same.
- **`Append` with a unique piece of text** has a fixed share of the writes. Unique values alone don't show that a `Put` was applied twice, unless another write came in between. After an `Append`, every later read shows all writes to the key in order, so a duplicate, a loss and a wrong order become visible.
- **`Cas`** expects a value that this client has seen for the key, and sometimes one that nobody wrote. The exact value is chosen when the operation starts and is written to the trace. The three results "done", "key missing" and "value didn't match" must all occur.
- **Few keys,** so that operations of different clients meet.

Equal values are tested in unit tests of the state machine, because unique values would hide a mistake there.

Phases 2 to 4 have no key-value store. Until Phase 5, the simulator proposes unique commands directly to the node it takes for the leader, and there is no history to judge.

### 8.3 The healed period

At its beginning, in this order: all entries of the schedule end, including those that still wait for an operation; held messages are delivered; all ticks get the normal period, all links the calm weather, all disks the normal sync time; a sync that is running ends after the normal sync time at the latest, and a waiting tick comes after one normal period at the latest; nodes that are down start; clients start no new operations, but keep repeating the one they have, until it is answered or its deadline has passed.

**Settings that allow a stable leader.** A cluster without a mistake must be able to pass. So the simulator refuses settings that don't meet both of these conditions, and the run fails:

> 1. *E* > `heartbeat_ticks` + 2*D* + 3*S*
> 2. *E* ≥ `heartbeat_ticks` + 1 + *D* + 2*S*

*D* is the largest delay in calm weather and *S* the normal sync time, both in ticks.

- **The first protects the leader from itself.** With the switch on, it steps down if no majority has answered within *E* ticks. The right side is the longest time from one broadcast to the arrival of an answer to the next one: the leader may be busy, the message travels, the follower may be busy, it syncs, the answer travels.
- **The second protects the leader from its followers.** A timeout of *E* ticks can end just after *E* − 1 periods, because the first tick may come directly after the last heartbeat. The next heartbeat must arrive before that: one broadcast later, at most *D* late, after a sync that was running and one of its own.

Both assume that *S* is below one tick. With a longer sync, a node misses ticks, and several missed ticks count as one (section 3.1), so its time no longer runs evenly. With *D* = 0.5 and *S* = 0.25, all settings of section 6.4 meet both conditions. For `heartbeat_ticks` = 1 and *E* = 3, the second is met exactly. The simulator compares in units, so there are no fractions.

**What must be reached depends on the phase.** Only moments after the beginning of the healed period count, up to and including the limit. So a limit of 0 always fails, also in a run without faults.

| Phase | Demand |
| --- | --- |
| 2 | At **one moment** within 20*E* ticks, one node is the leader, and every other node follows it in the same term. What happens after that moment isn't judged |
| 3 and 4 | A last command is applied on every node within *L*, see below. There is no client yet, so the simulator waits for a leader and proposes the command. Whenever the leader or its term changes before the command is applied everywhere, it proposes another one with a new value, and that one is the last command from then on. There are no final reads |
| From 5 | A last write is applied on every node within *L*, and the final reads finish |

**Progress.** Then a new client registers and sends one last write. It has no deadline of its own. The run fails if this write isn't applied on **every** node within the limit

> *L* = 20*E* + *n* × *W* + 2 × (*X* + `heartbeat_ticks` + *R*) + *R* × (*t* + *b* + 3) ticks

| Symbol | Meaning |
| --- | --- |
| 20*E* | Elections. A timeout is below 2*E*, so this is time for ten failed attempts |
| *n* × *W* | The client tries every node once. *W* is its waiting time for one try |
| *X* | Duration of a snapshot transfer, from the settings (section 6.4); 0 before Phase 8. A transfer that is running when the healed period begins therefore ends within *X* |
| *R* | One round trip: 2*D* + 2*S*, rounded up to whole ticks, plus 1 |
| *t* | Number of different terms in all logs. The search for the common point needs at most one round trip per term |
| 3 | The no-op of the new leader, the registration, and the write |
| *b* | Batches in the backlog: the highest last index of any node minus the lowest applied index, divided by `max_batch_entries` and rounded up. Commands in sweeps are small, so `max_batch_bytes` never limits a batch |

With a small `MAX_SESSIONS`, late copies of old registrations can expire the new client's session. Its write then ends with "session expired", and it registers again and sends another last write with a new value, within the same limit.

*t* and *b* are taken when the healed period begins. A failure here is a finding like any other. The limit may be raised only with a traced reason why a cluster without a mistake needs longer, never because a seed is red (T1). Each sweep reports the largest share of *L* that a run has used.

**Final reads.** The same client then reads every key, one after the other. Each read must end with a value or with *key missing* within *n* × *W* + 2*R* ticks. It has no deadline of its own, and *no answer* isn't an end here. These reads find lost writes that no other client has looked at.

**End.** The run ends when the last write is applied everywhere, the final reads are done, and no operation of the other clients is open. Their deadlines are shorter than *L*. Then `durable(n)` is calculated once more for every node, the checksums of all state machines are compared in full (Raft design 15.1), and the history goes to the checker.

### 8.4 Counts

A sweep adds up what really happened and fails if something it promises never occurred (T3). A fault is counted at its first effect (section 6.2), never when its entry begins.

| Group | Counted | Must not be 0 |
| --- | --- | --- |
| Raft | Elections, elections without a winner, leaders that stepped down, commits, replaced entries and among them synced ones, entries of an older term on a majority that weren't committed yet | From the phase that builds it |
| Faults | Every kind of section 6.2, every shape of a partition, both kinds of crash, a second end during recovery, both kinds of hold; messages cut, lost, doubled, held | Phase 2. Storage errors and the second end: Phase 4. Operations: Phase 5 |
| Disk | Power failures that lost bytes, that kept a later piece of a write and lost an earlier one, and that removed a file; torn records; storage errors, for each row of the table in section 7.3 | Phase 4. Failed deletions: Phase 8, and only reported before that, see below |
| Old blocks | Power failures that showed zeros, that showed old blocks, and that showed a whole old record | Zeros: Phase 4. Old blocks: Phase 8. A whole old record is reported only; the script in section 7.2 covers it |
| Recovery | Rollovers, tails cut, leftover segments removed, last records written again with an effect, split `Ready`s | Phase 4. "With an effect" means that the record was still pending or abandoned at the start. A crash between two parts of a `Ready` that raises the term is reported only; a script covers it |
| Reads | Answered, failed, arrived before the no-op was committed, waiting when the role was lost | Phase 5 |
| Clients | Operations done, each result of `Cas`, repeated requests, duplicates that the session table caught, writes with an old number that weren't executed, writes answered with "session expired", unknown results | Phase 5 |
| Snapshots | Installs in case a and case c; replays from a later segment and with a hole | Phase 8. Case b is reported only |
| Checker | Runs decided and not decided, steps used | Runs decided: Phase 6. Runs not decided and the steps are only reported; the limit for *Unknown* is the one in section 8.5 |

**Failed deletions.** Before Phase 8, a file is deleted only when recovery removes a leftover segment, so random runs hardly ever hit that operation with an error. The script for crash point RE3 covers it. From Phase 8, running nodes delete old segments and snapshot files, and the count is a promise like every other (section 14.1, point 3). If it is too low there, the ranges are changed, not the demand.

**Where the client counts come from.** The client itself counts nothing.

| Count | Source |
| --- | --- |
| Operations done, results of `Cas`, unknown results | The history |
| Repeated requests | A message with the same client and number enters the network again |
| Answers "session expired" | The answers at the exit |
| Duplicates, and writes with an old number | The row of the record for this index (section 9.1), when it is made. So each index counts once, at its first application in the run, and not again when other nodes or a restarted node apply it |

The same list of situations serves as the conditions of kept schedules (section 13).

### 8.5 What decides whether a run passes

A run passes if none of the following happens. A normal run ends at the first failure. Each row has a **self-test**, which makes the result happen once and checks the effect. It runs in CI and must be seen failing once, with the check switched off.

| Result | Effect | Self-test |
| --- | --- | --- |
| **During a run** | | |
| A property or promise of the Raft design, section 15, is broken, or the check after *Clean up* fails (section 9.2) | Run fails | One hand-made view for each property and promise, and the deletion of a segment that is still needed |
| The core answers *malformed* or *impossible* (Raft design 6.2) | Run fails | The test puts one message of each kind into the network |
| The core stops because safety is broken (exit code 22) | Run fails, the node isn't restarted | The test sends a leader an `AppendEntries` of its own term |
| A node ends with a storage error (exit code 21), and none was injected at that operation | Run fails | The disk returns an error that isn't in the schedule |
| A node uses the disk, sends or answers after an injected error, apart from the exception in section 7.4 | Run fails. Judged after the checks of the first step that isn't *Store*, or when the node ends, or at the end of the run, so that C1 names a record that isn't durable first | A hand-made list of operations that goes on after the error |
| A node refuses to start (exit code 20) | Run fails | One byte of a synced segment is changed before a restart |
| A panic, in any code | Run fails, with the replay line | A run that panics on purpose |
| The maximum number of events is reached | Run fails | A maximum of 10 events |
| An error of the simulator itself: refused settings (section 8.3), more messages at one time than there are places (section 5.1), a schedule that isn't valid, or any other internal error | Run fails. It is never skipped | One test for each of the three, and one with an artificial error, each through the function that runs a sweep |
| **At the end of a run** | | |
| The demand of section 8.3 for the phase isn't met: no common leader, or the last command or write isn't applied on every node in time | Run fails | The limit is 0 |
| A final read doesn't end with a value or *key missing* within its limit | Run fails | A limit of 0 for the reads only |
| The history isn't well formed (section 11) | Run fails, and the checker isn't started | One hand-made history for each case |
| The checker says *not linearizable* | Run fails | A hand-made history with a stale read, on the same path as a real one |
| The checker says *Unknown*, in CI | Sweep fails. The limit is 0 | A budget of 1 step |
| The checker says *Unknown*, in the nightly run | Checked again with ten times the budget, and that result counts. *Not linearizable* fails the night. Still *Unknown* is counted, and more than 1 in 1,000 runs, rounded down, fails the night | Three histories with small budgets: decided by the second search, rejected by it, and still *Unknown* |
| **Over a sweep** | | |
| Writes whose outcome is still unknown at the end of a run | A run in which their share is above the first limit is *weakly judged*. The sweep fails if the share of such runs is above the second limit | A run in which registrations are answered, no scheduled client gets an answer to a write, and the healed period works normally |
| A count that the sweep promises is 0 | Sweep fails, even if every run passed | A sweep with a promised fault switched off |
| **Over several runs** | | |
| The trace hash differs from its constant, between the two systems, or between two runs in one process | The test or the CI job fails | Three: a wrong constant; two lists of hashes with one difference; two runs with different core seeds |
| A kept schedule doesn't reach its condition (section 13) | The test fails as *stale* | An empty schedule |

**No run is left out.** The generator draws only valid settings and schedules, so nothing has to be thrown away. A sweep reports the number of runs, and it must equal the number of seeds. Otherwise a mistake in the generator could turn a hard seed into a skipped one.

**The two limits for unknown writes.** The first begins at 15%: a run is *weakly judged* if more than 15% of the writes that were sent are unknown. A run in which no write was sent isn't weakly judged; the counts of section 8.4 cover that. The second limit holds for each part of the sweep (section 14.2). The replay of a single seed doesn't use it. In Phase 6, both limits are fixed after a measurement with the unbroken code and before the first mutant runs. The checker accepts almost any history if enough writes are unknown. An average over all runs would hide a single run in which every write is unknown, so the limit works on runs. Raising one of the two later needs its own commit with a new measurement.

**Weakest point.** The table is only as good as its first row. A bug that breaks no property of the Raft design, keeps the clients' view linearizable and doesn't stop the cluster passes everything here.

## 9. The record and the checks

### 9.1 The record

The record is the simulator's own memory of what happened, outside all nodes (T2). Its content is defined in the Raft design, 15.1: leaders per term, votes, entries, committed entries, and for each index the checksum of the state and what happened to a write there: client, number, executed or not, and answer. It only grows. A crash, a restart or a compacted log removes nothing.

The checks don't get node objects. They get a **view**: plain data with the fields of `status()` and `log()`, the last applied index, the checksum of the state machine, what it did with the last write, and `durable(n)`. So a test can hand them any situation, including one that the real code never reaches.

**The record doesn't ask the core what changed.** It keeps the last view of each node, compares the new one with it, and derives which entries are new, which are gone, and whether the commit index moved. If it used the core's own report, a mistake in that report would hide the change from the checks.

### 9.2 Which check runs after which step

The steps are those of section 3.1. Within a row, the order is the one given here. If two properties break at the same step, the first one is reported, so the same failure always has the same name.

| Step | Before it | After it |
| --- | --- | --- |
| **Feed** (one input or a tick) | For a read: the record notes the highest committed index, under this node and the `ReadId` | 1. Leaders, new entries and newly committed entries go into the record. 2. Election Safety. 3. Elected by a majority, if the node has just become leader. 4. Leader Append-Only. 5. Log Matching for new entries. 6. Leader Completeness, for a new leader and for newly committed entries. 7. Commit order. 8. C4. 9. The answer of the core: *malformed*, *impossible* or *stopped* |
| **Store** | C5, if the record refers to a snapshot | After every successful sync inside the step: `durable(n)` is calculated, and a refusal is a violation. Then One vote per term for the stored vote. At the end of the step: C4 |
| **Send,** for each message | C1. For a granted vote: One vote per term, and the vote goes into the record | |
| **Apply** | C2 and Apply order | State Machine Safety: the entry first, then the checksum of the state. Then Session order |
| **Answer,** for each answer | C3. For a read: Read freshness. Not for "not the leader", "unknown" and failed reads, which carry no result, in whatever step they leave | |
| **Advance** | Stored state | The same as after *Feed*, points 1 to 8, because `advance` can move the commit index or make a single node the leader. Then Order of indexes |
| **Receive** (Phase 8) | | The same as after *Feed* |
| **Compact** (Phase 8) | | C5 for the file of the new position. Then the same as after *Feed* |
| **Clean up** (Phase 8), for each deleted file | No running transfer reads the file | The first step of recovery reads what a killed process would find now. It must not refuse, and it must give the term, vote, snapshot position and log of the running core |
| **Start** of a node | | First, *One vote per term* for the vote that recovery found: the start has synced the log, so it is a stored vote. *Restart:* the state of the new core is one of the two that are allowed, see below. Then as after *Advance*, and Stored state |

**An answer is compared with its own copy.** A client may send the same request to two nodes, or twice to one, and all copies carry the same number. So the loop gives the exit the identity of the copy: the node with the `ReadId`, or with the pair of index and term. If the answers were found by client and number, a correct late answer to the first copy would be compared with the second one.

**Session order** is bound to the log index, not to the moment. Every node applies the same write, and a restarted node applies it again, so "this number was executed before" is normal. What must hold is: an executed write at index i has a number higher than all numbers of this client that were executed at **lower indexes**, and applying index i again gives the same row. The checker can't replace this check: if an old write is executed late, it was unknown for the client, and an unknown write may take effect at any time. Hand-made views: an old number executed at a higher index must fail, and so must a different answer at the same index. Two nodes that apply the same write must pass, and a node that applies it again after a restart must pass.

**Restart.** When a node ends, the record keeps two states: the last `durable(n)`, and the same state with the one record that was being written, if there was one (K4). After the next start, term, vote, snapshot position and log must equal one of the two. If the node ends again during its recovery, both stay allowed. An older state means that synced data was lost, and any other state means that recovery made something up. The check doesn't compare with a recovery on the same bytes: then a mistake in recovery would agree with itself.

**Compact.** The simulator can't look into the middle of a step. So C5 is checked at the end of this one, and again before the *Store* step that writes the record.

**Clean up.** `durable(n)` would notice nothing here. It uses only synced names, and a deletion stays pending, because the folder isn't synced after it. So it would still show a segment that was deleted by mistake. A killed process finds everything that was written, including what was never synced, and so it finds the deletion too. The two states can be compared because *Clean up* runs only at the end of a round (section 3.1). No `Ready` is open and the core has no work left for one, so everything that the core knows has been written. That no `Ready` is open wouldn't be enough: between a *Feed* step and the first *Store* step, the core can already have a new term, vote or entries that aren't stored, and the check would fail a correct product. *Self-test:* a segment that is still needed is deleted. The check must report it in this step, not at the next restart.

At the end of a run, everything is checked once more in full: all logs against the record, and all checksums from the whole content.

**Cost.** A view contains the whole log. Comparing it after every step costs the number of steps times the length of the log. Logs in a run have a few hundred short entries, so this stays far below the cost of `durable(n)` (section 7.5).

### 9.3 What a report shows

A violation ends a normal run at once. The report has these parts, in this order:

1. The **name of the property**. The minimizer compares only this name (section 13.3).
2. The **replay line** (section 13.1).
3. The event number, the virtual time, the node, its start number and the step.
4. **What was expected and what was found,** with index and term. The expected part names the node and the event that put it into the record.
5. The settings of the run, and the entries of the schedule that were active.
6. The last 30 events of each node named in points 3 and 4, in readable form.
7. The path of a file with the complete readable trace. Tests write it below `target/`.

Point 4 matters because the record believes the first node that shows something. If two nodes commit different entries at the same index, the report can't say which one is wrong. It shows both.

**Weakest point.** A predicate that is written wrongly, and is always true, looks the same as a correct product. The hand-made views show that each predicate *can* fail, on one example each. They don't show that it fails in every case in which it should.

## 10. The trace and determinism

### 10.1 What the trace is for

The trace is the list of everything that happened in a run. Its hash answers one question: were these two runs the same? The readable form (section 9.3) is made from the same events, but its text isn't part of the hash.

### 10.2 Bytes

Every event is written by our own function, field by field (D2). Neither `derive(Hash)`, nor `Debug` text, nor the message format of the server is used.

| Type | Bytes |
| --- | --- |
| Integers | Little-endian, with the width in the table below. Never `usize` |
| Yes or no | One byte, 0 or 1 |
| Optional value | One byte, 0 or 1. The value follows only after 1 |
| Bytes and text | Length as `u32`, then the bytes |
| List | Number of elements as `u32`, then the elements |

Every event starts with its kind (`u8`), its event number (`u64`) and the virtual time (`u64`). Node ids are written as `u64`, as in the core. The kind determines all fields that follow, so two different lists of events never have the same bytes.

A **summary** of a node is: role (`u8`), term (`u64`), vote (optional `u64`), commit index, applied index, `persisted` and last index (`u64` each).

| Kind | Event | Fields after the common part |
| --- | --- | --- |
| 1 | Begin of the run | Version of the trace format (`u16`), seed (`u64`), all settings in the order of section 6.4 (`u64` each; the switch and the first ticks as lists with one value per node, in the order of the ids), the list of schedule entries with number, time, kind and arguments |
| 2 | Part of the run | Part (`u8`: faulty period, healed period, end) |
| 3 | Schedule entry begins | Its number (`u64`), chosen node (optional `u64`) |
| 4 | Schedule entry ends | Its number (`u64`) |
| 5 | Start of a node | Node, start number (`u64`), result (`u8`: started, refused with the number of the reason, storage error), summary if started |
| 6 | Feed | Node, input, result of the core (`u8`), summary |
| 7 | Store | Node, segment (`u64`), record: kind (`u8`), sequence number, term (`u64` each), vote (optional `u64`), first index (`u64`), entries, snapshot position (optional, two `u64`) |
| 8 | Message sent | Number of the message (`u64`), sender, receiver, message, fate (`u8`: cut, lost, on its way, held), time of arrival (optional `u64`), time of arrival of the copy (optional `u64`) |
| 9 | Message arrives | Number of the message (`u64`), is a copy (yes or no), result (`u8`: queued, node is down) |
| 10 | Apply | Node, index, term (`u64` each), checksum of the state (`u64`) |
| 11 | Answer | Node, client (`u64`), number of the request (`u64`), answer |
| 12 | Advance | Node, summary |
| 13 | Crash | Node, start number, number of the schedule entry (`u64`), first or second end (`u8`), number and kind of the operation (`u64`, `u8`), killed or power failure (`u8`), for each file that is left: name, length (`u64`), XXH64 of its content (`u64`) |
| 14 | Storage error | Node, start number, number of the schedule entry (`u64`), first or second end (`u8`), number and kind of the operation (`u64`, `u8`) |
| 15 | Node ended by itself | Node, start number, exit code (`u8`) |
| 16 | Client event | The event of the history (section 11.2) |
| 17 | End of the run | Result (`u8`), number of events (`u64`) |
| 18 | First effect of a schedule entry (section 6.2) | Its number (`u64`) |
| 19 | Compact (Phase 8) | Node, snapshot position (index and term, `u64` each), XXH64 of the file (`u64`) |
| 20 | Clean up (Phase 8) | Node, names of the deleted files (list) |

A crash with *k* = 0 is written as operation 0 of the kind "between two steps". In event 8, under a hold of *all* the fate is *held* and both times are empty. Under a hold of *copies* the fate is *on its way* and the time of the copy is only that of a doubled message; the copy that the hold keeps back appears only in event 9, as a copy. A *message* is its kind (`u8`), sender, receiver, term and then its fields in the order of the Raft design, section 6. An *input* is its kind (`u8`: message, client request, received snapshot, tick, end of an outgoing transfer) and its content; for the last one that is the peer (`u64`) and *done* or *failed* (`u8`), for a received snapshot its position (index and term, `u64` each) and the XXH64 of the file (`u64`). The *result of the core* in event 6 has one value of its own for "the core wasn't called", and the end of an outgoing transfer always has it. A *Receive* step writes event 6 too, once, after the core has answered: with the received snapshot as input and the core's answer as result. If writing or syncing the file fails, the core isn't called: then there is no event 6, but events 14 and 15. The same holds for *Compact* and event 19. A file that *Clean up* couldn't delete isn't in the list of event 20, but has an event 14. An *entry* is its term (`u64`) and its payload as bytes. Each list of numbers for a `u8` is fixed in one table in the code. A number is never used again for something else.

**What a hash doesn't depend on.** Changing only the encoding of messages on the wire doesn't change it. Changing the length of records on disk can change it, because it moves the rollovers.

**The hash** is XXH64 with seed 0 over all bytes in order, from the crate `twox-hash`. The algorithm is specified outside our code and has published test values, and one of our tests compares with them. The same hash is used for the checksum of the state (Raft design 15.1). A simple hash isn't enough there: the checksum is a sum with one part per key, and with FNV-1a, swapping the values of two similar keys often leaves such a sum unchanged.

### 10.3 Three comparisons

| Comparison | What it finds | Where |
| --- | --- | --- |
| **Constants:** 16 seeds against values in the code | A change of behaviour that nobody intended | Every test run |
| **Two systems:** all seeds of the sweep, Ubuntu against Windows, for the same commit | Behaviour that depends on the platform (D4). It needs no constant, so nobody can make it pass by updating one | CI (section 14.4) |
| **Twice in one process:** 16 seeds | Random order of a map (D3), and state that is left over from the first run | Every test run |

On a difference in the third comparison, the test shows the first event that differs. For the second, a seed is run on both systems with the readable trace written to a file, and the files are compared.

### 10.4 When a constant may change

A constant may change only in a commit that is **meant** to change one of four things: the behaviour of the product, the behaviour of the simulator, the way schedules are generated, or the trace format. The commit message says which of the four, why, and gives the old and the new value of the first seed. If only the format changes, its version number goes up.

A commit that is meant as a clean-up must not change a constant. If it does, it isn't a clean-up. A difference between the two systems, or between two runs in one process, is never a reason to change a constant.

**Weakest point.** The hash sees only what is written to the trace. Something that depends on the platform but reaches no event, for example the number of steps of the checker, isn't compared. So the sweep also writes the checker's verdict and its number of steps, summed over all keys, beside each hash, and the comparison in CI covers them.

## 11. Clients and histories

### 11.1 The client's rules

What counts as done, failed or unknown, and when a request is repeated, is decided by the client library of the product (Raft design 11.4). These rules are a state machine without I/O in `crabraft-kv`. The simulator and the real client library both use it.

| It is told | It answers with |
| --- | --- |
| Start this operation | Send this request to that node, and wake me at time *x* |
| This answer arrived | Nothing, or send again, or the operation has ended with this result |
| It is time *x* | The same |

It learns nothing else. In particular, it isn't told that a message was lost. A repeated write has the same sequence number. After "not the leader", it asks the named leader next, and otherwise the next node in order.

After "busy" (Raft design 11.4), it waits a moment and sends the same request to the same node again, because that node may be the leader. It does so until the waiting time of this try is over (*W* in section 6.4), and then asks the next node in order. Otherwise a node with a hanging disk would keep the client until the deadline, although another node leads. If the deadline passes, a read ends as *no answer* and a write as *unknown*, never as *not sent* (T6). Only the server says "busy". No simulated run contains it, so the table of all ends of a request in the tests of `crabraft-kv` covers it.

### 11.2 The events

A history is a list of events. An event has a **number**, a virtual time, a client, and the number of the operation within this client. There are two kinds:

- **Start:** the key and the operation: `Get`, `Put(value)`, `Append(text)` or `Cas(expected, new)`.
- **End:** the result.

**Numbers give the order** (T7). The recorder gives every event the next number, at the moment when it happens. Virtual time isn't enough: many events happen at the same time, and then it can't say whether a write ended before a read began. Operation a comes *before* operation b if the number of a's end is lower than the number of b's start. Otherwise they overlap.

*In a real cluster,* one process runs all clients and has one counter. It takes the number of a start before sending, and the number of an end after the answer has arrived. So an operation in the history is never shorter than the real one, and the order is never claimed wrongly.

**One operation has one start and one end, however often the request is repeated.** The start is recorded before the first copy is sent, the end when the client library reports the result to its user. If each attempt were recorded as an operation, a write that was repeated once would look like two writes of the same value, and a duplicate would look normal.

Registering a client isn't part of the history. It changes no key.

### 11.3 Results, and what they mean for the checker

| Result | For | Meaning | Checker |
| --- | --- | --- | --- |
| *Value* or *key missing* | `Get` | The state at one moment between start and end | Needs a place, and the state must match |
| *Done* | Writes | It took effect once, between start and end | Needs a place |
| *Key missing*, *value didn't match* | `Cas` | It ran and changed nothing. That says something about the state at that moment | Needs a place, and the state must give exactly this refusal |
| *Unknown* | Writes | It may take effect at any time after its start, even after the client went on, or never | May get a place after its start. Never has an end |
| *Not sent* | Writes | It was refused before anything was sent (T6). The only failure that is certain | Left out |
| *No answer* | `Get` | It changed nothing, and says nothing | Left out |

**A refused `Cas` isn't a failed one.** Other checkers treat a failure as "nothing happened" and drop the operation. Here that would lose information: a `Cas` refused with "value didn't match", although nobody else wrote the key, is a mistake.

**"Not the leader" doesn't end a write.** The client's rules try again until the deadline. If the write ends there, it ends as *unknown*, never as *not sent* (T6), because an earlier copy may still reach a leader. The same holds for "busy".

**An unknown write whose value nobody read can't be dropped** to save time. It can be the only explanation for a refused `Cas`, because that refusal doesn't name the value it found. Dropping it would report a mistake that doesn't exist (history L14 below).

### 11.4 Well-formed histories

Before the checker runs, the history is tested. A mistake here is a mistake of our own recorder, so the run fails, and no verdict is calculated.

1. The numbers of the events rise from one to the next. The times never go down.
2. Every end has a start before it, with the same client and operation number.
3. No operation has two starts or two ends.
4. Every operation has an end. At the end of a run, the recorder closes what is still open: a write as *unknown*, a `Get` as *no answer*.
5. A client starts an operation only after its previous one has ended. An end as *unknown* counts here, although the write stays open for the checker.
6. The operation numbers of a client rise.
7. The result fits the operation, as in the table above.
8. No two writes of a run write the same thing. Every written value and every appended text has the form `client.number;`. So a text that was appended several times can be cut into its parts in exactly one way.

Each history has a mark that says whether its workload was generated. Rule 8 is tested only with this mark, because written histories may use equal values on purpose. The hand-made history that breaks rule 8 has the mark.

### 11.5 From an answer to a verdict

Between the client's rules and the checker lie the recorder and the translation into the types of `crabraft-check`. If one of them lost results, every sweep would only get greener: a lost write is visible only through a read that says *key missing*, and if that read is recorded as *no answer*, the history is fine again. The written histories don't notice this, because they are handed to the checker directly.

So this path has tests of its own. **For each result of section 11.3,** a test begins with what the client's rules are told: an answer, a time, or a refusal before sending. It goes through the recorder and the translation and ends with the verdict. Each result is used in a history whose verdict would change if another result were recorded in its place. One more test has a lost write that nobody sees except the final read of section 8.3.

**Weakest point.** The history shows what the client library reported. If the library reported a wrong result, for example *done* for a refused write, only the checker can notice, and only if some read contradicts it. The table of all ends of a request in the tests of `crabraft-kv` covers this directly.

## 12. The linearizability checker

### 12.1 The question

A history is **linearizable** if every operation can be given one moment between its start and its end, so that a single key-value store that runs the operations at these moments gives exactly the recorded answers. The checker answers *linearizable*, *not linearizable* or *Unknown*.

`crabraft-check` depends on no other crate of ours, not even for the type of a command. The simulator translates. Otherwise one mistake in `Cas` or `Append` could be in the product and in the checker, and they would agree. CI checks the dependency, and a test runs random lists of commands, including ones with equal values, through both models and compares every answer.

### 12.2 The sequential model

The state of one key is either *missing* or a byte string.

| Operation | State before | Allowed result | State after |
| --- | --- | --- | --- |
| `Get` | missing | *key missing* | missing |
| `Get` | *v* | *v* | *v* |
| `Put(w)` | any | *done* | *w* |
| `Append(w)` | missing | *done* | *w* |
| `Append(w)` | *v* | *done* | *v* followed by *w* |
| `Cas(e, w)` | missing | *key missing* | missing |
| `Cas(e, w)` | *e* | *done* | *w* |
| `Cas(e, w)` | *v*, not equal to *e* | *value didn't match* | *v* |

An unknown `Put` or `Append` is allowed in every state. An unknown `Cas` is allowed only if the state is *e*. In the other states it would change nothing, and an operation that nobody saw and that changed nothing doesn't need a place.

### 12.3 The algorithm

It is the search of Wing and Gong, with the table of visited configurations that Lowe added.

**Preparation**

1. Leave out operations that ended as *not sent* or *no answer*.
2. Split the history by key. Each key is searched on its own.
3. For each key, sort the operations: first those with an end, by the number of their start, then the unknown ones, by the number of their start. Give an unknown operation the end "infinite".

**Search for one key**

4. A **configuration** is the set of operations that already have a place, and the state after them. Begin with the empty set and *missing*. If there is no operation with an end, the key is linearizable.
5. An operation is a **candidate** if it has no place yet, and no other operation without a place has ended before it started. In numbers: its start is lower than the lowest end of all operations without a place.
6. Try the candidates in the order of step 3. Each attempt to apply one to the state is one **step** and counts against the budget.
7. If the model doesn't allow it, try the next candidate.
8. If it does, and all operations with an end now have a place, the key is linearizable. Unknown operations may stay without one.
9. Otherwise look up the new configuration in the table of visited ones. If it is there, try the next candidate. If not, add it, and go on from it with step 5.
10. If no candidate is left, go back to the previous configuration and try its next candidate. If there is none before the empty set, the key isn't linearizable.
11. If the budget is used up, the key is *Unknown*.

**Verdict.** All keys are searched, even if one of them gives *Unknown*. One key that isn't linearizable makes the history *not linearizable*. Otherwise one *Unknown* makes it *Unknown* (T5). Only if all keys are linearizable, the history is.

**The table compares exactly.** Its key is the whole set and the whole state. A hash may be used to find the place in the table, but equality is always decided on the full content. If only a hash were compared, two different configurations could be taken for one, and an untested one would be skipped. If the state were left out (H4), two orders of the same operations would count as one, although they end in different states.

**The budget is a number of steps per key,** never a time. Each key begins with the full budget, so an expensive key can't hide a mistake in another one. The order of the search is fixed, so the same history needs the same number of steps on every machine. The budget is set in Phase 6 from histories that are right and histories that are wrong (section 14.5).

### 12.4 Why it never accepts a wrong history

Suppose the search accepts. Then it has found an order of operations, starting with the empty set, that contains every operation with an end. Two things hold for it:

- **The answers are right.** Each operation was allowed by the model in the state that the operations before it had produced.
- **The order respects real time.** Suppose b came before a in real time, so b's end is lower than a's start. When a was chosen, b must have had its place already: otherwise a's start wouldn't have been lower than the lowest end, and a wouldn't have been a candidate. So b is before a in the order. An unknown operation without a place has no end, so it can't have come before anything.

Moments that fit this order exist: go through it and give each operation the latest start of all operations up to and including it. Because of the second point, that moment isn't after its own end. Equal moments are ordered as in the list.

### 12.5 Why it never rejects a right one

Suppose the history of a key is linearizable. Take one order that shows it, and remove every unknown `Cas` that changed nothing. The others don't notice.

- **Every operation of this order is a candidate when its turn comes.** Suppose it is a's turn, and some b without a place ended before a started. If b is later in the order, the order contradicts real time. If b isn't in the order at all, it is unknown and has no end. Both are impossible.
- **The model allows it,** because the states are the same as in the order.
- So the path to this order exists. The search leaves out a path only if its configuration was visited before. **What can follow depends only on the configuration:** the set decides who is a candidate, and set and state decide what is allowed. If the first visit led to no success, the second can't either. A configuration can't be met again while it is still being worked on, because the set grows with every step.

So without a budget, the search ends with success. With one, it can end as *Unknown*, but never as *not linearizable*.

**The split by key** loses nothing, because each operation uses exactly one key, and a history of several objects is linearizable if and only if the part of each object is (Herlihy and Wing 1990). This is one reason why operations on several keys are a non-goal.

### 12.6 Validation

A checker that says yes too often makes every test green. So it must pass the following before it judges the product (Phase 6).

**1. Written histories.** In this table, `c1 put 1 [1,4]` means: client 1, start with event 1, end with event 4. `?` marks an unknown result, `!` one that wasn't sent. If no key is named, it is `x`. The last column names the mutants of section 16 that this history catches. V21 runs with a budget of 3 steps per key.

| # | Verdict | What it shows | History | Catches |
| --- | --- | --- | --- | --- |
| L1 | yes | Nothing happened | (empty) |  |
| L2 | yes | Read of a missing key | c1 get missing [1,2] |  |
| L3 | yes | Write, then read | c1 put 1 [1,2]; c2 get 1 [3,4] |  |
| L4 | yes | Read during a write returns the old state | c1 put 1 [1,4]; c2 get missing [2,3] |  |
| L5 | yes | Read during a write returns the new value | c1 put 1 [1,4]; c2 get 1 [2,3] |  |
| L6 | yes | Two writes at once, the one that began first wins | c1 put 1 [1,3]; c2 put 2 [2,4]; c3 get 1 [5,6] | H4 |
| L7 | yes | Two appends at once, in the order of their ends | c1 append a [1,4]; c2 append b [2,3]; c3 get ba [5,6] | H4 |
| L8 | yes | Unknown write is seen | c1 put 1? [1,2]; c2 get 1 [3,4] | H1 |
| L9 | yes | Unknown write is never seen | c1 put 1 [1,2]; c2 put 2? [3,4]; c3 get 1 [5,6] |  |
| L10 | yes | Unknown write takes effect after its client went on | c1 put 1? [1,2]; c1 get missing [3,4]; c2 get 1 [5,6] | H1, H2 |
| L11 | yes | Unknown append in the middle | c1 append a [1,2]; c2 append b? [3,4]; c1 append c [5,6]; c3 get abc [7,8] | H1, H4 |
| L12 | yes | Cas succeeds | c1 put 1 [1,2]; c2 cas 1→2 done [3,4]; c1 get 2 [5,6] |  |
| L13 | yes | Cas on a missing key is refused | c1 cas 1→2 key missing [1,2]; c1 get missing [3,4] |  |
| L14 | yes | Cas is refused only because of an unknown write that nobody read | c1 put 1 [1,2]; c2 put 2? [3,4]; c1 cas 1→3 no match [5,6] | H1 |
| L15 | yes | Unknown Cas took effect | c1 put 1 [1,2]; c2 cas 1→2? [3,4]; c1 get 2 [5,6] | H1 |
| L16 | yes | Unknown Cas had no effect | c1 put 1 [1,2]; c2 cas 9→2? [3,4]; c1 get 1 [5,6] |  |
| L17 | yes | Write that was never sent, not seen | c1 put 1! [1,2]; c2 get missing [3,4] |  |
| L18 | yes | Read without an answer | c1 put 1 [1,2]; c2 get no answer [3,4]; c1 get 1 [5,6] |  |
| L19 | yes | Two keys, mixed | c1 put x: 1 [1,4]; c2 put y: 2 [2,3]; c3 get y: 2 [5,6]; c3 get x: 1 [7,8] |  |
| V1 | no | Stale read | c1 put 1 [1,2]; c1 put 2 [3,4]; c2 get 1 [5,6] | H5 |
| V2 | no | Value that nobody wrote | c1 put 1 [1,2]; c2 get 7 [3,4] |  |
| V3 | no | Lost write | c1 put 1 [1,2]; c2 get missing [3,4] | H5 |
| V4 | no | Two reads go back in time | c1 put 1 [1,2]; c1 put 2 [3,8]; c2 get 2 [4,5]; c3 get 1 [6,7] | H5 |
| V5 | no | Append applied twice | c1 append a [1,2]; c2 get aa [3,4] |  |
| V6 | no | Unknown append applied twice | c1 append a? [1,2]; c2 get aa [3,4] |  |
| V7 | no | Appends in the wrong order | c1 append a [1,2]; c2 append b [3,4]; c1 get ba [5,6] | H5 |
| V8 | no | Lost append | c1 append a [1,2]; c2 append b [3,4]; c1 get b [5,6] | H5 |
| V9 | no | Cas succeeds on another value | c1 put 1 [1,2]; c2 cas 9→2 done [3,4] |  |
| V10 | no | Cas refused with "other value" on the expected one | c1 put 1 [1,2]; c2 cas 1→2 no match [3,4] | H7 |
| V11 | no | Cas refused with "key missing" on an existing key | c1 put 1 [1,2]; c2 cas 1→2 key missing [3,4] | H5 |
| V12 | no | Two Cas from the same value succeed | c1 put 1 [1,2]; c1 cas 1→2 done [3,5]; c2 cas 1→3 done [4,6] |  |
| V13 | no | Write that was never sent is seen | c1 put 1! [1,2]; c2 get 1 [3,4] |  |
| V14 | no | Unknown write is seen and disappears | c1 put 1 [1,2]; c2 put 2? [3,4]; c3 get 2 [5,6]; c3 get 1 [7,8] | H5 |
| V15 | no | Unknown write is seen before it began | c1 get 1 [1,2]; c2 put 1? [3,4] | H5 |
| V16 | no | Error only in the second key | c1 put x: 1 [1,2]; c1 get x: 1 [3,4]; c2 put y: 2 [5,6]; c2 get y: missing [7,8] | H5, H6 |
| V17 | no | Stale only by event number, all at the same time | c1 put 1 [1,2]; c1 put 2 [3,4]; c2 get 1 [5,6] | H5, H8 |
| V18 | no | Unknown Cas that didn't fit is seen | c1 put 1 [1,2]; c2 cas 9→2? [3,4]; c1 get 2 [5,6] |  |
| V19 | no | Cas refused with "other value" on a missing key | c1 cas 1→2 no match [1,2] | H7 |
| V20 | no | Error only in the first key | c1 put x: 1 [1,2]; c1 get x: missing [3,4]; c2 put y: 2 [5,6]; c2 get y: 2 [7,8] | H5 |
| V21 | no | Budget of 3 steps per key: the first key is Unknown, the second one is wrong | c1 put x: 1 [1,3]; c2 put x: 2 [2,4]; c3 get x: 1 [5,6]; c1 put y: 3 [7,8]; c2 get y: missing [9,10] | H5, H6 |

**2. Brute force.** At least 20,000 random histories with up to six operations and up to three clients, compared with a second program that tries every subset of the unknown operations in every order. The two share no code: the brute force has its own model, doesn't split by key, and tests real time on whole pairs. A third of the histories use two keys. They come from a simulated register with several clients, and about half are changed afterwards in one place, because random answers would nearly always be wrong for simple reasons. The test fails if one of four groups is empty: accepted or rejected, each with and without unknown operations.

**3. Long histories.** Brute force is limited to a few operations, and mistakes that appear only from 65 operations on would stay hidden, for example in a set made of 64-bit words. So histories with 200 operations on one key, with 3 clients and 8 unknown writes, are produced from a random order, which makes them linearizable. Every second operation is a read, which keeps the search short, and there is no budget. The unknown writes come last in the order of step 3, so their numbers in the set are above 64. The same histories, with the answer of one read replaced by a value that nobody wrote, must be rejected.

**4. An independent checker.** In Phase 7, Maelstrom judges the real cluster with Knossos.

**Weakest point.** The search takes exponential time in the worst case, and unknown operations make it worse, because they stay candidates until the end. **Rejecting a wrong history costs far more steps than accepting a right one:** for a right one, the first order that fits ends the search, for a wrong one every order must be tried. So a budget that was measured only on right histories looks generous, and a real mistake would end as *Unknown*. If too many runs end as *Unknown*, the only good answer is a smaller workload per key. A larger budget only moves the limit.

## 13. Replaying and minimizing a failure

### 13.1 One replay line

Every failure, including a panic, prints one line that repeats it (D5):

```text
CRAB_SEED=4821 cargo nextest run -p crabraft-sim --locked -E 'test(=sweep_1)'
```

For PowerShell, a second line begins with `$env:CRAB_SEED=4821;`. A failing kept schedule prints `CRAB_SCHEDULE=<file>` in place of the seed.

With `CRAB_SEED`, each part of the sweep runs only this seed, whether or not it is one of its own (section 14.2), and writes the readable trace to a file. It doesn't demand any counts, because one run can't reach them. So a variable that somebody forgot to clear would turn a sweep into a single run. Therefore the sweep fails if `CRAB_SEED` or `CRAB_SCHEDULE` is set while the variable `CI` is set, and otherwise its last line says "1 seed replayed, no sweep".

To catch a panic with its seed, the sweep runs each seed inside `catch_unwind`. The settings of the build must not decide the result, so sweeps always run with overflow checks, also if a later phase turns on optimization for tests.

### 13.2 Kept schedules

A seed repeats a failure only as long as the code stays the same. After any change to the product or to the generator, the same number can lead to another run. A "regression test" that only keeps the seed would go on passing and test nothing. So the **minimized schedule** is kept, as a file in `crates/sim/kept/`. One test runs all of them.

A schedule can go stale too: the core draws its own timeouts, and an extra message can lead the run past the dangerous moment. So each file names a **condition** that its run must reach. If it doesn't, the test fails as *stale*. The file is then replaced by a new schedule or a script that reaches the same condition. It is never just deleted (T1). If the run of a stale file also breaks a property, the property is reported first.

The file is JSON, one file per failure, read with `serde_json`. Unknown fields are an error.

| Field | Content |
| --- | --- |
| `version` | Version of this file format, now 1. A file with another version fails the test; it isn't guessed |
| `note` | One sentence: what went wrong |
| `commit` | The commit on which it failed. Only for the record |
| `seed` | Needed for the run: first election timeouts, message fates and the details of entries are looked up from it (section 4.3) |
| `settings` | All settings of section 6.4, with their values. The switch and the first ticks are lists with one value per node, in the order of the ids |
| `schedule` | The entries, each with its number, time, kind and arguments. The numbers are those of the original run, because they select the streams |
| `condition` | A name from the list below |
| `expect` | `pass`, or the name of the property that breaks |

```json
{
  "version": 1,
  "note": "The leader counted copies of an entry from an older term.",
  "commit": "0000000",
  "seed": 4821,
  "settings": { "nodes": 5, "switch": ["on", "on", "on", "off", "on"], "heartbeat_ticks": 2, "election_ticks": 9 },
  "schedule": [
    { "number": 7, "at": 41200, "kind": "crash", "target": "leader", "how": "power", "operation": 3, "down": 9000 }
  ],
  "condition": "old_term_entry_on_majority",
  "expect": "pass"
}
```

The example is shortened: a real file names every setting, and a missing one is an error. With default values, a later change of a default would change old files without notice.

**`expect` has two uses.** The minimizer writes the name of the broken property. So the file can be run before the repair, and it must fail in exactly this way. The commit with the repair changes it to `pass`. In the main branch, only `pass` is allowed: with the variable `CI` set, any other value fails the test.

**The conditions** are the situations of section 8.4, for example "an entry of an older term is on a majority and not committed", "a synced entry was replaced", "a last record was written again with an effect". The counts of a sweep use the same code and the same sources (section 8.4). A condition describes the situation, not the mistake. Before a file is accepted, the run must reach the condition with the broken code and with the repaired code, and fail only with the broken one.

### 13.3 The minimizer

**Input:** settings, seed, schedule, and the name of the first broken property. **Output:** a file as above, with fewer entries, and the list of conditions that the run reached. A person chooses the right one.

A shorter schedule is **better** only if its run fails with the **same property**. For a panic, the name contains the file and the line. The path is written with `/`, because Windows reports it with `\`. *Unknown* isn't the same as *not linearizable*.

1. Run the original again. If the result or the hash differs, stop: this is a mistake in the determinism, and it comes first.
2. If the failure came during the faulty period, remove all entries that begin after it.
3. **Faults that act on nodes, and partitions:** remove parts of the list. Begin with halves, then quarters, and so on down to single entries. After each success, go on with the shorter list. Repeat with single entries until none can be removed.
4. **Weather, holds, slow disks and tick rates:** the same.
5. **Clients:** remove whole clients, then single operations as in step 3.
6. **Times:** halve the durations, one entry at a time, as long as the failure stays. Then shorten the faulty period to the end of the last entry.
7. If steps 4 to 6 changed anything, begin again at step 3.

The limit is **2,000 runs**, not a time, so the result is the same on every machine. When it is reached, the best schedule so far is written, with the note "limit reached".

**What can't be removed:** the healed period, its restarts, the last write and the final reads. Without them, every cluster would fail the progress check. The settings stay too, because another number of nodes is another test. The only exception is the length of the faulty period (step 6), which may also fall below the range of section 6.4.

**Another property.** If a shorter schedule breaks a different property, it isn't used, because then the result would no longer show the original failure. It may be a second mistake (T1). So the first schedule for each other property is saved in a file of its own, and the report names it.

**Why removing works at all:** every entry is harmless in any state and contains its own end (section 6.1), and removing one leaves the random choices of the others in place (section 4.3).

**Weakest point.** The result is small, but not the smallest: no single entry can be removed, while a pair perhaps could. And the core's own timeouts still shift on a node when its inputs change. So a removal can fail for a reason that has nothing to do with the mistake, and the result is larger than needed.

## 14. The number of seeds

### 14.1 In CI

The sweep runs a **fixed number *N* of seeds, always 0 to *N* − 1**. It is a constant in the code. So a failure belongs to the change that is tested, and not to new luck. With a time limit instead, a slower machine would test less without telling anyone.

**How *N* is fixed:**

1. Run the sweep three times on each of the two CI systems and note the seeds per second.
2. Take the slowest of the six values. The target for the sweep is 5 minutes. *N* is half of what this speed allows in that time, rounded down to a multiple of 1,000. The half is the reserve for slower machines.
3. Check that every count of section 8.4 that this phase promises is above 0 in each part (section 14.2), with at least 10 events of each kind in the whole sweep. If not, the generator's ranges are wrong, not the number.
4. Write *N*, the six values, the commit and the toolchain into the commit message.

This happens for the first time at the end of Phase 2, and again at the end of each phase from 3 to 8, because runs get longer.

**Lowering *N*** needs its own commit with a new measurement, never the commit in which a seed fails (T1). A time limit for the CI job exists too, at three times the target. It is a safety net, and reaching it fails the job.

The **maximum number of events** per run is fixed in the same way: ten times the largest number seen in the sweep.

### 14.2 Parts

The sweep is split into 4 tests, `sweep_0` to `sweep_3`. nextest runs each test in its own process, so they use several cores without threads in our code. Part *p* runs the seeds with remainder *p* when divided by 4, so seed 4821 belongs to `sweep_1`. Each part must reach all promised counts and must report *N* / 4 runs.

### 14.3 The nightly run

A second workflow runs every night on both systems, with other seeds: they begin at 2³² + (number of the workflow run) × *M*, and there are *M* of them. GitHub keeps this number when a run is repeated, so repeating a night repeats its seeds. *M* comes from the same measurement as *N*, with a target of 30 minutes.

The nightly run compares the hashes of both systems like CI. Its limit for *Unknown* is the one in section 8.5. A failing seed is minimized and kept as a file. It doesn't join the seeds in CI.

*Limits of the platform:* scheduled workflows run only on the default branch, and in a public repository they are switched off after 60 days without activity. So the release checklist asks for the date of the last night that ran.

### 14.4 Comparing both systems

With the variable `CRAB_HASHES=<folder>`, each part writes a file with one line per seed: the seed, the hash of the trace, the checker's verdict and its steps. Each of the two jobs uploads its files. A third job needs both, downloads them, sorts the lines and compares them. The script gets the first seed and the number of seeds, so the nightly run uses it too:

1. Both lists must have exactly one line for each of these seeds. Otherwise two empty lists would be equal.
2. The lists must be the same. If not, the job prints the first 10 seeds that differ.

The step that compares is a small script with its own test: two equal lists, one difference, one missing line, and two empty lists.

### 14.5 The checker's budget

The budget is measured in Phase 6, with the unbroken code, on two groups of histories:

- **Right ones:** all histories of the sweep.
- **Wrong ones:** the same histories, each with one read changed to an older value. The changed read gets the answer of an earlier read of the same key, if a write **to this key** that is *done* started after that earlier read had ended, and ended before the changed read started. Since every value is written only once, the old state can't come back, so the new history is certainly wrong. This is done for each key on its own, so one history can give several wrong ones. In each key, the change is made to the last read for which this is possible, and it gets the answer of the latest earlier read that fits. A key without such a read is counted and left out.

The budget is ten times the largest number of steps that a single key needed in either group. If that is more than one million steps, the workload per key gets smaller, and the measurement is repeated. The checker must reject every history of the second group. The commit message contains the largest number of steps in each group.

Without the second group, a real mistake could end as *Unknown*. In CI that would still be a red sweep, but with the wrong reason, and in the campaign a mutant would survive because the checker gave up.

**Weakest point.** The same seeds in every CI run find the same things. A mistake that none of the *N* seeds reaches is found only at night, possibly days after the change that made it.

## 15. Rule table

"Phase" is the phase that builds the rule and its test.

| Rule | Section | Test | Mutant | Phase |
| --- | --- | --- | --- | --- |
| D1 Randomness only from the seed | 4.3 | Fixed expected values for the function that draws from a range, and for one number of every stream. `clippy.toml` bans clocks, threads and the maps with random order | None: any other source changes the constants of D4 | 2 |
| D2 No bytes that depend on the platform | 10.2 | Expected bytes for one event of each kind | None: the comparison of both systems checks the rule itself | 2 |
| D3 Ordered containers | 4.1, 10.3 | The same seed twice in one process | H21 | 2 |
| D4 The same hash on both systems | 10.3, 14.4 | Constants, and all hashes of the sweep compared in CI. The comparison has its own test | H21 | 2 |
| D5 One replay line | 13.1 | A run that fails on purpose, and one that panics: the line is there, and running it gives the same failure | None: the test checks the output itself | 2 |
| T1 A failing run is a finding | 13.2, 14.1 | A kept schedule that doesn't reach its condition fails as *stale*. The rest is a rule for people: lowering the number of seeds, raising a limit or changing a range needs its own commit | None: no code | 2, 6 |
| T2 A record outside the nodes | 9 | One hand-made view for each property and promise. From Phase 8, the self-test of *Clean up* (section 9.2) | H15, H16, H17 | 2, 3, 8 |
| T3 Counts for each promised fault, and a condition for each kept schedule | 6.2, 8.4, 13.2 | A sweep with a promised fault switched off must fail. A schedule whose entries all have no effect must give 0 for every fault | H20 | 2 |
| T4 A healed period with progress | 8.3 | A run with the limit 0 must fail, in each of the three forms | H19 | 2, 3, 5 |
| T5 *Unknown* isn't a pass | 12.3, 8.5, 14.5 | With a budget of 1 step, the sweep must fail | H3 | 6 |
| T6 Failed only if nothing was sent | 11.3, 11.5 | A table of all ends of a request. The way from an answer to a verdict | H9, H24, H25 | 5, 6 |
| T7 Order from the numbers of the events | 11.2 | History V17: all events at the same time | H8 | 6 |

**Weakest point.** T1 is mostly a rule for people. No test notices when somebody removes a failing seed in a commit with a harmless title.

## 16. Mutants and the campaign

### 16.1 Mutants of the test tools

`M` mutants break the product, `H` mutants break the tools. A sweep can't find an H mutant: a blind tool makes a sweep greener. So each needs a **self-test with a known right answer**. The self-tests run in CI, all the time, on the unbroken tools.

| # | Exact change | Self-test that must fail | Phase |
| --- | --- | --- | --- |
| **Checker and histories** | | | |
| H1 | 12.3, step 1: operations that ended as *unknown* are left out too | Histories L8, L10, L11, L14 and L15 | 6 |
| H2 | 12.3, step 3: an unknown operation gets the start of the client's next operation as its end | History L10 | 6 |
| H3 | 8.5: the sweep counts *Unknown* as a pass | A sweep with a budget of 1 step | 6 |
| H4 | 12.3, step 9: the table compares only the set, not the state | Histories L6, L7 and L11, and the comparison with brute force | 6 |
| H5 | 12.3, step 5: every operation without a place is a candidate | Histories V1 and V3, among others | 6 |
| H6 | 12.3: only the first key is searched | Histories V16 and V21 | 6 |
| H7 | 12.2, last row: *value didn't match* is allowed in every state | Histories V10 and V19 | 6 |
| H8 | 11.2: a is before b if a ended at an earlier virtual time than b started | History V17 | 6 |
| H9 | 11.3: "not the leader" ends a write as *not sent* | Table of all ends of a request. Script: the first copy arrives late and is applied, and the write must end as *unknown* | 5 |
| H24 | 11.5: a result gets lost on the way to the checker. Two versions, and each must be caught: (i) *key missing* of a `Get` is recorded as *no answer*; (ii) a refused `Cas` is recorded as *not sent* | The tests of section 11.5 for these results | 6 |
| H25 | 8.3: the final reads run, but aren't recorded | The test of section 11.5 with the lost write that only the final read sees | 6 |
| **Simulated disk** | | | |
| H10 | 7.2: a power failure keeps all pending changes | Disk test: among 100 power failures with different numbers, some must lose bytes | 4 |
| H11 | 7.2: pending changes survive only in order, so nothing survives after the first lost one | Disk test: among 100, a later write must survive without an earlier one | 4 |
| H12 | 7.3: after a failed sync, the next successful sync covers the abandoned changes | Disk test: failed sync, successful sync, power failure. Among 100, some must lose the data | 4 |
| H13 | 7.2: a killed process loses the pending changes | Disk test: after a kill, all bytes must be readable | 4 |
| H14 | 7.2: a new file is durable without a sync of its folder | Disk test: file synced, folder not. Among 100 power failures, some must remove the file | 4 |
| **Record and simulator** | | | |
| H15 | 9.1: at the restart of a node, its votes and leaderships are removed from the record | Views: node 1 leads term 3 and restarts, then node 2 leads term 3 | 2 |
| H16 | 9.1: a committed entry is overwritten by the last node that shows one | Views: two nodes with different committed entries at one index | 3 |
| H17 | 9.2: the properties are checked only at the end of a run | Views: a second leader of a term, which steps down before the end | 2 |
| H18 | 5.1, point 1: a cut link delivers | Network test: no message may arrive over a cut link. The count of cut messages is 0 | 2 |
| H19 | 8.3: the result of the progress check is ignored | A run with the limit 0 | 2 |
| H20 | 8.4: a promised count of 0 is ignored | A sweep with a promised fault switched off | 2 |
| H21 | 4.1: the waiting events are kept in a `HashMap` and searched for the lowest time only | The same seed twice in one process | 2 |
| H23 | 7.4: after a crash, the exit still lets messages out | A crash at the first of several messages of one `Ready`. None of the **later** ones may enter the network. The first may, by chance (section 7.4) | 2 |
| **Minimizer** | | | |
| H22 | 13.3: a shorter schedule is better if any property breaks | An artificial run: entries 3 and 5 together break property A, entry 8 alone breaks B. For A, the result must be exactly 3 and 5, and B must be saved | 6 |

*H10 to H14:* with 100 different numbers, a disk without a mistake fails such a test only if chance never does something that it does about half of the time. The numbers are fixed, so the result is the same in every run.

*H21* needs a schedule in which several events have the same time. If all times were different, the order of a map wouldn't matter.

### 16.2 The campaign

The campaign measures whether the tests find mistakes that are known to be there. It runs in Phase 6 on 27 of the 29 M mutants. M11 and M27 need snapshots. So in Phase 8 all 29 run on the final code. The 25 H mutants run each time as well.

**Before:** the number of seeds, all limits of section 8.5, all ranges of section 6.4 and the checker's budget are fixed and committed. The campaign uses the seeds of CI, the same for every mutant.

1. Make a separate clone of the commit. **The unbroken code must pass** everything, or the campaign doesn't begin.
2. Apply one mutant. Each is a patch that must fit exactly one place. If it doesn't fit, or the code doesn't compile, the result is *not run*, never *caught*.
3. *If the table of the Raft design demands a script:* run it. It must fail with the named detector.
4. *If it demands a sweep:* run the seeds in order until the named detector reports, or all are used.
5. Minimize the first such run.
6. Take the patch back, check that no file differs from the commit, and go on.

**A script and a sweep are judged separately.** If both are demanded, both must catch the mutant.

**The named detector** is the first one in the column "Expected detector" of the Raft design, section 17, with these exceptions:

| Mutant | Named |
| --- | --- |
| M4 | Any of Log Matching, Commit order and Leader Completeness. Which one is first depends on the entries that follow |
| M7 | Script: the test of duplicates. Sweep: the checker |
| M8 | (i) Stored state. (ii) Order of indexes. The script has both cases, and each needs its own detector. For the sweep, one of the two is enough |

**A run goes on after the first report,** to its normal end, with the healed period, the final reads and the checker. Outside the campaign a run stops at the first failure. Here it must not, because the named detector may come second, and the checker works only on a whole history. Everything that is reported after changing one place comes from that change, so a late report is still evidence. After a failed progress check, the final reads and the checker still run, each with its own limit. When a limit has passed, the client gives up its open operation, and the recorder closes it: a write as *unknown*, a `Get` as *no answer*. Then the run goes on with the next step. An answer that arrives later is ignored, so no operation gets two ends (section 11.4, rule 3). A run can't go on after a panic: if the panic comes before the named detector, the seed doesn't count.

| Result | When |
| --- | --- |
| *Caught* | The named detector reported |
| *Caught by another* | Only other detectors reported. This is a finding: either the prediction or the named detector is wrong |
| *Survived* | Nobody reported. A finding |
| *Not run* | The patch didn't fit, the code didn't compile, or the time wasn't there. With the reason |

*Unknown* from the checker isn't a detection. A mutant that isn't caught, while some of its runs ended as *Unknown*, may have survived only because the budget was too small. The table shows this, so nobody takes it for a gap in the tests, or the reverse. A finding is resolved by a better test, never by changing the demand in the table without a reason that is written down.

**The output table** has one row per mutant and demand, so M1 has one for its script and one for its sweep:

| Column | Content |
| --- | --- |
| Mutant, change | Number and one sentence |
| Demanded | Script or sweep |
| Named detector | As above |
| Result | One of the four |
| First detector | The one that reported first, also if it isn't the named one |
| Seeds to detection | Number of seeds up to and including the first that counts. For a script: empty |
| Seeds in total | *N* |
| *Unknown* | Number of runs in which the checker gave up. If the mutant isn't caught and this isn't 0, the result says so, for example "Survived, 12 runs *Unknown*" |
| Entries before and after minimizing | Two numbers |

Above the table stand the commit, the toolchain, the system, *N*, and the result of the unbroken code. A second table lists the H mutants with their self-test and result.

**Held messages.** For M1 and M10 in Phase 6, and M27 in Phase 8, the sweep runs twice over **all** *N* seeds, with and without holds. Reported are the number of seeds that detect, and the number of seeds to the first detection. The first number decides as in section 6.3. The second depends too much on luck and is only shown beside it. The decision is final after Phase 8.

**Weakest point.** The mutants are the mistakes that we thought of, and each is one change in one place. The campaign shows that the tests find these. It isn't a measure for the mistakes that nobody listed.

## 17. Alternatives considered

| Alternative | Why not |
| --- | --- |
| Two versions of the storage, one on files and one in memory | Rejected by author: simulated crashes would never run the real format, rollover or recovery |
| The loop around the core written separately in simulator, server and adapter | The order of work would be tested only in the simulator's copy |
| Calculating a whole `Ready` at once and holding its messages back until the sync time is over | The checks couldn't look between two steps |
| A time limit for the seeds in CI | Rejected by author: the number of seeds would depend on the machine |
| A time limit for the checker | Rejected by author: the same history could get different verdicts |
| One random stream for everything | One event less would change every later choice |
| Recording all random choices and playing them back while minimizing | After the first difference, the record no longer fits the run. Looking up needs no record |
| The seed of a restarted core from the start number | Removing one crash would change all later starts of the node |
| Lost bytes of a new file always read as zeros | Mutant M20 would survive, and nothing would show that K7 is needed |
| Keeping the failing seed in CI | Rejected by author: after the next change it no longer tests that mistake |
| The hash function of the standard library, or `derive(Hash)` | The algorithm may change, and lengths are hashed as `usize` |
| FNV-1a | Misses swapped values in a sum |
| turmoil in place of our own simulator | It simulates the network for tokio code, not our disk and not single steps of the core. It is used in Phase 7 for the server |
| Porcupine or Knossos as the checker in the tests | Written in Go and Clojure, so outside the test process. Knossos comes in through Maelstrom in Phase 7 |
| Telling the node's code that a crash is simulated | The server would never run that branch |
| Closing an unknown write when a later write of the same session has been answered | The session rules allow it, and the search would be shorter. But a mistake in our reasoning about sessions would then be part of the checker. Possible later, if *Unknown* becomes too frequent |
| Choosing schedules by code coverage | Needs its own tooling, and the counts already show whether the interesting situations occur |

**Weakest point.** The simulator, the disk and the checker are all our own, written with the same understanding of the problem. A misunderstanding can be in the product and in the tools at once. Only the external tools of Phase 7 look from outside, and they see only what a client sees.

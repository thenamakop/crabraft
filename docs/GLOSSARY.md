# Glossary

The words that crabraft uses in its code and documents. One word stands for one thing. "Other names" are words from the Raft and Jepsen literature, or from earlier texts, that mean the same.

## Raft

**Node**: One member of the cluster, with a fixed id and its own data folder.
_Other names_: server, replica, peer (seen from another node)

**Term**: A numbered period with at most one leader. The number never goes down on a node.

**Index**: The position of an entry in the log. The first entry has index 1.

**Entry**: One item of the replicated log: an index, a term, and a command or a no-op.

**No-op**: The empty entry that a new leader appends first, so that entries of earlier terms can be committed.

**Majority**: More than half of all members, whether they are running or not. Any two majorities share at least one node.
_Other names_: quorum

**Commit**: To establish that an entry is stored on a majority and will never be replaced. Only the leader decides this, and it counts copies only for entries of its own term.

**Apply**: To run a committed entry on the state machine, in the order of the indexes.

**Hard state**: The term and the vote of a node. They must be on disk before any message that depends on them leaves. They are part of every log record, not a file of their own.

**Snapshot**: A copy of the state machine, with its sessions, that replaces all entries up to one index.

**Ready**: The list of work that the core hands to its caller: what to store, send, apply and answer, in a fixed order.

**ReadIndex**: The way to read without writing to the log. The leader notes an index, proves with a round of heartbeats that it is still the leader, and answers once it has applied everything up to that index.

**PreVote**: A question before an election: would you vote for me? It changes no term and no vote.

**CheckQuorum**: The rule that a leader steps down if it hasn't heard from a majority for a while.

## Storage

**Log record**: One framed and checksummed unit in a log file. It can hold many entries, or none.
_Not to be confused with_: the record (below)

**Segment**: One file of the log. When it is full, the log continues in the next one.

**Durable**: Still there after a power failure. Data is durable only after a successful sync.

**Killed process and power failure**: The two kinds of crash. After a killed process, everything that was written can still be read. After a power failure, only what was synced is certain.

## Clients

**Session**: What the state machine remembers about one client, so that a repeated write isn't executed twice.

**Operation**: One request of a client as its user sees it, however often it is sent.

**History**: The list of the starts and ends of all operations of a run, in the order in which they happened.

**Unknown** (of an operation): The result of a write that may have taken effect, may still do so, or never will.
_Other names_: info operation

**Linearizable**: A history is linearizable if every operation that got an answer can be given one moment between its start and its end, so that one simple key-value store, handling the operations in that order, gives the same answers. An unknown write may get a moment at any time after its start, or none at all, because it may never take effect.

**Linearization point**: The one moment at which an operation takes effect.

## Testing

**Seed**: The number from which the simulator derives everything that is random in a run. The same seed and the same code give the same run.

**Schedule**: The list of faults and client operations of a run, with their times.
_Other names_: nemesis (the part with the faults)

**Fault**: One disturbance in a schedule, for example a crash, a partition or a slow disk.

**Run**: One simulated cluster, from its creation to the verdict.

**Healed period**: The last part of a run. All faults have ended, and the cluster must make progress.

**Sweep**: Many runs with different seeds, judged together.

**Script**: A test with a fixed order of events, for a situation that random runs rarely reach.

**Property**: A statement about the nodes that must hold after every step, for example "at most one leader per term".
_Other names_: invariant, safety property

**The record**: What the simulator remembers about all nodes, outside of them. It only grows.

**Verdict**: The answer of the checker about a history: linearizable, not linearizable, or *Unknown* if its budget wasn't enough. *Unknown* isn't a pass.

**Mutant**: A copy of the code with one deliberate mistake. The tests must catch it.

**Kept schedule**: A shortened schedule of an earlier failure, stored with the condition that its run must reach.

# ADR 0014: Stop the node when safety is already broken

- Status: Accepted
- Date: 2026-12-24
- Deciders: Maulik Gupta

## Context

Some messages can't exist if Raft works, for example an `AppendEntries` from another leader in our own term, or an entry that differs from one we have committed. If such a message arrives, either our log or the sender's is wrong.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Ignore it | The node stays up | A node that may be wrong goes on voting and serving reads |
| Panic | Simple | Untrusted input could crash a node, and the evidence is lost |
| Stop with a reason | The damage doesn't spread, and the evidence is kept | One faulty peer can stop the whole cluster |

## Decision

The core tells two cases apart. A malformed or impossible message is ignored, with a reason, and never causes a panic. Evidence that safety is already broken stops the core for good. The process ends with exit code 22 ([Raft core design](../designs/raft-core.md), sections 6.2, 6.3 and 7.1).

## Consequences

The documentation says that a service manager must not restart a node after code 22, and that the folders of all nodes must be kept. In the simulator, such a stop always fails the run. One faulty peer that sends such messages to every node stops the cluster. This is accepted: wrong answers are worse than none.

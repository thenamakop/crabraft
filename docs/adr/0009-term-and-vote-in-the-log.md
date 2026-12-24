# ADR 0009: Store term and vote in the write-ahead log

- Status: Accepted
- Date: 2026-12-24
- Deciders: Maulik Gupta

## Context

A node must not forget its term and its vote, because a second vote in the same term can elect two leaders. Both change together with log entries, and both must be on disk before a message that depends on them leaves. The first plan was a small file of its own, replaced by a rename.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| A file of its own, replaced by rename | Easy to read; the usual textbook answer | Two files to keep in order; no documented durability for the rename on Windows |
| Two alternating slots in one file | No rename | A second format and a second recovery path |
| Records in the log | One file, one format, one sync, one recovery path | Every record repeats 17 bytes for term and vote |

## Decision

Every log record carries the current term and vote. If only the term or the vote changes, a record without entries is written. Recovery takes both from the last valid record ([Raft core design](../designs/raft-core.md), sections 13.1 and 13.5).

The commit index isn't stored. After a restart it begins at the snapshot index and is learned again.

## Consequences

One sync covers entries, term and vote. Old segments can be deleted, because every later record repeats both values. If the last records are damaged after they were acknowledged, a vote can be lost with them. The fault model excludes this, and the design lists it as a documented limit (section 13.10).

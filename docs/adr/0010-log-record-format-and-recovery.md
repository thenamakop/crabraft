# ADR 0010: Use checksummed log records and refuse damage in the middle

- Status: Accepted
- Date: 2026-12-24
- Deciders: Maulik Gupta

## Context

After a crash, the end of the log may be torn. That is normal and must be repaired. Damage before the end is not: cutting there would drop entries, a term or a vote that the node has acknowledged.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Always cut at the first broken record | The node always starts | Drops acknowledged entries without telling anyone |
| Repair from other nodes | The node recovers without help | Changes the consensus protocol |
| Cut a damaged tail, refuse damage in the middle | No promise is broken silently | Some nodes don't start, and somebody has to look |
| The same, with a repair command or `--force` | A way out for the operator | An operator could break a promise that the node made |

## Decision

Segments of framed records, with one sync per record. Each record starts with 50 fixed bytes: length, CRC32C, segment id, position, sequence number, type, term and vote. Segment id, position and number show whether a record belongs where it stands, so old blocks of a deleted file aren't taken for data.

Recovery first reads and decides, and only then changes anything. It cuts a damaged tail and refuses to start on damage in the middle. There is no repair command and no `--force`. A failed sync stops the node and is never retried ([Raft core design](../designs/raft-core.md), sections 13.2 to 13.9). Segments have 8 MiB by default.

Real files and the simulated disk use the same implementation; [ADR 0004](0004-deterministic-simulation-first.md) records why.

## Consequences

Every operation that writes is a numbered crash point with a test. A refused start changes no byte and has its own exit code. A new format needs a new version number, and the first fields stay where they are in every version.

# ADR 0012: Give clients sessions that expire by log order

- Status: Accepted
- Date: 2026-12-24
- Deciders: Maulik Gupta

## Context

A client that gets no answer sends its write again. Without protection, the write would be applied twice. The state machine must remember what it has executed, but not forever, and every node must forget the same thing at the same place in the log.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| No sessions | Simple | A repeated `append` is applied twice |
| Expiry by time | Idle clients disappear after a known time | Needs a clock that all nodes agree on |
| Expiry by log order | Depends only on the log | Many new clients can push out one that is still active |

## Decision

A client registers first, and the log index of its registration is its id. It has one open request at a time, with a sequence number. The table holds at most 1,024 sessions. When it is full, the session that was used longest ago, counted in log indexes, is removed ([Raft core design](../designs/raft-core.md), section 11).

An expired session is an error with the result "outcome unknown". The client never sends the write again in a new session.

## Consequences

Retries are safe as long as the session exists. Each `crabctl` write registers a client, so 1,024 of them expire every idle session. The limit is part of the format, because nodes with different limits would drift apart. It is chosen, not measured. Reads don't use sessions.

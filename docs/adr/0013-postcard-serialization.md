# ADR 0013: Use postcard for records and messages

- Status: Accepted
- Date: 2026-12-24
- Deciders: Maulik Gupta

## Context

Log entries and network messages need a compact format whose bytes don't depend on the platform and stay readable by later versions. ADR 0006 named postcard and bincode as candidates.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| postcard 1.x | Documented, stable wire format since 1.0; compact; works without the standard library | Adding or reordering fields is a format change |
| bincode | Widely known | No longer maintained (RUSTSEC-2025-0141) |
| Protobuf | Rules for changing schemas | A build step, and more than an internal protocol needs |

## Decision

postcard 1.x for the entries in log records and for all messages. Our own version number stands in front of both ([Raft core design](../designs/raft-core.md), sections 4 and 13.2). Variants are only added at the end. No type that is stored or sent contains `usize`, a floating-point number or a map with random order. The fixed fields of a log record are written by hand, little-endian, without postcard.

## Consequences

Decoding can fail and returns an error, never a panic. Bytes that are left over after decoding are an error too. Any other change to a stored type needs a new format version. The move to postcard 2 would be a new decision.

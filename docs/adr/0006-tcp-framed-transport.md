# ADR 0006: Use length-delimited frames over TCP for node-to-node and client traffic

- Status: Proposed (resolve in Phase 1; serializer chosen in Phase 1)
- Date: 2026-12-21
- Deciders: Maulik Gupta

## Context

Nodes exchange RequestVote, AppendEntries, InstallSnapshot and their responses; clients send commands. The protocol is internal; interoperability with other systems isn't a goal. Maelstrom uses its own JSON protocol over stdin/stdout through a separate adapter.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Length-delimited frames over TCP with a compact serde format | Few dependencies; full control; easy to fuzz; works with turmoil | Hand-rolled connection management |
| gRPC (tonic) | Tooling, streaming, schemas | Protobuf build step; heavier; more to learn that isn't Raft |
| HTTP/JSON | Debuggable with curl | Verbose; slower; awkward for streaming snapshots |

## Decision (proposed)

Length-delimited frames over TCP, a versioned message envelope, a maximum frame size, and a compact serde format (candidates: postcard, bincode; decided in Phase 1 from current documentation).

## Consequences

Decoding is untrusted input: errors close the connection and never panic. The CLI uses the same client protocol.

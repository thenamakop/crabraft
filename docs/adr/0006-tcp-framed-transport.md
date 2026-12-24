# ADR 0006: Use length-delimited frames over TCP for node-to-node and client traffic

- Status: Accepted
- Date: 2026-12-24 (proposed on 2026-12-21)
- Deciders: Maulik Gupta

## Context

Nodes exchange RequestVote, AppendEntries, InstallSnapshot and their responses; clients send commands. The protocol is internal; interoperability with other systems isn't a goal. Maelstrom uses its own JSON protocol over stdin/stdout through a separate adapter.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Length-delimited frames over TCP with a compact serde format | Few dependencies; full control; easy to fuzz; works with turmoil | Hand-rolled connection management |
| gRPC (tonic) | Tooling, streaming, schemas | Protobuf build step; heavier; more to learn that isn't Raft |
| HTTP/JSON | Debuggable with curl | Verbose; slower; awkward for streaming snapshots |

## Decision

Length-delimited frames over TCP, of at most 4 MiB, with a versioned message envelope and postcard as the format ([ADR 0013](0013-postcard-serialization.md)).

Every connection starts with a handshake that names the node id and the fingerprint of the cluster ([Raft core design](../designs/raft-core.md), section 13.8). A snapshot travels on a TCP connection of its own, in pieces of at most 1 MiB, and both sides give up after 10 seconds without a new piece (section 6.4).

## Consequences

Decoding is untrusted input: errors close the connection and never panic, and the length of a frame is checked before memory is allocated. A wrong fingerprint closes the connection and never stops a node. The CLI uses the same client protocol.

# ADR 0011: Include PreVote and CheckQuorum behind one switch

- Status: Accepted
- Date: 2026-12-24
- Deciders: Maulik Gupta

## Context

Plain Raft is safe without both, but it can stop making progress. A leader that can send but not receive keeps all others quiet and never commits anything. A node that comes back from a partition with a high term forces an election that nobody needs.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Neither | Less code, closer to the paper | A cut-off leader keeps its clients waiting for as long as the fault lasts |
| Always on | One behaviour | The tests couldn't show that safety doesn't depend on it |
| Both behind one switch | Safety is tested with the switch on, off and mixed | Four exceptions to the term rule, each with its own test |

## Decision

Both are part of v0.1.0, behind the setting `stability_checks`. The server and the Maelstrom adapter always turn it on. Only tests can change it ([Raft core design](../designs/raft-core.md), sections 6.1 and 8).

## Consequences

Safety must never depend on the switch. The seed sweeps therefore run with it on, off and different on each node. A leader without a majority steps down, and its waiting reads fail instead of waiting without end.

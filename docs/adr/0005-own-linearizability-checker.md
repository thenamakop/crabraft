# ADR 0005: Implement the linearizability checker in Rust

- Status: Accepted
- Date: 2026-12-24 (proposed on 2026-12-21)
- Deciders: Maulik Gupta

## Context

Every simulated run needs a linearizability verdict, so the checker runs inside the Rust test suite thousands of times per CI run. Porcupine (Go) is fast and has a visualizer; Knossos (Clojure, used by Jepsen and Maelstrom) is the reference for Jepsen tests; small Rust crates exist but target in-memory concurrent data structures rather than distributed histories with unknown outcomes.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Own checker in Rust (Wing–Gong search with memoization, per-key P-compositional partitioning) | Runs in-process on every seed; handles unknown-outcome operations exactly as designed; deep learning value | Must itself be validated |
| Export histories to Porcupine | Mature, visualizer | Go toolchain in CI; process boundary per seed |
| An existing Rust crate | Less work | Doesn't model distributed histories with unknown outcomes |

## Decision

Own checker in `crabraft-check`: the search of Wing and Gong, one key at a time, with a table that compares the set of operations and the state exactly. It is validated with hand-written histories and by comparison with a brute-force checker on small histories ([simulation design](../designs/simulation-and-checking.md), section 12). There is no export to Porcupine. Maelstrom is the independent check.

## Consequences

Checker validation is a required part of Phase 6, before the checker judges the Raft code.

The search has a budget in steps, never in time, so the same history always gets the same verdict. If the budget is used up, the verdict is *Unknown*, which isn't a pass. In CI, one *Unknown* fails the sweep. In the nightly run, the history is checked again with ten times the budget, and more than 1 in 1,000 runs that are still *Unknown* fail the night.

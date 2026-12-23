# ADR 0005: Implement the linearizability checker in Rust

- Status: Proposed (resolve in Phase 1)
- Date: 2026-12-21
- Deciders: Maulik Gupta

## Context

Every simulated run needs a linearizability verdict, so the checker runs inside the Rust test suite thousands of times per CI run. Porcupine (Go) is fast and has a visualizer; Knossos (Clojure, used by Jepsen and Maelstrom) is the reference for Jepsen tests; small Rust crates exist but target in-memory concurrent data structures rather than distributed histories with unknown outcomes.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| Own checker in Rust (Wing–Gong search with memoization, per-key P-compositional partitioning) | Runs in-process on every seed; handles unknown-outcome operations exactly as designed; deep learning value | Must itself be validated |
| Export histories to Porcupine | Mature, visualizer | Go toolchain in CI; process boundary per seed |
| An existing Rust crate | Less work | Doesn't model distributed histories with unknown outcomes |

## Decision (proposed)

Own checker in `crabraft-check`, validated with hand-written histories and differential testing against a brute-force checker on small histories. Export to Porcupine's format for optional visual inspection.

## Consequences

Checker validation is a required part of Phase 6, before the checker judges the Raft code. A search budget yields Unknown instead of a silent pass.

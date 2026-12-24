# ADR 0002: Build in stable Rust as a Cargo workspace of small crates

- Status: Accepted
- Date: 2026-12-24 (proposed on 2026-12-21)
- Deciders: Maulik Gupta

## Context

The consensus core must be deterministic and free of I/O, while the server needs an async runtime. Separating these by crate makes the boundary enforceable: a dependency check can prove the core never pulls in tokio. Rust gives memory safety without a garbage collector and explicit control over durability calls.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| One crate with modules | Simple | The I/O boundary is a convention, not enforced |
| Workspace of focused crates | Enforced boundaries; faster incremental builds; clear ownership | More manifests |
| Nightly toolchain | Access to unstable features (for example fuzzing tools) | Breakage; not needed for v0.1.0 |

## Decision

A Cargo workspace of nine small crates, listed in [PLAN 4.1](../PLAN.md). The ninth is `crabraft-node`, the loop around the core that writes, syncs, sends, applies and answers in a fixed order. The simulator, the server and the Maelstrom adapter share it, so the order that is tested is the order that runs ([simulation design](../designs/simulation-and-checking.md), section 3.1).

Stable Rust, pinned to 1.99.1 in `rust-toolchain.toml`, edition 2024, workspace-wide lints with `unsafe_code = "forbid"`, and `publish = false` on every crate.

## Consequences

`crabraft-core` builds without the standard library, and since Phase 0 CI checks that it doesn't depend on tokio. Phase 2 adds the same dependency check for `crabraft-node`, with a ban on files, network, clocks and threads, and a check that `crabraft-check` depends on no other crate of this workspace. Upgrading the toolchain is a deliberate change with its own commit.

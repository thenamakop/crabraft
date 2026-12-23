# ADR 0002: Build in stable Rust as a Cargo workspace of small crates

- Status: Proposed (resolve in Phase 1; Phase 0 confirms toolchain facts)
- Date: 2026-12-21
- Deciders: Maulik Gupta

## Context

The consensus core must be deterministic and free of I/O, while the server needs an async runtime. Separating these by crate makes the boundary enforceable: a dependency check can prove the core never pulls in tokio. Rust gives memory safety without a garbage collector and explicit control over durability calls.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| One crate with modules | Simple | The I/O boundary is a convention, not enforced |
| Workspace of focused crates | Enforced boundaries; faster incremental builds; clear ownership | More manifests |
| Nightly toolchain | Access to unstable features (for example fuzzing tools) | Breakage; not needed for v0.1.0 |

## Decision (proposed)

A Cargo workspace with the crates listed in PLAN 4.1, on the installed stable toolchain pinned in `rust-toolchain.toml`, edition 2024 if the toolchain supports it, workspace-wide lints with `unsafe_code = "forbid"`, and `publish = false` on every crate.

## Consequences

Phase 0 adds a check that `crabraft-core` has no tokio, std::fs or std::net dependency. Upgrading the toolchain is a deliberate change with its own commit.

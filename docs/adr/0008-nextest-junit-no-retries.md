# ADR 0008: Run tests with cargo-nextest, write JUnit, and keep retries off

- Status: Accepted
- Date: 2026-12-24 (proposed on 2026-12-21)
- Deciders: Maulik Gupta

## Context

Seed sweeps produce many tests, and any nondeterminism in them is a bug. Retrying hides it. cargo-nextest runs tests in separate processes, supports filtersets and per-test overrides, and writes JUnit XML; with retries enabled it marks tests that pass on retry as flaky and records `flakyFailure` elements. flakeverdict, the companion project, reads exactly this output.

## Options considered

| Option | Pros | Cons |
| --- | --- | --- |
| `cargo test` | No extra tool | No JUnit output; weaker isolation and reporting |
| cargo-nextest with retries | Green CI despite flakes | Hides real nondeterminism |
| cargo-nextest, JUnit, retries off by default | Flakiness stays visible and measurable | A flaky test fails CI, which is the point |

## Decision

cargo-nextest with a `ci` profile that writes `target/nextest/ci/junit.xml`, `fail-fast = false` and `retries = 0`. A separate, commented `ci-retry` profile exists only to demonstrate flakeverdict's handling of `flakyFailure` markers. The seed sweep is four tests, so nextest runs it on several cores without threads in our code ([simulation design](../designs/simulation-and-checking.md), section 14.2).

## Consequences

CI uploads the JUnit file as an artifact on every run. Any flaky test found is treated as a determinism bug.

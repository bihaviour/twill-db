# Rule: testing & verification

- A behaviour change ships with a test that would fail without it. Engine
  correctness lives in `crates/engine/tests/`, the C ABI surface in
  `crates/engine/tests/ffi.rs`, group-commit coalescing + concurrent-writer
  isolation/durability in `crates/engine/tests/group_commit.rs`, storage
  durability/MVCC (and C9 physical erasure) in the C1–C9 conformance suite
  (`crates/storage/src/conformance.rs`), copy-on-write branching in
  `crates/storage/tests/branching.rs` (both backends), the scale-to-zero
  lifecycle in `crates/controller/src/tests.rs`, and the server-mode (pgwire)
  benchmark driver in `crates/bench/tests/pgwire.rs` (conflict classification +
  no-lost-update over the wire, against an in-process listener).
- The Bun client loads the native library through `bun:ffi`. After any change to
  the C ABI or engine behaviour, **rebuild `libengine` in release and re-run
  `bun test`** — otherwise Bun silently runs against a stale binary:
  `cargo build -p twill-engine --release && (cd clients/bun && bun test)`.
- Durability is non-negotiable: changes to the commit/recovery path must keep the
  crash-safety tests green (C1 durability-after-ack, C5 deterministic recovery,
  and the torn-trailing-frame test in `crates/storage/tests/conformance.rs`) **and
  the seeded Experiment-4 crash gate** (`crates/storage/tests/crash_safety.rs`):
  a [`FaultObjectStore`] fires at a chosen CAS-append, then the reopened store must
  show zero acked-write loss and zero torn/half state across the seed sweep. This
  gate runs as an explicit named step in CI before any tool stores real data.
- Report results faithfully — if a test fails or a step was skipped, say so with
  the output; don't claim green without running it.

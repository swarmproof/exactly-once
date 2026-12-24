# Changelog

All notable changes to **exactly-once** are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project aims to
follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.2] — 2026-12-24

### Changed
- Updated the packaged homepage and README to link to SwarmProof; refreshed the README demo.

## [0.2.1]

### Fixed
- **Durable-store schema migration.** Opening a SQLite or Postgres database created
  by an earlier version now adds the columns introduced since (idempotent
  `ALTER TABLE ... ADD COLUMN`) instead of failing with "no such column" on the first
  guarded call. `CREATE TABLE IF NOT EXISTS` left an older table untouched, so a
  returning user upgrading across versions hit the error; fresh databases were never
  affected (and so CI never caught it).

## [0.2.0] — reach

### Added
- **Framework helpers** (`exactly_once.integrations`, `[langgraph]` / `[crewai]`
  extras) — `once_node` guards a LangGraph node (default key: run `thread_id` + node
  name) and `once_tool_run` guards a CrewAI tool's `_run` (default key: tool name +
  args) (#10). Thin adapters, not forks; lazy imports, so neither framework is a hard
  dependency. Semantics identical to raw `@once`.
- **Onchain adapter** (`exactly_once.onchain`, `[onchain]` extra) — a resumed agent
  never double-submits a transaction (#8). Keys on `(chain_id, from, nonce,
  calldata_hash)` — the nonce is the chain's idempotency token — and reconciles a
  crash by *observing the chain* (mined → replay the hash; nonce free → re-sign at
  the same nonce; pending → quarantine). Built on a small `ChainClient` protocol
  (unit-tested with a fake) with a `Web3ChainClient` for production; the crash/resume
  E2E runs against a real Anvil node.
- **Lease / heartbeat reconciliation** (`once(..., lease_ttl=...)`) — makes the
  release-based policies (`check_then_decide`, `auto_retry`) concurrency-safe,
  closing the L-8 gap from the pre-release audit (#11). While a guarded effect runs,
  `once` renews a lease on the **store's clock** via a background heartbeat; a
  reconciler adopts an orphan only once its lease has expired, and the ownership
  token makes the takeover single-winner. A live owner is never adopted; a dead
  one's orphan is, by exactly one reconciler. Off by default — no behavior change
  unless `lease_ttl` is set.
- Store contract gains `heartbeat()` and `now()` (server clock); `claim()` accepts
  `lease_ttl`. Backward-compatible: a store that predates the lease contract keeps
  working for non-lease use.

## [0.1.0] — the primitive

First public release.

### Added
- `@once` decorator and `with once(...) as guard:` context manager — sync **and** async.
- Store adapters, each with a documented atomicity and writer model:
  - `memory` — in-process (tests/dev).
  - `sqlite` — single-host, WAL-durable.
  - `redis` — distributed against one instance (Lua compare-and-set).
  - `postgres` — true multi-writer (`SERIALIZABLE` + `ON CONFLICT DO NOTHING RETURNING`).
- Crash-mid-effect default policy: **quarantine** (never a silent re-fire). Opt-in
  `fail`, `wait`, `auto_retry`, and `check_then_decide` (world-observing prober) policies.
- Ownership/fencing token on every claim so `release` is a compare-and-delete — a
  reconciler cannot retire a newer claim of the same key.
- Provider-key passthrough via `current_key()`; payload fingerprinting (`KeyReuseError`);
  key namespacing; an inspectable ledger (`get` / `list(state=...)`).
- Result codec (JSON default) with a 1 MiB size ceiling (`ResultTooLargeError`).
- Fail-closed-by-default when the store is unreachable (`on_store_down="open"` to opt out).
- `py.typed` (PEP 561); zero required heavy dependencies; optional `[redis]` / `[postgres]` extras.

### Guarantees
Exactly-once **effect** (at-most-once execution + replay-on-success), not exactly-once
**delivery**. The full boundary — including the store-by-store guarantee table and the
single-reconciler scope of `check_then_decide` / `auto_retry` — is in
[`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) §9.

### Not yet (planned for v0.2)
Onchain adapter (dedupe by nonce + calldata-hash), TypeScript port, LangGraph/CrewAI
helpers, lease/heartbeat-based reconciliation for the concurrent-reconciler case.

[Unreleased]: https://github.com/swarmproof/exactly-once/compare/v0.2.2...HEAD
[0.2.2]: https://github.com/swarmproof/exactly-once/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/swarmproof/exactly-once/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/swarmproof/exactly-once/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/swarmproof/exactly-once/releases/tag/v0.1.0

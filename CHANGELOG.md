# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [Unreleased]

### Added

- **`blocks` table** in ClickHouse: one row per indexed block
  (`block_height`, `block_timestamp`, `block_hash`), keyed by
  `block_height` with minmax/bloom indexes for fast lookup by timestamp or
  hash. Written in both normal and
  `--events-only` mode, in parallel with the block's other inserts. No backfill.
  Operators must create the table before deploying — see
  `docs/migrations/2026-09-blocks-table.md`.

### Security

- **RUSTSEC-2026-0382** (leaked eMudhra intermediate CA keys): `rustls-webpki`
  0.103.13 → 0.103.16, `webpki-roots` → 1.0.10. Getting there required
  vendoring `near-crypto` 0.37.1 under `patches/` with its `aws-lc-rs = "=1.16.2"`
  pin relaxed to `1.18`. The pin comes from nearcore 2.13.x and blocked the
  bump (see `patches/README.md`). `rustls-webpki` 0.101.7 stays in the
  build, pulled in by aws-sdk-s3's default `rustls` feature through
  `near-lake-framework`, but it never runs: `behavior-version-latest` makes
  the AWS SDK use its rustls 0.23 client.

### Fixed

- **Pinet indexing stalled at block 118126212** (2026-12-23). Our
  near-lake-framework fork was on `near-indexer-primitives` 0.34, which can't
  decode the `GlobalContractDistribution` receipt newer nearcore writes
  (`GlobalContractIdentifier` is `{"hash": …}` since 0.39). Lake retried the
  block forever, logging only at debug, so the process stayed up and restarts
  resumed at the same block. The fork is on 0.39 now (branch
  `fix/primitives-0.39`), the same version as `blocksapi`.
- **Lake stream no longer hangs on a dead connection.** The S3 client for
  `LAKE_S3_ENDPOINT` had only the SDK's default connect timeout, so a
  connection that died without a RST blocked the stream forever with the
  process still up (both Pinet indexers, 2026-12-23, ~4.5h behind). It now
  has a 5s connect, 30s per-attempt and 90s per-operation timeout, with or
  without a custom endpoint. A timed-out attempt is retried in place by Lake
  on a new connection (logged at debug only), not by a stream restart.
- **Lake data source (`DATA_SOURCE=lake`, used for Pinet) works again.** It
  had been disabled with a hard `bail!` since 0.5.0, because
  `near-lake-framework` 0.7 is still on `near-indexer-primitives` 0.34 while
  `blocksapi` moved on (now 0.37), and the two `StreamerMessage` types don't
  unify. Lake blocks are now converted to the 0.37 type through a JSON
  round-trip in a small forwarding task (`lake_streamer` in
  `indexer-clickhouse/src/main.rs`). Lake also joins the reconnect loop:
  transient producer errors resume from the last processed block. Decode
  errors (`serde_json::Error`) are fatal instead of retried, since retrying
  would fail on the same block forever.

## [0.5.1] - 2026-05-12

### Fixed

- **Indexer no longer dies on transient BlocksAPI producer errors during long
  reindex jobs.** Symptom: `h2 protocol error: error reading a body from
  connection` (and similar transient `tonic::Status` failures from the
  upstream stream) propagated out of the producer task and aborted the
  process, forcing operators to restart manually with
  `--force-from-block-height` set to the last logged block. Both
  `near-defuse-indexer` (ClickHouse) and `indexer-explorer` (Postgres) now
  wrap the streamer build + `tokio::select!` in a reconnect loop that
  resumes from `metrics::LATEST_BLOCK_HEIGHT` (a `prometheus::IntGauge`,
  internally atomic, already set per successful block) with a 2s backoff
  between attempts. The cursor is intentionally **not** sourced from the
  destination DB on reconnect — a reindexer and the live indexer share
  the same DB at very different heights, so DB `max(block_height)` would
  drag the reindexer forward to the tip and silently drop the historical
  work in flight. Consumer-side errors (real bugs — ClickHouse/Postgres
  insert failures, extractor panics) still propagate immediately. No
  CLI/env changes.

## [0.5.0] - 2026-05-08

### Fixed

- **Indexer no longer misses chain blocks for cross-shard receipt chains.**
  Bumped `blocksapi` to v0.2.2, which closes a per-block delivery gap on
  the upstream stream. Verified end-to-end against block range
  196366373..196366380: previously absent blocks 196366377 and 196366378
  are now delivered, and the bridge-deposit chain
  (`bridge-mng.near` → `omft.near` → `btc.omft.near` → `intents.near`)
  reconstructs the parent_tx_hash for the leaf receipt at 196366379
  without RPC fallback. Combined with the NULL-tx_hash drop fix below,
  the indexer's pipeline now captures these flows end-to-end.
- **Indexer no longer drops events / receipts / execution_outcomes when the
  parent transaction hash cannot be resolved from the receipt cache.**
  Operators with persistent ClickHouse deployments must run the migration
  in `docs/migrations/2026-05-indexer-null-tx-hash.md` before deploying
  this build. `CREATE TABLE IF NOT EXISTS` in `01-core-tables.sql` is a
  no-op against existing tables, so the column-type changes won't apply
  automatically and the new binary's nullable serialization will be
  rejected (`CANNOT_READ_ALL_DATA`) until `parent_transaction_hash` is
  ALTERed to `Nullable(String)` on `receipts` and `execution_outcomes`. A
  bridge deposit reaches a tracked contract (e.g. `intents.near`) via
  intermediaries on accounts not in `accounts_of_interest` (e.g.
  `bridge-mng.near` → `btc.omft.near` → `intents.near`). BlocksAPI doesn't
  deliver the originating tx in that case, so the receipt cache has no
  parent-tx mapping for the leaf receipt — and the row was silently
  dropped at `indexer-common/src/extractors/events.rs` and
  `indexer-common/src/extractors/receipts_and_outcomes.rs`. Rows now land
  with `tx_hash = NULL` (events) / `parent_transaction_hash = NULL`
  (receipts, execution_outcomes) and are observable via the new
  `rows_with_null_tx_hash_total{row_type=…}` metric. Schema updated:
  `receipts.parent_transaction_hash` and
  `execution_outcomes.parent_transaction_hash` are now `Nullable(String)`
  (events.tx_hash was already nullable). The three silver MVs that flow
  events.tx_hash into a non-nullable silver column
  (`mv_silver_nep_245_events`, `mv_silver_dip4_transfer`,
  `mv_staging_silver_dip4_transfer`) now coalesce NULL → empty string in
  their final SELECT to keep the silver-side `tx_hash String` columns
  intact. Historical events that were already dropped need a separate
  re-index pass to recover.
- **Silver-layer numeric precision** — `silver_nep_245_events.amount`,
  `silver_dip4_transfer.amount`, and `staging_silver_dip4_transfer.amount`
  changed from `Nullable(Float64)` to `Nullable(UInt128)`. The old
  `Float64` columns silently rounded raw u128 token amounts past 2^53.
  Consumer-facing impact: queries that did `printf('%.0f', amount)`
  re-introduced the precision loss; use `toString(amount)` instead. See
  `docs/migrations/2026-05-silver-uint128.md` for the full migration
  story, headline numbers, and the executed cutover sequence.
- **`silver_dip4_token_diff` and `staging_silver_dip4_token_diff` reshaped
  to match the analyst's `silver_dip4_token_diff_new`** — the `(diff_positive_*,
  diff_negative_*)` shape on `Float64` is replaced with the
  `(token_in, amount_in, token_out, amount_out, token_fee, amount_fee)`
  shape on `Int256`, plus new payload columns `tx_hash`, `index_in_log`,
  `idx`, `tokens_cnt`, `receipt_index_in_block`. The old narrow ORDER BY
  `(block_height, related_receipt_id, intent_hash)` was silently
  collapsing ~50% of token_diff rows because the MV emits one row per
  diff token entry but the dedup key wasn't unique-per-entry; new
  ORDER BY `(block_height, related_receipt_id, index_in_log, idx)`
  preserves every entry. Consumer-facing impact: `silver_dip4_token_diff`
  is now an in-place replacement for `silver_dip4_token_diff_new`
  (same shape, but with `Int256` amounts); consumers querying `_new`
  should switch to `silver_dip4_token_diff` and the old
  `_new` table can be dropped after migration.

### Added

- `Action::TransferToGasKey` and `Action::WithdrawFromGasKey` variants in
  `indexer-primitives::Action` (and matching arms in
  `TryFrom<&ActionView>`), introduced in `near-primitives` 0.35.x via
  the `blocksapi` v0.2.2 bump.
- `silver_nep_245_events.index_in_log` and `receipt_index_in_block`
  (`UInt64`). Added to the table's `ORDER BY` so that legitimate per-log
  duplicates are no longer collapsed by `ReplacingMergeTree`.
- `docs/migrations/2026-05-silver-uint128.md` — runbook + post-mortem for
  the silver-layer precision migration, including discovered side-issues
  (stale `block_timestamp` filters in old MV bodies, ClickHouse Cloud web
  UI silently dropping multi-statement batches, replica lag on
  `Shared*MergeTree`).
- Four `staging_silver_dip4_*` tables (+ matching MVs) added to
  `clickhouse/init/02-silver-tables.sql` for parity with prod, which had
  been hand-extended without landing in repo init:
  `staging_silver_dip4_token_diff`, `staging_silver_dip4_public_keys`,
  `staging_silver_dip4_intents_executed`, `staging_silver_dip4_fee_changed`.
  `staging_silver_dip4_token_diff` uses the post-fix schema (`Int256`,
  no `block_timestamp` filter); the corresponding prod-side migration is
  deferred and follows the same shadow-and-swap playbook in
  `docs/migrations/2026-05-silver-uint128.md`.

### Changed

- Workspace version `0.4.1` → `0.5.0`.
- `blocksapi` dependency: tag `v0.2.0` → `v0.2.2`. The newer client closes
  the chain-block delivery gap noted in the Fixed section. This pulls
  `near-indexer-primitives` 0.35.x, which is incompatible with
  `near-lake-framework` 0.7.x's 0.34.x. The Lake data source
  (`DataSource::Lake`, used for Pinet ingestion) is therefore
  **temporarily disabled** with a clear `bail!` at startup until
  `near-lake-framework` ships a 0.35-compatible release. Production
  BlocksAPI ingestion is unaffected. Tracked as a separate follow-up.
- **Receipts cache simplified to a single keyspace.** The previous main /
  potential split (with promotion logic) is gone — every tx → receipt-id
  mapping the indexer sees is now written to `receipt_cache:<id>`
  unconditionally, bounded by `redis_ttl_seconds`. Lookup is a single
  `get`; no fallback, no promotion. Functionally equivalent to before
  (both keyspaces shared the same TTL anyway), just less code on the hot
  path. The `potential_asset_miss_total` and `promotions_total` metrics
  are removed; observability for the cache-miss class shifts to the
  existing `rows_with_null_tx_hash_total` (which is where genuine misses
  surface, since callers no longer drop rows on miss).
- `mv_silver_nep_245_events` and `mv_silver_dip4_token_diff` bodies in
  `clickhouse/init/02-silver-tables.sql` no longer filter on
  `block_timestamp`. The old filters silently excluded ~60k + ~24k
  legitimate pre-Feb-2025 events from the silvers. Forward operation is
  unaffected (all new events have timestamps far past the old cutoff
  anyway).

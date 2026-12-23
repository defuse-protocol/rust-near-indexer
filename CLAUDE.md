# NEAR Defuse Custom Indexer

## Project Overview
Cargo workspace: `indexer-primitives` (types) + `indexer-common` (shared logic) + `indexer-clickhouse` (binary) + `indexer-explorer` (binary).
Streams NEAR/Pinet blocks via BlocksAPI or S3/GCS (near-lake-framework), processes transactions/receipts/outcomes/events, stores in ClickHouse and/or PostgreSQL. Redis for receipt-to-transaction cache.

## Build & Run

```bash
# Local infra (ClickHouse + Redis + Postgres with schema auto-created)
docker compose up -d --wait

# Build
cargo build --release

# Run ClickHouse indexer (needs BLOCKSAPI_SERVER_ADDR + BLOCKSAPI_TOKEN in .env)
cp .env.example .env  # then edit
cargo run --release --bin near-defuse-indexer

# Run Explorer indexer (needs DATABASE_URL in addition to BlocksAPI env vars)
cargo run --release --bin indexer-explorer

# Reset local data
docker compose down -v
```

## Key Crates
- `indexer-primitives` — row structs (`EventRow`, `TransactionRow`, `ReceiptRow`, `ExecutionOutcomeRow`), supporting types (`Action`, `ReceiptOrDataId`, `EventJson`). Optional `clickhouse` feature adds `#[derive(Row)]`.
- `indexer-common` — shared logic: `CommonConfig` (clap-based shared CLI/env config), extractors (parse blocks into row structs), cache (Redis), metrics (including `spawn_metrics_server`), `build_blocksapi_config` helper. **No ClickHouse dependency.**
- `indexer-clickhouse` — binary (`near-defuse-indexer`): ClickHouse client, insert logic (with exponential backoff), handlers that call extractors then insert. Activates `clickhouse` feature on `indexer-primitives`. Supports two data sources: **BlocksAPI** (default, for NEAR) and **Lake** (S3/GCS via `near-lake-framework`, for Pinet). `AppConfig` flattens `CommonConfig` and adds data source selection, ClickHouse-specific fields, `accounts_of_interest`, and `events_only`.
- `indexer-explorer` — binary: indexes DIP-4 transfer events into PostgreSQL. `AppConfig` flattens `CommonConfig` and adds `database_url`. Uses `sqlx` with migrations. Monthly-partitioned `silver_dip4_transfers` table with auto-partition creation on insert.

### Dependency graph
```
indexer-primitives  (serde, blocksapi; optional clickhouse)
       ↑
indexer-common      (extractors, cache, config, metrics — NO clickhouse, NO postgres)
       ↑              ↑
indexer-clickhouse    indexer-explorer
(ClickHouse client,   (sqlx/Postgres client,
 BlocksAPI + Lake)     BlocksAPI only)
```

## Schema

### ClickHouse
Source of truth for ClickHouse schema: `clickhouse/init/*.sql`
- `01-core-tables.sql` — events, transactions, receipts, execution_outcomes, blocks (`blocks` is keyed by `block_height`, with minmax on `block_timestamp` and bloom on `block_hash` for lookup by any of the three; not backfilled, starts 2026-09 rollout)
- `02-silver-tables.sql` — silver layer tables + materialized views + staging tables + unified views
- `03-gold-views.sql` — gold_view_intents_metrics

### Silver tables (production)
- `silver_nep_245_events` — NEP-245 multi-token events (mt_transfer, mt_mint, mt_burn)
- `silver_dip4_token_diff` — DIP-4 token diffs, one row per `(intent, diff entry)`. Columns: `token_in`/`amount_in` (negative side), `token_out`/`amount_out` (positive side), `token_fee`/`amount_fee` (joined from `fees_collected`), `idx`/`tokens_cnt`/`index_in_log` for per-entry provenance. Amounts are `Int256` (raw, no scaling). Replaces and supersedes the analyst's `silver_dip4_token_diff_new` (same shape, but `Int256` instead of `Float64`).
- `silver_dip4_public_keys` — DIP-4 public key add/remove events
- `silver_dip4_intents_executed` — DIP-4 intent execution events
- `silver_dip4_fee_changed` — DIP-4 fee change events
- `silver_dip4_transfer` — DIP-4 transfer events (account_id→receiver_id with tokens map)
- `silver_transfers` (VIEW) — unified view over `silver_nep_245_events` + `silver_dip4_transfer`

### Staging tables
All scoped to `contract_id = 'staging-intents.near'`, mirroring their production analogs:
- `staging_silver_dip4_transfer` — mirrors `silver_dip4_transfer`
- `staging_silver_dip4_token_diff` — mirrors `silver_dip4_token_diff`
- `staging_silver_dip4_public_keys` — mirrors `silver_dip4_public_keys`
- `staging_silver_dip4_intents_executed` — mirrors `silver_dip4_intents_executed`
- `staging_silver_dip4_fee_changed` — mirrors `silver_dip4_fee_changed`
- `staging_silver_transfers` (VIEW) — unified view over `silver_nep_245_events` (filtered for staging) + `staging_silver_dip4_transfer`

Both repo init and prod now use the post-precision-fix schema for `staging_silver_dip4_token_diff` (`Int256`, no `block_timestamp` filter). Prod was migrated 2026-05-07 via drop-and-recreate (vs the shadow-and-swap used for production silvers — staging traffic is low enough that a few minutes of empty table was acceptable).

### PostgreSQL
Source of truth for Postgres schema: `indexer-explorer/migrations/`
- `silver_dip4_transfers` — monthly partitioned by `block_timestamp` (`PARTITION BY RANGE`). Migration pre-creates partitions Dec 2024–Dec 2026. Auto-creation on insert: if PG returns "no partition of relation", the indexer creates the missing monthly partition and retries.
- Docker Postgres is on **port 5433** (mapped from container 5432). URL: `postgres://indexer:indexer@localhost:5433/defuse_indexer`.

## Accounts of Interest — CRITICAL

Three accounts are tracked: `intents.near`, `defuse-alpha.near`, `staging-intents.near`.

**Production vs staging split in materialized views:**
- **Production** (`defuse-alpha.near`, `intents.near`): All `silver_dip4_*` tables filter for ONLY these two accounts. Their MVs use `contract_id IN ('defuse-alpha.near', 'intents.near')`. Exception: `silver_nep_245_events` captures all `nep245` events (any contract); production filtering happens in the `silver_transfers` view.
- **Staging** (`staging-intents.near`): Has its own separate `staging_silver_*` tables + MVs that filter for `contract_id = 'staging-intents.near'`.

**DO NOT** mix these. Never add `staging-intents.near` to a production `silver_*` MV filter, and never add production accounts to `staging_silver_*` MVs. Getting this wrong corrupts production analytics data.

## Validation Scripts
- `scripts/validate.sh` — single-instance ClickHouse integrity checks (completeness, referential integrity, account filtering, JSON validity)
- `scripts/cross-validate.sh` — compares local vs production ClickHouse for a block range using aggregate fingerprints (`count()` + `groupBitXor(cityHash64(...))`) on all core + silver tables. Drills down on mismatches.
- `scripts/cross-validate-pg.sh` — compares local Postgres `silver_dip4_transfers` against production ClickHouse `silver_dip4_transfer` for a block range. 4 phases: total row count, per-block counts, row-level content diff (excluding amount), amount comparison with relative tolerance (Float64 vs NUMERIC). Uses `psql` for PG and `curl` for CH.
- ClickHouse scripts use `curl` against the HTTP interface; PG script uses `psql`. All accept connection params via CLI flags and auto-source `.env` from project root.

### How to validate after code changes (indexing a block range)

When verifying that local indexing matches production, follow this approach:

1. **Nuke and recreate local infra** for a clean slate:
   ```bash
   docker compose down -v && docker compose up -d --wait
   ```
2. **Pick a block range** to validate, e.g. `186929800..186929900`. The `.env` has `BLOCK_HEIGHT` and `BLOCK_END` for this.
3. **Index ~20 extra blocks before** the validation range to warm up the Redis receipt-to-tx cache. Without this, early blocks will have null `tx_hash` on events (cache misses). Set `BLOCK_HEIGHT` to ~20 blocks before the validation start (e.g., `186929780` for validating `186929800..186929900`).
4. **Run both indexers** (they can run in parallel since they share Redis but write to different DBs). Use different `--metrics-server-port` values to avoid port conflicts:
   ```bash
   cargo run --release --bin near-defuse-indexer -- --metrics-server-port 8000 &
   cargo run --release --bin indexer-explorer -- --database-url "postgres://indexer:indexer@localhost:5433/defuse_indexer" --metrics-server-port 8001 &
   wait
   ```
5. **Run ClickHouse cross-validation**:
   ```bash
   ./scripts/cross-validate.sh \
     --local-url http://localhost:8123 --local-user indexer --local-password indexer --local-database default \
     --block-start 186929800 --block-end 186929900
   ```
6. **Run Postgres cross-validation**:
   ```bash
   ./scripts/cross-validate-pg.sh \
     --pg-url "postgres://indexer:indexer@localhost:5433/defuse_indexer" \
     --block-start 186929800 --block-end 186929900
   ```
7. Both scripts exit 0 on success, 1 on failure, with detailed diff output on mismatches. Prod CH credentials are auto-sourced from `.env`.

## Code Quality

Before finishing any code change, always:
1. Run `cargo fmt --check` — if it reports issues, run `cargo fmt` to fix them.
2. Run `cargo clippy --workspace` — address all warnings before considering the task done.

## Data Sources

The `near-defuse-indexer` binary supports two data sources, selected via `--data-source` / `DATA_SOURCE`:
- **`blocksapi`** (default) — streams from NEAR BlocksAPI. Requires `BLOCKSAPI_SERVER_ADDR` + `BLOCKSAPI_TOKEN`.
- **`lake`** — reads from S3/GCS via `near-lake-framework`. Requires `LAKE_S3_BUCKET`, optional `LAKE_S3_REGION` (default `us-east-1`), optional `LAKE_S3_ENDPOINT` (for GCS S3-compatible access).
  - Our `near-lake-framework` fork (branch `fix/primitives-0.39`) and `blocksapi` are both on `near-indexer-primitives` 0.39, one type in `Cargo.lock`. Keep them in step: on 2026-12-23 the fork was still on 0.34, which can't decode newer nearcore's `GlobalContractDistribution` receipt (`GlobalContractIdentifier` serialized as `{"hash": …}`), and Lake retries a block it can't decode forever, logging only at debug, so Pinet stalled with the process up and restarts resuming at the same block. `lake_streamer()` still does a per-block JSON round-trip from the 0.34 days (a decode failure there is fatal, no reconnect loop): now a no-op, to be dropped. Lake was silently disabled from 0.5.0 until an earlier fix, which broke Pinet as soon as it pulled a newer "latest" binary: keep the Pinet VM pinned to a timestamped build from `gs://near-indexer-builds`.
  - `build_lake_config` always builds the S3 client itself, with explicit timeouts (5s connect, 30s attempt, 90s operation). Keep them: the SDK default is a connect timeout only, and a dead connection then hangs the stream forever with the process still up (Pinet, 2026-12-23). Lake retries a timed-out fetch in place, forever, logging only at debug: a persistent S3 failure shows as a stall, not as an error.

Accounts are parameterized via `--accounts-of-interest` / `ACCOUNTS_OF_INTEREST` (comma-separated). Defaults to `intents.near,defuse-alpha.near,staging-intents.near`. For Pinet, set to `intents.far`.

### Running for Pinet
```bash
DATA_SOURCE=lake \
LAKE_S3_BUCKET=near-lake-data-pinet \
LAKE_S3_ENDPOINT=https://storage.googleapis.com \
ACCOUNTS_OF_INTEREST=intents.far \
cargo run --release --bin near-defuse-indexer
```

## Vendored patches
`patches/near-crypto` overrides crates.io `near-crypto` 0.37.1 through `[patch.crates-io]`. It has two edits: nearcore's `aws-lc-rs = "=1.16.2"` pin is relaxed to `1.18` (the pin blocked `rustls-webpki` 0.103.16, RUSTSEC-2026-0382), and `src/signature.rs` imports ML-DSA from the stabilized `aws_lc_rs::signature` path, as nearcore master does. On a nearcore/blocksapi bump, check whether upstream now ships `aws-lc-rs >= 1.18` and drop the patch if so (steps in `patches/README.md`). Note that `cargo update -p <crate>` gives no error when a pin blocks it. Use `--precise <ver> --dry-run` to see the conflict.

## Conventions
- No tests exist yet
- Env config via clap: `CommonConfig` in `indexer-common/src/config.rs` holds all shared fields (block range, Redis, metrics, OTel, concurrency). BlocksAPI fields are defined directly in each binary's `AppConfig` (not in `CommonConfig`). Each binary's `AppConfig` uses `#[clap(flatten)] pub common: CommonConfig` plus data-source and DB-specific fields. Shared fields accessed as `config.common.field`.
- ClickHouse inserts use exponential backoff (10 retries) — lives in `indexer-clickhouse/src/database.rs`
- Postgres inserts use manual retry loop (10 attempts) with auto-partition creation — lives in `indexer-explorer/src/database.rs`
- Redis two-tier cache: main + potential, with TTL
- Extraction logic (parsing blocks into row structs) lives in `indexer-common/src/extractors/`
- Handler logic (calling extractors + inserting into DB) lives in `indexer-clickhouse/src/handlers/` and `indexer-explorer/src/handlers/`
- Use `try_into()` instead of `as i64` for u64→i64 casts to avoid silent overflow
- **BlocksAPI producer reconnect**: both binaries wrap the `blocksapi::streamer` build + `tokio::select!` in a `loop` that resumes from `metrics::LATEST_BLOCK_HEIGHT.get()` (a `prometheus::IntGauge`, internally atomic, already set once per successful block in `handle_streamer_message`). On producer error (`h2`/`tonic` stream cut) the loop rebuilds the streamer from `latest + 1` after a 2s backoff. The cursor is **in-RAM only** — never re-query `get_last_height_*` on reconnect, because a reindexer and the live indexer share the destination DB at very different heights and DB max() would drag the reindexer to the tip. The metric must continue to have exactly one writer (`handle_streamer_message`); do not `set()` it from anywhere else or the cursor breaks. Consumer errors (DB insert failures, extractor panics) still propagate immediately and kill the process — those are real bugs, not transient.

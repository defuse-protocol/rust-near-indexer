use crate::config::AppConfig;
use clickhouse::{Client, RowOwned, RowWrite};

const SAVE_ATTEMPTS: usize = 10;

pub fn init_clickhouse_client(config: &AppConfig) -> Client {
    Client::default()
        .with_url(&config.clickhouse_url)
        .with_user(&config.clickhouse_user)
        .with_password(&config.clickhouse_password)
        .with_database(&config.clickhouse_database)
        // clickhouse >= 0.14 validates rows against the table schema by default. Our row
        // structs write `block_timestamp: u64` into `DateTime64(9)` columns, which validation
        // rejects (it only accepts `i64` there), so every insert would fail. Keep the
        // pre-0.14 plain RowBinary behavior.
        .with_validation(false)
}

/// Gets the last stored block_height from transactions table
pub async fn get_last_height_transactions(
    client: &Client,
) -> Result<u64, clickhouse::error::Error> {
    tracing::info!(
        target: indexer_common::config::INDEXER,
        "Fetching last indexed block height from ClickHouse..."
    );
    client
        .query("SELECT max(block_height) FROM transactions")
        .fetch_one::<u64>()
        .await
}

/// Gets the last stored block_height from events table
/// Should be used along with the `--events-only` mode
pub async fn get_last_height_events(client: &Client) -> Result<u64, clickhouse::error::Error> {
    tracing::info!(
        target: indexer_common::config::INDEXER,
        "Fetching last indexed block height from ClickHouse events table..."
    );
    client
        .query("SELECT max(block_height) FROM events")
        .fetch_one::<u64>()
        .await
}

#[tracing::instrument(
    name = "database_insert",
    level = "debug",
    skip(client, rows),
    fields(table = table, rows_count = rows.len())
)]
pub async fn insert_rows<T: RowOwned + RowWrite>(
    client: &Client,
    table: &str,
    rows: &[T],
) -> anyhow::Result<()> {
    // Starts at 250ms
    // Doubles with each attempt (250ms → 500ms → 1s → 2s, etc.)
    // Caps out at 60 seconds maximum or when the maximum number of attempts is reached
    let retry_strategy = tokio_retry::strategy::ExponentialBackoff::from_millis(250)
        .max_delay(std::time::Duration::from_secs(60))
        .take(SAVE_ATTEMPTS);
    tokio_retry::Retry::start(retry_strategy, || async {
        try_insert_rows(client, table, rows).await.map_err(|err| {
            indexer_common::metrics::DATABASE_INSERT_RETRIES_TOTAL.inc();
            tracing::warn!(
                target: indexer_common::config::INDEXER,
                "Failed to insert rows into {}: {}",
                table,
                err
            );
            err
        })
    })
    .await
}

#[tracing::instrument(
    name = "try_database_insert",
    level = "debug",
    skip(client, rows),
    fields(table = table, rows_count = rows.len())
)]
async fn try_insert_rows<T: RowOwned + RowWrite>(
    client: &Client,
    table: &str,
    rows: &[T],
) -> anyhow::Result<()> {
    tracing::debug!(
        target: indexer_common::config::INDEXER,
        "Inserting {} rows into table {}",
        rows.len(),
        table
    );
    if rows.is_empty() {
        return Ok(());
    }
    let mut inserter = client.inserter::<T>(table);
    for row in rows {
        inserter.write(row).await?;
    }
    inserter.end().await?;
    Ok(())
}

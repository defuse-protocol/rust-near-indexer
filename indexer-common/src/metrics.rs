use actix_web::{App, HttpResponse, HttpServer, Responder, get};

use prometheus::{Encoder, IntCounter, IntGauge, IntGaugeVec, Opts};

type Result<T, E> = std::result::Result<T, E>;

fn try_create_int_counter(name: &str, help: &str) -> Result<IntCounter, prometheus::Error> {
    let opts = Opts::new(name, help);
    let counter = IntCounter::with_opts(opts)?;
    prometheus::register(Box::new(counter.clone()))?;
    Ok(counter)
}

fn try_create_int_gauge(name: &str, help: &str) -> Result<IntGauge, prometheus::Error> {
    let opts = Opts::new(name, help);
    let gauge = IntGauge::with_opts(opts)?;
    prometheus::register(Box::new(gauge.clone()))?;
    Ok(gauge)
}

fn register_int_gauge_vec(
    name: &str,
    help: &str,
    label_names: &[&str],
) -> Result<IntGaugeVec, prometheus::Error> {
    let opts = Opts::new(name, help);
    let counter = IntGaugeVec::new(opts, label_names)?;
    prometheus::register(Box::new(counter.clone()))?;
    Ok(counter)
}

lazy_static! {
    pub static ref BLOCK_PROCESSED_TOTAL: IntCounter = try_create_int_counter(
        "total_blocks_processed",
        "Total number of blocks processed by indexer regardless of restarts. Used to calculate Block Processing Rate(BPS)"
    )
    .unwrap();
    pub static ref LATEST_BLOCK_HEIGHT: IntGauge = try_create_int_gauge(
        "latest_block_height",
        "Last seen block height by indexer"
    )
    .unwrap();

    pub static ref ASSETS_IN_BLOCK_TOTAL: IntGaugeVec = register_int_gauge_vec(
        "assets_in_block_total",
        "Total number of assets in the processed block",
        &["asset_type"] // This declares a label named `asset_type`
    ).unwrap();

    pub static ref ASSETS_IN_BLOCK_CAPTURED_TOTAL: IntGaugeVec = register_int_gauge_vec(
        "assets_in_block_captured_total",
        "Total number of captured assets in the processed block",
        &["asset_type"] // This declares a label named `asset_type`
    ).unwrap();

    // Counts rows written with a NULL parent transaction hash because the receipt
    // cache could not resolve it. Expected non-zero for cross-contract flows where
    // the originating tx is on an account not in `accounts_of_interest` (e.g. a
    // bridge deposit reaching a tracked contract via untracked intermediaries) —
    // BlocksAPI doesn't deliver the originating tx in that case, so we never
    // cache a parent-tx mapping. Rather than dropping the row, we write it with
    // tx_hash = NULL and bump this metric.
    pub static ref ROWS_WITH_NULL_TX_HASH_TOTAL: IntGaugeVec = register_int_gauge_vec(
        "rows_with_null_tx_hash_total",
        "Rows written with a NULL parent tx hash because cache lookup failed",
        &["row_type"] // values: events / receipts / execution_outcomes
    ).unwrap();

    pub static ref STORE_ERRORS_TOTAL: IntCounter = try_create_int_counter(
        "total_tx_store_errors",
        "Total number of errors while storing transactions"
    )
    .unwrap();
    pub static ref DATABASE_INSERT_RETRIES_TOTAL: IntCounter = try_create_int_counter(
        "database_insert_retries_total",
        "Total number of retry attempts for database inserts"
    )
    .unwrap();
    // Exposes build/runtime version as a gauge with value 1; label "version" carries the crate version.
    pub static ref VERSION_INFO: IntGaugeVec = register_int_gauge_vec(
        "indexer_version_info",
        "Indexer binary version info (value always 1, label 'version'=crate version)",
        &["version"]
    ).unwrap();
}

/// Spawn the metrics HTTP server using settings from `CommonConfig`. The server has no auth:
/// indexers are only reachable from the internal network.
pub fn spawn_metrics_server(common: &crate::config::CommonConfig) -> anyhow::Result<()> {
    tokio::spawn(init_server(common.metrics_server_port)?);
    Ok(())
}

#[get("/metrics")]
async fn get_metrics() -> impl Responder {
    let encoder = prometheus::TextEncoder::new();
    let metric_families = prometheus::gather();
    let mut buffer = Vec::new();
    if let Err(err) = encoder.encode(&metric_families, &mut buffer) {
        tracing::error!(
            target: crate::config::INDEXER,
            "could not encode metrics: {}",
            err
        );
        return HttpResponse::InternalServerError().finish();
    }
    match String::from_utf8(buffer) {
        Ok(v) => HttpResponse::Ok()
            .content_type(encoder.format_type())
            .body(v),
        Err(err) => {
            tracing::error!(
                target: crate::config::INDEXER,
                "metrics could not be from_utf8'd: {}", err
            );
            HttpResponse::InternalServerError().finish()
        }
    }
}

pub fn init_server(port: u16) -> anyhow::Result<actix_web::dev::Server> {
    tracing::info!(
        target: crate::config::INDEXER,
        "Starting metrics server on http://0.0.0.0:{port}/metrics"
    );
    let server = HttpServer::new(|| App::new().service(get_metrics))
        .bind(("0.0.0.0", port))?
        .disable_signals()
        .workers(2)
        .run();

    Ok(server)
}

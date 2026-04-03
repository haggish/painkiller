//! SCT Inst Payment Processor — main entry point.
//!
//! Starts an HTTP server that accepts pain.001.001.09 XML via POST.
//! Also supports a one-shot CLI mode: sct-inst-processor <pain001.xml>

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::net::TcpListener;

use sct_inst_processor::api::{self, AppState};
use sct_inst_processor::clearing::InMemoryClearingAggregationStore;
use sct_inst_processor::held::InMemoryHeldStore;
use sct_inst_processor::held_executor;
use sct_inst_processor::pain002::Pain002Config;
use sct_inst_processor::persistence::InMemoryReportStore;
use sct_inst_processor::pipeline::PipelineConfig;
use sct_inst_processor::routing::{BicPrefixRoutingPlugin, RoutingEngine};
use sct_inst_processor::{clearing_consumer, clearing_sweep};

use chrono_tz::Tz;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("sct_inst_processor=info".parse().unwrap()),
        )
        .init();

    let config = PipelineConfig {
        own_bic: std::env::var("OWN_BIC").unwrap_or_else(|_| "NDEAFIHH".to_string()),
        own_name: std::env::var("OWN_NAME").unwrap_or_else(|_| "ACME Bank".to_string()),
        max_transactions: std::env::var("MAX_TRANSACTIONS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(100_000),
    };

    let routing_engine = build_routing_engine();

    // If a file argument is given, run in one-shot CLI mode
    let args: Vec<String> = std::env::args().collect();
    if args.len() >= 2 {
        return run_cli(&args[1], &config, &routing_engine).await;
    }

    // Otherwise start the HTTP server
    // Use in-memory stores by default. For PostgreSQL, construct PgHeldStore,
    // PgReportStore, and PgClearingAggregationStore with a PgPool instead.
    let agg_store = Arc::new(InMemoryClearingAggregationStore::new());

    let state = Arc::new(AppState {
        config,
        routing_engine,
        held_store: Box::new(InMemoryHeldStore::new()),
        report_store: Box::new(InMemoryReportStore::new()),
        agg_store: agg_store.clone(),
    });

    // Start the held payment executor as a background task
    let poll_interval = Duration::from_secs(
        std::env::var("HELD_POLL_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10),
    );
    tokio::spawn(held_executor::run(Arc::clone(&state), poll_interval));

    // Start Stage 3: clearing result consumer and timeout sweep
    let kafka_brokers =
        std::env::var("KAFKA_BROKERS").unwrap_or_else(|_| "localhost:9092".to_string());
    let eod_buffer_secs: u64 = std::env::var("CLEARING_EOD_BUFFER_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(25);

    let consumer_agg_store = agg_store.clone() as Arc<dyn sct_inst_processor::clearing::ClearingAggregationStorage>;
    let consumer_report_store = Arc::new(InMemoryReportStore::new()) as Arc<dyn sct_inst_processor::persistence::ReportStorage>;
    let consumer_config = Pain002Config {
        own_bic: std::env::var("OWN_BIC").unwrap_or_else(|_| "NDEAFIHH".to_string()),
        own_name: std::env::var("OWN_NAME").unwrap_or_else(|_| "ACME Bank".to_string()),
    };

    let brokers_owned = kafka_brokers.clone();
    tokio::spawn(async move {
        clearing_consumer::run(
            consumer_agg_store,
            consumer_report_store,
            consumer_config,
            &brokers_owned,
            "sct-inst-stage3",
        )
        .await;
    });

    let bank_timezone: Tz = std::env::var("BANK_TIMEZONE")
        .unwrap_or_else(|_| "Europe/Helsinki".to_string())
        .parse()
        .expect("Invalid BANK_TIMEZONE value — must be a valid IANA timezone (e.g. Europe/Helsinki)");

    let sweep_agg_store = agg_store.clone() as Arc<dyn sct_inst_processor::clearing::ClearingAggregationStorage>;
    let sweep_report_store = Arc::new(InMemoryReportStore::new()) as Arc<dyn sct_inst_processor::persistence::ReportStorage>;
    let sweep_config = clearing_sweep::SweepConfig {
        poll_interval: Duration::from_secs(5),
        bank_timezone,
        eod_buffer_secs: eod_buffer_secs as u32,
    };
    let sweep_pain002_config = Pain002Config {
        own_bic: std::env::var("OWN_BIC").unwrap_or_else(|_| "NDEAFIHH".to_string()),
        own_name: std::env::var("OWN_NAME").unwrap_or_else(|_| "ACME Bank".to_string()),
    };
    tokio::spawn(clearing_sweep::run(
        sweep_agg_store,
        sweep_report_store,
        sweep_pain002_config,
        sweep_config,
    ));

    let app = api::router(Arc::clone(&state));

    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
    let listener = TcpListener::bind(&bind_addr).await?;
    tracing::info!(addr = %bind_addr, "SCT Inst API server listening");

    axum::serve(listener, app).await?;

    Ok(())
}

fn build_routing_engine() -> RoutingEngine {
    let plugins: Vec<Box<dyn sct_inst_processor::routing::RoutingPlugin>> = vec![
        Box::new(BicPrefixRoutingPlugin {
            bic_prefixes: vec![
                "HABAEE".to_string(),
                "HABALL".to_string(),
                "COBALT".to_string(),
            ],
            destination: "baltic_sftp".to_string(),
            plugin_name: "baltic_bic_router".to_string(),
            plugin_priority: 100,
        }),
    ];
    RoutingEngine::new(plugins, Duration::from_millis(50))
}

/// One-shot CLI mode: process a single file and print results.
async fn run_cli(
    path: &str,
    config: &PipelineConfig,
    routing_engine: &RoutingEngine,
) -> Result<()> {
    use std::path::PathBuf;

    let xml_path = PathBuf::from(path);
    if !xml_path.exists() {
        eprintln!("Error: file not found: {}", xml_path.display());
        std::process::exit(1);
    }

    tracing::info!(path = %xml_path.display(), "Processing file (CLI mode)");

    let outcome =
        sct_inst_processor::pipeline::process_payment_initiation(&xml_path, config, routing_engine)
            .await?;

    println!("=== Processing Outcome ===");
    println!("MsgId:              {}", outcome.msg_id);
    println!("Routed externally:  {}", outcome.routed_externally);
    if let Some(ref dest) = outcome.external_destination {
        println!("External dest:      {}", dest);
    }
    println!("Accepted txns:      {}", outcome.accepted_tx_count);
    println!("Rejected txns:      {}", outcome.rejected_tx_count);
    println!("Kafka events:       {}", outcome.kafka_events.len());
    if outcome.held_for_future_execution {
        println!("Held for execution: {}", outcome.execute_at.unwrap());
    }
    println!();
    println!("=== pain.002.001.10 ===");
    println!("{}", outcome.pain002_xml);

    if !outcome.kafka_events.is_empty() {
        println!("=== Kafka Events (first 5) ===");
        for (i, (key, value)) in outcome.kafka_events.iter().take(5).enumerate() {
            println!("Event {}: key={}", i + 1, key);
            if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(value) {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&parsed).unwrap_or_default()
                );
            }
            println!();
        }
        if outcome.kafka_events.len() > 5 {
            println!("... and {} more events", outcome.kafka_events.len() - 5);
        }
    }

    Ok(())
}

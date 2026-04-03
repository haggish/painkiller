//! Pipeline orchestrator — Stage 1.
//!
//! This is the main entry point for processing a pain.001.001.09 file.
//! It coordinates: parse → validate → route → emit → report.

use anyhow::{Context, Result};
use chrono::{NaiveDate, Utc};
use sha2::{Digest, Sha256};
use std::path::Path;
use uuid::Uuid;

use crate::kafka;
use crate::model::{parser, ExecutionDate};
use crate::pain002;
use crate::persistence::{ProcessingSource, ReportType, StatusReport};
use crate::routing::{RoutingEngine, RoutingVerdict};
use crate::validation::{result::ValidationResult, rules};

/// Seed data for clearing aggregation (one per execution date with accepted transactions).
#[derive(Debug, Clone)]
pub struct AggregationSeed {
    pub msg_id: String,
    pub execution_date: NaiveDate,
    pub expected_count: u32,
}

/// The result of processing a payment initiation through Stage 1.
#[derive(Debug)]
pub struct ProcessingOutcome {
    /// The original MsgId
    pub msg_id: String,
    /// Whether the message was routed externally
    pub routed_externally: bool,
    /// External destination if routed externally
    pub external_destination: Option<String>,
    /// Number of transactions accepted and emitted to Kafka
    pub accepted_tx_count: usize,
    /// Number of transactions rejected during validation
    pub rejected_tx_count: usize,
    /// The validation pain.002 XML
    pub pain002_xml: String,
    /// The Kafka events to emit (partition_key, serialized event)
    pub kafka_events: Vec<(String, String)>,
    /// The status report to persist
    pub status_report: StatusReport,
    /// Whether this initiation is held for future execution (per EPC004-16 §4.2.1)
    pub held_for_future_execution: bool,
    /// The earliest execution timestamp for held payments
    pub execute_at: Option<chrono::DateTime<Utc>>,
    /// Aggregation seeds for Stage 3 clearing tracking
    pub aggregation_seeds: Vec<AggregationSeed>,
}

/// Configuration for the pipeline.
pub struct PipelineConfig {
    /// BIC of this PSP
    pub own_bic: String,
    /// Name of this PSP
    pub own_name: String,
    /// Maximum number of transactions per payment initiation
    pub max_transactions: usize,
}

/// Process a pain.001.001.09 file through Stage 1.
///
/// This performs: parse → validate → route → build events → build pain.002.
/// The caller is responsible for:
/// - Actually sending the Kafka events
/// - Persisting the status report to PostgreSQL
/// - Forwarding the raw XML if routed externally
pub async fn process_payment_initiation(
    xml_path: &Path,
    config: &PipelineConfig,
    routing_engine: &RoutingEngine,
) -> Result<ProcessingOutcome> {
    tracing::info!(path = %xml_path.display(), "Parsing pain.001 XML from file");
    let initiation = parser::parse_file(xml_path).context("Failed to parse pain.001 XML")?;
    process_parsed_initiation(initiation, config, routing_engine).await
}

/// Process a pain.001.001.09 XML string through Stage 1.
///
/// Same pipeline as `process_payment_initiation` but accepts raw XML bytes
/// directly — designed for use by the HTTP API layer.
pub async fn process_payment_initiation_xml(
    xml: &str,
    config: &PipelineConfig,
    routing_engine: &RoutingEngine,
) -> Result<ProcessingOutcome> {
    tracing::info!("Parsing pain.001 XML from request body");
    let initiation = parser::parse_xml(xml).context("Failed to parse pain.001 XML")?;
    process_parsed_initiation(initiation, config, routing_engine).await
}

async fn process_parsed_initiation(
    initiation: crate::model::PaymentInitiation,
    config: &PipelineConfig,
    routing_engine: &RoutingEngine,
) -> Result<ProcessingOutcome> {

    let msg_id = initiation.group_header.msg_id.to_string();
    tracing::info!(
        msg_id = msg_id.as_str(),
        nb_of_txs = initiation.group_header.nb_of_txs,
        "Parsed payment initiation"
    );

    // Quick sanity check: reject files exceeding max transaction count
    let total_txs: usize = initiation
        .payment_infos
        .iter()
        .map(|pi| pi.credit_transfers.len())
        .sum();
    if total_txs > config.max_transactions {
        let mut result = ValidationResult::new();
        result.add_message_error(
            "FF01",
            format!(
                "Transaction count {} exceeds maximum {}",
                total_txs, config.max_transactions
            ),
        );
        return build_rejection_outcome(&initiation, &result, config);
    }

    // -----------------------------------------------------------------------
    // Step 2: Validate against EPC business rules
    // -----------------------------------------------------------------------
    tracing::info!(msg_id = msg_id.as_str(), "Validating against EPC rules");

    let validation_result = rules::validate(&initiation);

    if validation_result.message_rejected {
        tracing::warn!(
            msg_id = msg_id.as_str(),
            errors = validation_result.errors.len(),
            "Message rejected at group level"
        );
        return build_rejection_outcome(&initiation, &validation_result, config);
    }

    // -----------------------------------------------------------------------
    // Step 3: Routing decision
    // -----------------------------------------------------------------------
    tracing::info!(msg_id = msg_id.as_str(), "Evaluating routing plugins");

    let routing_outcome = routing_engine.evaluate(&initiation).await;

    match &routing_outcome.verdict {
        RoutingVerdict::External {
            destination,
            ..
        } => {
            tracing::info!(
                msg_id = msg_id.as_str(),
                destination = destination.as_str(),
                plugin = routing_outcome.triggered_by.as_deref().unwrap_or("unknown"),
                "Routed externally"
            );

            // Build a minimal pain.002 acknowledging receipt (no rejection)
            let pain002_config = pain002::Pain002Config {
                own_bic: config.own_bic.clone(),
                own_name: config.own_name.clone(),
            };
            // For external routing, we don't validate individual transactions.
            // We just acknowledge receipt.
            let empty_result = ValidationResult::new();
            let pain002_xml =
                pain002::build_validation_pain002(&initiation, &empty_result, &pain002_config);
            let xml_hash = sha256_hash(&pain002_xml);

            return Ok(ProcessingOutcome {
                msg_id: msg_id.clone(),
                routed_externally: true,
                external_destination: Some(destination.clone()),
                accepted_tx_count: 0,
                rejected_tx_count: 0,
                pain002_xml: pain002_xml.clone(),
                kafka_events: Vec::new(),
                held_for_future_execution: false,
                execute_at: None,
                status_report: StatusReport {
                    report_id: Uuid::new_v4(),
                    original_msg_id: msg_id,
                    original_msg_nm_id: "pain.001.001.09".to_string(),
                    report_msg_id: format!("EXT-{}", Uuid::new_v4()),
                    initiating_party: initiation
                        .group_header
                        .initiating_party
                        .name
                        .as_ref()
                        .map(|n| n.to_string()),
                    processing_source: ProcessingSource::External,
                    report_type: ReportType::ValidationReject, // placeholder
                    report_date: Utc::now().date_naive(),
                    created_at: Utc::now(),
                    report_xml: pain002_xml,
                    report_xml_hash: xml_hash,
                },
                aggregation_seeds: Vec::new(),
            });
        }
        RoutingVerdict::Internal => {
            tracing::info!(msg_id = msg_id.as_str(), "Routed internally");
        }
    }

    // -----------------------------------------------------------------------
    // Step 4: Check for future-dated execution
    // -----------------------------------------------------------------------
    let execute_at = earliest_future_execution(&initiation);
    let is_future_dated = execute_at.is_some();

    if is_future_dated {
        tracing::info!(
            msg_id = msg_id.as_str(),
            execute_at = %execute_at.unwrap(),
            "Future-dated instruction — holding for later execution (EPC004-16 §4.2.1)"
        );
    }

    // -----------------------------------------------------------------------
    // Step 5: Build Kafka events for valid transactions (skip if future-dated)
    // -----------------------------------------------------------------------
    let events = kafka::build_payment_events(&initiation, &validation_result);
    let accepted_count = events.len();

    // Build aggregation seeds per execution date (for Stage 3 clearing tracking).
    // All valid transactions sharing the same execution date are grouped together,
    // regardless of which PmtInf they belong to.
    let aggregation_seeds: Vec<AggregationSeed> = {
        let mut seeds = std::collections::HashMap::<NaiveDate, u32>::new();
        for (pi_idx, pmt_inf) in initiation.payment_infos.iter().enumerate() {
            if validation_result.is_pmt_inf_rejected(pi_idx) {
                continue;
            }
            let exec_date = pmt_inf.requested_execution_date.to_naive_date();
            let valid_count = pmt_inf
                .credit_transfers
                .iter()
                .enumerate()
                .filter(|(tx_idx, _)| !validation_result.is_tx_rejected(pi_idx, *tx_idx))
                .count() as u32;
            if valid_count > 0 {
                *seeds.entry(exec_date).or_insert(0) += valid_count;
            }
        }
        seeds
            .into_iter()
            .map(|(execution_date, expected_count)| AggregationSeed {
                msg_id: msg_id.clone(),
                execution_date,
                expected_count,
            })
            .collect()
    };

    let total_tx_count: usize = initiation
        .payment_infos
        .iter()
        .map(|pi| pi.credit_transfers.len())
        .sum();
    let rejected_count = total_tx_count - accepted_count;

    tracing::info!(
        msg_id = msg_id.as_str(),
        accepted = accepted_count,
        rejected = rejected_count,
        "Validation complete"
    );

    // For future-dated instructions, don't emit Kafka events now — they will
    // be emitted by the held payment executor at the requested execution time.
    let kafka_events: Vec<(String, String)> = if is_future_dated {
        Vec::new()
    } else {
        events
            .iter()
            .map(|(key, event)| {
                (
                    key.clone(),
                    serde_json::to_string(event).unwrap_or_default(),
                )
            })
            .collect()
    };

    // -----------------------------------------------------------------------
    // Step 6: Build pain.002
    // -----------------------------------------------------------------------
    let pain002_config = pain002::Pain002Config {
        own_bic: config.own_bic.clone(),
        own_name: config.own_name.clone(),
    };
    let pain002_xml =
        pain002::build_validation_pain002(&initiation, &validation_result, &pain002_config);
    let xml_hash = sha256_hash(&pain002_xml);

    let report_type = if rejected_count > 0 && accepted_count == 0 {
        ReportType::ValidationReject
    } else {
        ReportType::ValidationReject // initial report is always validation phase
    };

    let status_report = StatusReport {
        report_id: Uuid::new_v4(),
        original_msg_id: msg_id.clone(),
        original_msg_nm_id: "pain.001.001.09".to_string(),
        report_msg_id: extract_report_msg_id(&pain002_xml),
        initiating_party: initiation
            .group_header
            .initiating_party
            .name
            .as_ref()
            .map(|n| n.to_string()),
        processing_source: ProcessingSource::Internal,
        report_type,
        report_date: Utc::now().date_naive(),
        created_at: Utc::now(),
        report_xml: pain002_xml.clone(),
        report_xml_hash: xml_hash,
    };

    Ok(ProcessingOutcome {
        msg_id,
        routed_externally: false,
        external_destination: None,
        accepted_tx_count: accepted_count,
        rejected_tx_count: rejected_count,
        pain002_xml,
        kafka_events,
        status_report,
        held_for_future_execution: is_future_dated,
        execute_at,
        aggregation_seeds,
    })
}

fn build_rejection_outcome(
    initiation: &crate::model::PaymentInitiation,
    result: &ValidationResult,
    config: &PipelineConfig,
) -> Result<ProcessingOutcome> {
    let pain002_config = pain002::Pain002Config {
        own_bic: config.own_bic.clone(),
        own_name: config.own_name.clone(),
    };
    let pain002_xml = pain002::build_validation_pain002(initiation, result, &pain002_config);
    let xml_hash = sha256_hash(&pain002_xml);
    let msg_id = initiation.group_header.msg_id.to_string();

    Ok(ProcessingOutcome {
        msg_id: msg_id.clone(),
        routed_externally: false,
        external_destination: None,
        accepted_tx_count: 0,
        rejected_tx_count: initiation
            .payment_infos
            .iter()
            .map(|pi| pi.credit_transfers.len())
            .sum(),
        pain002_xml: pain002_xml.clone(),
        kafka_events: Vec::new(),
        held_for_future_execution: false,
        execute_at: None,
        status_report: StatusReport {
            report_id: Uuid::new_v4(),
            original_msg_id: msg_id,
            original_msg_nm_id: "pain.001.001.09".to_string(),
            report_msg_id: extract_report_msg_id(&pain002_xml),
            initiating_party: initiation
                .group_header
                .initiating_party
                .name
                .as_ref()
                .map(|n| n.to_string()),
            processing_source: ProcessingSource::Internal,
            report_type: ReportType::ValidationReject,
            report_date: Utc::now().date_naive(),
            created_at: Utc::now(),
            report_xml: pain002_xml,
            report_xml_hash: xml_hash,
        },
        aggregation_seeds: Vec::new(),
    })
}

fn sha256_hash(data: &str) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(data.as_bytes());
    hasher.finalize().to_vec()
}

/// Check if any PmtInf block has a future-dated requested execution date.
/// Returns the earliest future execution timestamp if any are future-dated.
///
/// Per EPC004-16 §4.2.1: the Originator PSP shall only send the SCT Inst
/// Transaction on the Requested Execution Date and Time.
fn earliest_future_execution(
    initiation: &crate::model::PaymentInitiation,
) -> Option<chrono::DateTime<Utc>> {
    let now = Utc::now();
    let today = now.date_naive();

    let mut earliest: Option<chrono::DateTime<Utc>> = None;

    for pi in &initiation.payment_infos {
        let exec_dt = match &pi.requested_execution_date {
            ExecutionDate::DateTime(dt) => {
                if *dt > now {
                    Some(*dt)
                } else {
                    None
                }
            }
            ExecutionDate::Date(d) => {
                if *d > today {
                    // Convert date to start-of-day UTC
                    Some(d.and_hms_opt(0, 0, 0).unwrap().and_utc())
                } else {
                    None
                }
            }
        };

        if let Some(dt) = exec_dt {
            earliest = Some(match earliest {
                Some(e) if dt < e => dt,
                Some(e) => e,
                None => dt,
            });
        }
    }

    earliest
}

fn extract_report_msg_id(xml: &str) -> String {
    // Quick extraction of MsgId from the pain.002 we just built
    if let Some(start) = xml.find("<MsgId>") {
        if let Some(end) = xml[start..].find("</MsgId>") {
            return xml[start + 7..start + end].to_string();
        }
    }
    Uuid::new_v4().to_string()
}

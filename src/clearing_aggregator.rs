//! Stage 3 — Clearing result aggregation business logic.
//!
//! Pure functions that classify a completed aggregation group and build
//! the final pain.002.001.10 report. No I/O — all data is passed in.
//!
//! Aggregation is keyed by `(msg_id, execution_date)`, so a single group
//! may span multiple PmtInf blocks that share the same execution date.

use chrono::Utc;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::clearing::{AggregationStatus, ClearingAggregation, StoredClearingResult};
use crate::model::parser;
use crate::pain002::{self, Pain002Config};
use crate::persistence::{ProcessingSource, ReportType, StatusReport};

/// Build the final clearing pain.002 for a completed (or timed-out) aggregation group.
///
/// Re-parses the original pain.001 XML, identifies which PmtInf blocks share
/// the aggregation's execution date, classifies results per PmtInf, and
/// builds a single pain.002 covering all of them.
pub fn build_clearing_pain002(
    aggregation: &ClearingAggregation,
    original_xml: &str,
    config: &Pain002Config,
) -> anyhow::Result<StatusReport> {
    let initiation = parser::parse_xml(original_xml)?;

    // Collect PmtInf IDs that belong to this execution date
    let pmt_inf_ids: Vec<String> = initiation
        .payment_infos
        .iter()
        .filter(|pi| pi.requested_execution_date.to_naive_date() == aggregation.execution_date)
        .map(|pi| pi.pmt_inf_id.to_string())
        .collect();

    // Find missing e2e IDs (for timeout groups) across all matching PmtInf blocks
    let missing_e2e_ids = find_missing_e2e_ids(&initiation, aggregation, &pmt_inf_ids);

    let has_any_rejection = aggregation.results.iter().any(|r| r.status != "Accepted")
        || !missing_e2e_ids.is_empty();

    let pain002_xml = pain002::build_clearing_result_pain002(
        &initiation,
        &pmt_inf_ids,
        &aggregation.results,
        &missing_e2e_ids,
        config,
    );

    let xml_hash = {
        let mut hasher = Sha256::new();
        hasher.update(pain002_xml.as_bytes());
        hasher.finalize().to_vec()
    };

    let report_type = if has_any_rejection {
        ReportType::NegativeConfirmation
    } else {
        ReportType::PositiveConfirmation
    };

    Ok(StatusReport {
        report_id: Uuid::new_v4(),
        original_msg_id: aggregation.msg_id.clone(),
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
        report_xml: pain002_xml,
        report_xml_hash: xml_hash,
    })
}

/// Find end_to_end_ids from the original initiation that have no clearing result.
///
/// Searches across all PmtInf blocks matching the aggregation's execution date.
/// Only relevant for timed-out aggregations where received_count < expected_count.
fn find_missing_e2e_ids(
    initiation: &crate::model::PaymentInitiation,
    aggregation: &ClearingAggregation,
    pmt_inf_ids: &[String],
) -> Vec<String> {
    if aggregation.status != AggregationStatus::TimedOut {
        return Vec::new();
    }

    let received_ids: std::collections::HashSet<&str> = aggregation
        .results
        .iter()
        .map(|r| r.end_to_end_id.as_str())
        .collect();

    let mut missing = Vec::new();
    for pi in &initiation.payment_infos {
        if !pmt_inf_ids.iter().any(|id| id == pi.pmt_inf_id.as_str()) {
            continue;
        }
        for tx in &pi.credit_transfers {
            if !received_ids.contains(tx.end_to_end_id.as_str()) {
                missing.push(tx.end_to_end_id.to_string());
            }
        }
    }
    missing
}

fn extract_report_msg_id(xml: &str) -> String {
    if let Some(start) = xml.find("<MsgId>") {
        if let Some(end) = xml[start..].find("</MsgId>") {
            return xml[start + 7..start + end].to_string();
        }
    }
    Uuid::new_v4().to_string()
}

// ===========================================================================
// Helpers for classifying results (used by tests)
// ===========================================================================

/// Classification of an aggregation group's results.
#[derive(Debug, PartialEq, Eq)]
pub enum AggregationOutcome {
    /// All transactions accepted by beneficiary PSPs.
    AllAccepted,
    /// All transactions rejected or timed out.
    AllRejected,
    /// Mix of accepted and rejected/timed-out transactions.
    Mixed,
}

/// Classify the clearing results of a completed aggregation group.
pub fn classify_results(
    results: &[StoredClearingResult],
    missing_count: usize,
) -> AggregationOutcome {
    let accepted = results.iter().filter(|r| r.status == "Accepted").count();
    let rejected = results.iter().filter(|r| r.status != "Accepted").count() + missing_count;

    if rejected == 0 {
        AggregationOutcome::AllAccepted
    } else if accepted == 0 {
        AggregationOutcome::AllRejected
    } else {
        AggregationOutcome::Mixed
    }
}
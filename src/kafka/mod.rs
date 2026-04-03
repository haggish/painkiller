//! Kafka event model and producer for the payment processing pipeline.
//!
//! Valid transactions are emitted to Kafka after full validation.
//! Downstream processing workers consume these events, perform balance
//! checks, AML screening, and submit to the CSM.
//!
//! Clearing results arrive as inbound Kafka events from the CSM adapter.

use chrono::NaiveDate;
use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::model::*;

// ===========================================================================
// Outbound events: validated transactions → Kafka
// ===========================================================================

/// A validated payment event emitted to Kafka for downstream processing.
/// Partitioned by PmtInfId to keep sibling transactions together.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentEvent {
    // -- Correlation --
    pub msg_id: CompactString,
    pub pmt_inf_id: CompactString,
    pub tx_index: u32,
    pub total_tx_count: u32,

    // -- Transaction identity --
    pub end_to_end_id: CompactString,
    pub instruction_id: Option<CompactString>,
    pub uetr: Option<String>, // formatted UUID string for interoperability

    // -- Payment data --
    pub amount_cents: i64,
    pub currency: CompactString, // Always "EUR" for SCT Inst

    // -- Debtor (from PmtInf level) --
    pub debtor_name: CompactString,
    pub debtor_iban: CompactString,
    pub debtor_agent_bic: Option<CompactString>,

    // -- Creditor --
    pub creditor_name: CompactString,
    pub creditor_iban: CompactString,
    pub creditor_agent_bic: Option<CompactString>,

    // -- Optional data --
    pub purpose_code: Option<CompactString>,
    pub remittance_unstructured: Option<CompactString>,
    pub remittance_reference: Option<CompactString>,
    pub category_purpose: Option<CompactString>,

    // -- Metadata --
    pub received_timestamp: String,
    pub requested_execution_date: String,
}

/// Build Kafka events from a validated payment initiation.
///
/// Only emits events for transactions that passed validation.
/// Returns (partition_key, event) pairs.
pub fn build_payment_events(
    initiation: &PaymentInitiation,
    validation: &crate::validation::result::ValidationResult,
) -> Vec<(String, PaymentEvent)> {
    let mut events = Vec::new();
    let msg_id = &initiation.group_header.msg_id;
    let received_ts = initiation
        .group_header
        .creation_date_time
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();

    for (pi_idx, pmt_inf) in initiation.payment_infos.iter().enumerate() {
        // Skip entirely rejected PmtInf blocks
        if validation.is_pmt_inf_rejected(pi_idx) {
            continue;
        }

        let valid_tx_count = pmt_inf
            .credit_transfers
            .iter()
            .enumerate()
            .filter(|(tx_idx, _)| !validation.is_tx_rejected(pi_idx, *tx_idx))
            .count() as u32;

        let exec_date_str = match &pmt_inf.requested_execution_date {
            ExecutionDate::Date(d) => d.format("%Y-%m-%d").to_string(),
            ExecutionDate::DateTime(dt) => dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
        };

        // Resolve payment type info (could be at PmtInf or Tx level)
        let pi_category_purpose = pmt_inf
            .payment_type_info
            .as_ref()
            .and_then(|pti| pti.category_purpose_code.clone());

        for (tx_idx, tx) in pmt_inf.credit_transfers.iter().enumerate() {
            if validation.is_tx_rejected(pi_idx, tx_idx) {
                continue;
            }

            let category_purpose = tx
                .payment_type_info
                .as_ref()
                .and_then(|pti| pti.category_purpose_code.clone())
                .or(pi_category_purpose.clone());

            let uetr_str = tx.uetr.map(|bytes| {
                uuid::Uuid::from_bytes(bytes).to_string()
            });

            let (rmt_unstrd, rmt_ref) = match &tx.remittance_info {
                Some(RemittanceInformation::Unstructured(text)) => {
                    (Some(text.clone()), None)
                }
                Some(RemittanceInformation::Structured(strd)) => {
                    let ref_val = strd
                        .creditor_reference
                        .as_ref()
                        .map(|cr| cr.reference.clone());
                    (None, ref_val)
                }
                None => (None, None),
            };

            let purpose_code = match &tx.purpose {
                Some(PurposeCode::Code(c)) => Some(c.clone()),
                Some(PurposeCode::Proprietary(p)) => Some(p.clone()),
                None => None,
            };

            let event = PaymentEvent {
                msg_id: msg_id.clone(),
                pmt_inf_id: pmt_inf.pmt_inf_id.clone(),
                tx_index: tx_idx as u32,
                total_tx_count: valid_tx_count,
                end_to_end_id: tx.end_to_end_id.clone(),
                instruction_id: tx.instruction_id.clone(),
                uetr: uetr_str,
                amount_cents: tx.amount_cents,
                currency: CompactString::new("EUR"),
                debtor_name: pmt_inf
                    .debtor
                    .name
                    .clone()
                    .unwrap_or(CompactString::new("")),
                debtor_iban: pmt_inf
                    .debtor_account
                    .iban
                    .clone()
                    .unwrap_or(CompactString::new("")),
                debtor_agent_bic: pmt_inf.debtor_agent.bicfi.clone(),
                creditor_name: tx
                    .creditor
                    .name
                    .clone()
                    .unwrap_or(CompactString::new("")),
                creditor_iban: tx
                    .creditor_account
                    .iban
                    .clone()
                    .unwrap_or(CompactString::new("")),
                creditor_agent_bic: tx.creditor_agent.as_ref().map(|a| a.bicfi.clone()),
                purpose_code,
                remittance_unstructured: rmt_unstrd,
                remittance_reference: rmt_ref,
                category_purpose,
                received_timestamp: received_ts.clone(),
                requested_execution_date: exec_date_str.clone(),
            };

            // Partition key: PmtInfId (keeps sibling transactions together)
            let partition_key = pmt_inf.pmt_inf_id.to_string();
            events.push((partition_key, event));
        }
    }

    events
}

// ===========================================================================
// Inbound events: clearing results from CSM adapter → our system
// ===========================================================================

/// A clearing result event received from the CSM adapter via Kafka.
/// This represents the outcome of a pacs.008 submission.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClearingResultEvent {
    /// Original MsgId from the pain.001
    pub original_msg_id: CompactString,
    /// PmtInfId of the transaction
    pub pmt_inf_id: CompactString,
    /// Requested execution date for aggregation grouping
    pub requested_execution_date: NaiveDate,
    /// EndToEndId of the transaction
    pub end_to_end_id: CompactString,
    /// UETR if present
    pub uetr: Option<String>,
    /// The clearing outcome
    pub status: ClearingStatus,
    /// Reason code if rejected/timed out
    pub reason_code: Option<CompactString>,
    /// Additional info
    pub additional_info: Option<String>,
    /// BIC of the beneficiary PSP (for positive confirmations)
    pub beneficiary_psp_bic: Option<CompactString>,
    /// Timestamp of the clearing decision
    pub clearing_timestamp: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClearingStatus {
    /// Beneficiary PSP accepted and credited the account
    Accepted,
    /// Rejected by beneficiary PSP or CSM
    Rejected,
    /// Timeout — no response within the scheme time limit
    Timeout,
}

// ===========================================================================
// Kafka topic names
// ===========================================================================

pub mod topics {
    /// Validated payment transactions ready for processing
    pub const PAYMENT_TRANSACTIONS: &str = "payment.initiation.transactions";
    /// Clearing results from the CSM adapter
    pub const CLEARING_RESULTS: &str = "payment.clearing.results";
    /// External forwarding records
    pub const EXTERNAL_FORWARDED: &str = "payment.external.forwarded";
    /// Final pain.002 reports ready for storage
    pub const STATUS_REPORTS: &str = "payment.status.reports";
}

//! Stage 2 — Payment processing worker.
//!
//! Consumes validated PaymentEvents from Kafka and performs:
//! 1. Deduplication check (Redis)
//! 2. Balance reservation (Redis atomic operation)
//! 3. AML/Sanctions screening (REST)
//! 4. Emit to clearing results topic (for CSM adapter to pick up)
//!
//! Clearing responses arrive as ClearingResultEvents on a separate topic.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::deduplication::DeduplicationService;
use crate::kafka::{ClearingResultEvent, ClearingStatus, PaymentEvent};
use crate::screening::{ScreeningRequest, ScreeningService, ScreeningVerdict};
use crate::validation::result::reason_codes;

/// The outcome of processing a single payment through Stage 2.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessingVerdict {
    pub msg_id: String,
    pub pmt_inf_id: String,
    pub end_to_end_id: String,
    pub status: PaymentProcessingStatus,
    pub reason_code: Option<String>,
    pub reason_description: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PaymentProcessingStatus {
    /// Ready to submit to clearing (passed all checks)
    ReadyForClearing,
    /// Rejected during processing
    Rejected,
    /// Held for manual review (AML hit)
    HeldForReview,
}

#[derive(Debug, Error)]
pub enum ProcessingError {
    #[error("Balance check failed: {0}")]
    BalanceError(String),
    #[error("Screening error: {0}")]
    ScreeningError(String),
    #[error("Deduplication error: {0}")]
    DeduplicationError(String),
}

/// Trait for balance reservation operations.
#[async_trait::async_trait]
pub trait BalanceService: Send + Sync {
    /// Atomically check and reserve funds on the debtor account.
    /// Returns Ok(()) if reservation succeeded, Err if insufficient funds.
    async fn reserve_funds(
        &self,
        debtor_iban: &str,
        amount_cents: i64,
        transaction_ref: &str,
    ) -> Result<(), ProcessingError>;

    /// Release a previously made reservation (on rejection/timeout).
    async fn release_reservation(
        &self,
        debtor_iban: &str,
        amount_cents: i64,
        transaction_ref: &str,
    ) -> Result<(), ProcessingError>;
}

/// Process a single payment event through Stage 2 checks.
pub async fn process_payment(
    event: &PaymentEvent,
    dedup: &dyn DeduplicationService,
    balance: &dyn BalanceService,
    screening: &dyn ScreeningService,
) -> ProcessingVerdict {
    let base_verdict = || ProcessingVerdict {
        msg_id: event.msg_id.to_string(),
        pmt_inf_id: event.pmt_inf_id.to_string(),
        end_to_end_id: event.end_to_end_id.to_string(),
        status: PaymentProcessingStatus::Rejected,
        reason_code: None,
        reason_description: None,
    };

    // Step 1: Deduplication check
    if let Err(e) = dedup
        .check_end_to_end_id(
            event.end_to_end_id.as_str(),
            event.debtor_iban.as_str(),
        )
        .await
    {
        return ProcessingVerdict {
            reason_code: Some(reason_codes::AM05.to_string()),
            reason_description: Some(format!("Duplicate: {}", e)),
            ..base_verdict()
        };
    }

    // Step 2: Balance reservation
    let tx_ref = format!("{}:{}", event.pmt_inf_id, event.end_to_end_id);
    if let Err(e) = balance
        .reserve_funds(
            event.debtor_iban.as_str(),
            event.amount_cents,
            &tx_ref,
        )
        .await
    {
        return ProcessingVerdict {
            reason_code: Some(reason_codes::AM02.to_string()),
            reason_description: Some(format!("Balance reservation failed: {}", e)),
            ..base_verdict()
        };
    }

    // Step 3: AML/Sanctions screening
    let screening_request = ScreeningRequest {
        transaction_id: event.end_to_end_id.to_string(),
        debtor_name: event.debtor_name.to_string(),
        debtor_iban: event.debtor_iban.to_string(),
        debtor_country: None, // could be derived from IBAN country prefix
        creditor_name: event.creditor_name.to_string(),
        creditor_iban: event.creditor_iban.to_string(),
        creditor_country: None,
        amount_eur: event.amount_cents as f64 / 100.0,
        purpose: event.purpose_code.as_ref().map(|c| c.to_string()),
    };

    match screening.screen(&screening_request).await {
        Ok(result) => match result.verdict {
            ScreeningVerdict::Clear => {
                // All checks passed — ready for clearing
                ProcessingVerdict {
                    status: PaymentProcessingStatus::ReadyForClearing,
                    ..base_verdict()
                }
            }
            ScreeningVerdict::PotentialMatch => {
                // Hold for manual review — release balance reservation for now
                let _ = balance
                    .release_reservation(
                        event.debtor_iban.as_str(),
                        event.amount_cents,
                        &tx_ref,
                    )
                    .await;

                ProcessingVerdict {
                    status: PaymentProcessingStatus::HeldForReview,
                    reason_code: Some(reason_codes::MS03.to_string()),
                    reason_description: Some("Held for AML review".to_string()),
                    ..base_verdict()
                }
            }
            ScreeningVerdict::Blocked => {
                // Blocked — release balance reservation
                let _ = balance
                    .release_reservation(
                        event.debtor_iban.as_str(),
                        event.amount_cents,
                        &tx_ref,
                    )
                    .await;

                ProcessingVerdict {
                    reason_code: Some(reason_codes::AG01.to_string()),
                    reason_description: Some("Blocked by sanctions screening".to_string()),
                    ..base_verdict()
                }
            }
        },
        Err(e) => {
            // Screening service error — release balance, reject with timeout
            let _ = balance
                .release_reservation(
                    event.debtor_iban.as_str(),
                    event.amount_cents,
                    &tx_ref,
                )
                .await;

            ProcessingVerdict {
                reason_code: Some(reason_codes::MS03.to_string()),
                reason_description: Some(format!("Screening service error: {}", e)),
                ..base_verdict()
            }
        }
    }
}

/// Handle a clearing result (from the CSM adapter).
/// This produces the data needed for the final pain.002.
pub fn handle_clearing_result(result: &ClearingResultEvent) -> ProcessingVerdict {
    match result.status {
        ClearingStatus::Accepted => ProcessingVerdict {
            msg_id: result.original_msg_id.to_string(),
            pmt_inf_id: result.pmt_inf_id.to_string(),
            end_to_end_id: result.end_to_end_id.to_string(),
            status: PaymentProcessingStatus::ReadyForClearing, // reused to indicate success
            reason_code: None,
            reason_description: None,
        },
        ClearingStatus::Rejected => ProcessingVerdict {
            msg_id: result.original_msg_id.to_string(),
            pmt_inf_id: result.pmt_inf_id.to_string(),
            end_to_end_id: result.end_to_end_id.to_string(),
            status: PaymentProcessingStatus::Rejected,
            reason_code: result.reason_code.as_ref().map(|c| c.to_string()),
            reason_description: result.additional_info.clone(),
        },
        ClearingStatus::Timeout => ProcessingVerdict {
            msg_id: result.original_msg_id.to_string(),
            pmt_inf_id: result.pmt_inf_id.to_string(),
            end_to_end_id: result.end_to_end_id.to_string(),
            status: PaymentProcessingStatus::Rejected,
            reason_code: Some(
                result
                    .reason_code
                    .as_ref()
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| reason_codes::TM01.to_string()),
            ),
            reason_description: Some("Clearing timeout".to_string()),
        },
    }
}

// ===========================================================================
// Mock balance service for testing
// ===========================================================================

pub struct MockBalanceService;

#[async_trait::async_trait]
impl BalanceService for MockBalanceService {
    async fn reserve_funds(
        &self,
        _debtor_iban: &str,
        _amount_cents: i64,
        _transaction_ref: &str,
    ) -> Result<(), ProcessingError> {
        Ok(())
    }

    async fn release_reservation(
        &self,
        _debtor_iban: &str,
        _amount_cents: i64,
        _transaction_ref: &str,
    ) -> Result<(), ProcessingError> {
        Ok(())
    }
}

//! Validation result types and EPC reason codes for SCT Inst.

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

/// The level at which a validation failure occurred.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ValidationLevel {
    /// Failure affects the entire message.
    Message,
    /// Failure affects an entire PmtInf block.
    PaymentInfo,
    /// Failure affects a single transaction.
    Transaction,
}

/// A single validation error with enough context to build a pain.002.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationError {
    pub level: ValidationLevel,
    /// ISO reason code (e.g. "FF01", "AC01", "AM02")
    pub reason_code: CompactString,
    /// Human-readable description
    pub description: String,
    /// Index path: which PmtInf (if applicable)
    pub pmt_inf_index: Option<usize>,
    /// Index path: which transaction within the PmtInf (if applicable)
    pub tx_index: Option<usize>,
    /// The PmtInfId if known
    pub pmt_inf_id: Option<CompactString>,
    /// The EndToEndId if known
    pub end_to_end_id: Option<CompactString>,
    /// The InstrId if known
    pub instr_id: Option<CompactString>,
}

/// Complete validation result for a payment initiation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationResult {
    /// True if the entire message is rejected at group level.
    pub message_rejected: bool,
    /// Errors found during validation.
    pub errors: Vec<ValidationError>,
}

impl ValidationResult {
    pub fn new() -> Self {
        Self {
            message_rejected: false,
            errors: Vec::new(),
        }
    }

    pub fn add_message_error(&mut self, code: &str, description: impl Into<String>) {
        self.message_rejected = true;
        self.errors.push(ValidationError {
            level: ValidationLevel::Message,
            reason_code: CompactString::new(code),
            description: description.into(),
            pmt_inf_index: None,
            tx_index: None,
            pmt_inf_id: None,
            end_to_end_id: None,
            instr_id: None,
        });
    }

    pub fn add_pmt_inf_error(
        &mut self,
        pmt_inf_index: usize,
        pmt_inf_id: &str,
        code: &str,
        description: impl Into<String>,
    ) {
        self.errors.push(ValidationError {
            level: ValidationLevel::PaymentInfo,
            reason_code: CompactString::new(code),
            description: description.into(),
            pmt_inf_index: Some(pmt_inf_index),
            tx_index: None,
            pmt_inf_id: Some(CompactString::new(pmt_inf_id)),
            end_to_end_id: None,
            instr_id: None,
        });
    }

    pub fn add_tx_error(
        &mut self,
        pmt_inf_index: usize,
        pmt_inf_id: &str,
        tx_index: usize,
        end_to_end_id: &str,
        instr_id: Option<&str>,
        code: &str,
        description: impl Into<String>,
    ) {
        self.errors.push(ValidationError {
            level: ValidationLevel::Transaction,
            reason_code: CompactString::new(code),
            description: description.into(),
            pmt_inf_index: Some(pmt_inf_index),
            tx_index: Some(tx_index),
            pmt_inf_id: Some(CompactString::new(pmt_inf_id)),
            end_to_end_id: Some(CompactString::new(end_to_end_id)),
            instr_id: instr_id.map(CompactString::new),
        });
    }

    /// Check if a specific PmtInf block is rejected (either by message-level or PmtInf-level error).
    pub fn is_pmt_inf_rejected(&self, pmt_inf_index: usize) -> bool {
        self.message_rejected
            || self.errors.iter().any(|e| {
                e.level == ValidationLevel::PaymentInfo
                    && e.pmt_inf_index == Some(pmt_inf_index)
            })
    }

    /// Check if a specific transaction is rejected.
    pub fn is_tx_rejected(&self, pmt_inf_index: usize, tx_index: usize) -> bool {
        self.is_pmt_inf_rejected(pmt_inf_index)
            || self.errors.iter().any(|e| {
                e.level == ValidationLevel::Transaction
                    && e.pmt_inf_index == Some(pmt_inf_index)
                    && e.tx_index == Some(tx_index)
            })
    }

    /// Get all errors for a specific PmtInf block (PmtInf-level only).
    pub fn pmt_inf_errors(&self, pmt_inf_index: usize) -> Vec<&ValidationError> {
        self.errors
            .iter()
            .filter(|e| {
                e.level == ValidationLevel::PaymentInfo
                    && e.pmt_inf_index == Some(pmt_inf_index)
            })
            .collect()
    }

    /// Get all errors for a specific transaction.
    pub fn tx_errors(&self, pmt_inf_index: usize, tx_index: usize) -> Vec<&ValidationError> {
        self.errors
            .iter()
            .filter(|e| {
                e.level == ValidationLevel::Transaction
                    && e.pmt_inf_index == Some(pmt_inf_index)
                    && e.tx_index == Some(tx_index)
            })
            .collect()
    }

    pub fn has_errors(&self) -> bool {
        !self.errors.is_empty()
    }
}

/// EPC SCT Inst reason codes.
/// These map directly to the EPC121-16 section 2.2.2 Message Element Specifications.
pub mod reason_codes {
    // -- General rejection reasons --
    pub const AC01: &str = "AC01"; // IncorrectAccountNumber - invalid IBAN
    pub const AC04: &str = "AC04"; // ClosedAccountNumber
    pub const AC06: &str = "AC06"; // BlockedAccount
    pub const AG01: &str = "AG01"; // TransactionForbidden
    pub const AG02: &str = "AG02"; // InvalidBankOperationCode
    pub const AM02: &str = "AM02"; // NotAllowedAmount - exceeds max
    pub const AM05: &str = "AM05"; // Duplication
    pub const BE04: &str = "BE04"; // MissingCreditorAddress
    pub const FF01: &str = "FF01"; // InvalidFileFormat
    pub const MD07: &str = "MD07"; // EndCustomerDeceased
    pub const MS02: &str = "MS02"; // NotSpecifiedReasonCustomerGenerated
    pub const MS03: &str = "MS03"; // NotSpecifiedReasonAgentGenerated
    pub const RC01: &str = "RC01"; // BankIdentifierIncorrect
    pub const RR01: &str = "RR01"; // MissingDebtorAccountOrIdentification
    pub const RR02: &str = "RR02"; // MissingDebtorsNameOrAddress
    pub const RR03: &str = "RR03"; // MissingCreditorsNameOrAddress
    pub const RR04: &str = "RR04"; // RegulatoryReason
    pub const TM01: &str = "TM01"; // InvalidCutOffTime - timeout
    pub const DNOR: &str = "DNOR"; // DebtorBankIsNotRegistered
    pub const CNOR: &str = "CNOR"; // CreditorBankIsNotRegistered

    // -- SCT Inst specific (timeout/processing) --
    pub const AB05: &str = "AB05"; // TimeoutCreditorAgent
    pub const AB06: &str = "AB06"; // TimeoutInstructedAgent
    pub const AB07: &str = "AB07"; // OfflineAgent
    pub const AB08: &str = "AB08"; // OfflineCreditorAgent
    pub const AB09: &str = "AB09"; // ErrorCreditorAgent
    pub const AB10: &str = "AB10"; // ErrorInstructedAgent
    pub const AG10: &str = "AG10"; // AgentSuspended
    pub const AG11: &str = "AG11"; // CreditorAgentSuspended
    pub const AM23: &str = "AM23"; // AmountExceedsSettlementLimit
}

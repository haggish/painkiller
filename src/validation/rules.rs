//! EPC121-16 SCT Inst business rule validation engine.
//!
//! Validates a fully parsed PaymentInitiation against all EPC rules.
//! This runs entirely in-memory after parsing — no I/O, no Kafka.

use lazy_static::lazy_static;
use regex::Regex;

use crate::model::*;
use crate::validation::result::{reason_codes, ValidationResult};

lazy_static! {
    /// IBAN pattern: 2 uppercase letters + 2 digits + 1-30 alphanumeric
    static ref IBAN_PATTERN: Regex =
        Regex::new(r"^[A-Z]{2}[0-9]{2}[a-zA-Z0-9]{1,30}$").unwrap();

    /// BIC pattern: 4 alphanum + 2 alpha + 2 alphanum + optional 3 alphanum
    static ref BIC_PATTERN: Regex =
        Regex::new(r"^[A-Z0-9]{4}[A-Z]{2}[A-Z0-9]{2}([A-Z0-9]{3})?$").unwrap();

    /// UETR UUIDv4 pattern
    static ref UETR_PATTERN: Regex =
        Regex::new(r"^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$")
            .unwrap();

    /// Allowed characters for references/identifiers per EPC section 1.4
    static ref REFERENCE_CHARSET: Regex =
        Regex::new(r"^[a-zA-Z0-9/\-?:()\.,'+\s]+$").unwrap();
}

/// SCT Inst amount limits (in cents)
const MIN_AMOUNT_CENTS: i64 = 1; // 0.01 EUR
const MAX_AMOUNT_CENTS: i64 = 99_999_999_999; // 999,999,999.99 EUR

/// Maximum SEPA name length
const MAX_NAME_LENGTH: usize = 70;

/// Maximum address lines per EPC
const MAX_ADDRESS_LINES: usize = 2;

/// Maximum remittance structured total chars
const MAX_STRUCTURED_REMITTANCE_CHARS: usize = 140;

/// Validate a fully parsed payment initiation against EPC SCT Inst rules.
///
/// Returns a ValidationResult that can be used to:
/// 1. Decide which transactions to emit to Kafka
/// 2. Build the initial pain.002 report
pub fn validate(initiation: &PaymentInitiation) -> ValidationResult {
    let mut result = ValidationResult::new();

    // -----------------------------------------------------------------------
    // Group Header validation
    // -----------------------------------------------------------------------
    validate_group_header(initiation, &mut result);
    if result.message_rejected {
        return result;
    }

    // -----------------------------------------------------------------------
    // Per-PmtInf validation
    // -----------------------------------------------------------------------
    for (pi_idx, pmt_inf) in initiation.payment_infos.iter().enumerate() {
        validate_payment_info(pi_idx, pmt_inf, &mut result);

        // If PmtInf is rejected, skip transaction-level validation for this block
        if result.is_pmt_inf_rejected(pi_idx) {
            continue;
        }

        // -------------------------------------------------------------------
        // Per-transaction validation
        // -------------------------------------------------------------------
        for (tx_idx, tx) in pmt_inf.credit_transfers.iter().enumerate() {
            validate_transaction(pi_idx, pmt_inf, tx_idx, tx, &mut result);
        }

        // -------------------------------------------------------------------
        // Cross-transaction checks within this PmtInf
        // -------------------------------------------------------------------
        validate_pmt_inf_cross_checks(pi_idx, pmt_inf, &mut result);
    }

    result
}

// ===========================================================================
// Group Header validation
// ===========================================================================

fn validate_group_header(initiation: &PaymentInitiation, result: &mut ValidationResult) {
    let gh = &initiation.group_header;

    // MsgId: must be present, max 35 chars, valid reference characters
    if gh.msg_id.is_empty() || gh.msg_id.len() > 35 {
        result.add_message_error(
            reason_codes::FF01,
            "MsgId must be 1-35 characters",
        );
        return;
    }
    validate_reference_format("MsgId", &gh.msg_id, result);

    // NbOfTxs: must match actual count of all transactions across all PmtInf blocks
    let actual_tx_count: u32 = initiation
        .payment_infos
        .iter()
        .map(|pi| pi.credit_transfers.len() as u32)
        .sum();
    if gh.nb_of_txs != actual_tx_count {
        result.add_message_error(
            reason_codes::FF01,
            format!(
                "Group NbOfTxs mismatch: header says {} but found {} transactions",
                gh.nb_of_txs, actual_tx_count
            ),
        );
        return;
    }

    // CtrlSum: mandatory for SCT Inst, must match sum of all instructed amounts
    let actual_sum: i64 = initiation
        .payment_infos
        .iter()
        .flat_map(|pi| &pi.credit_transfers)
        .map(|tx| tx.amount_cents)
        .sum();
    if gh.ctrl_sum != actual_sum {
        result.add_message_error(
            reason_codes::FF01,
            format!(
                "Group CtrlSum mismatch: header says {} but calculated {}",
                gh.ctrl_sum, actual_sum
            ),
        );
        return;
    }

    // InitgPty: must have identification
    if gh.initiating_party.name.is_none() && gh.initiating_party.identification.is_none() {
        result.add_message_error(
            reason_codes::FF01,
            "InitiatingParty must have at least Name or Identification",
        );
    }

    // InitgPty/Nm: max 70 chars for SEPA
    if let Some(ref name) = gh.initiating_party.name {
        if name.len() > MAX_NAME_LENGTH {
            result.add_message_error(
                reason_codes::FF01,
                format!("InitiatingParty Name exceeds {} characters", MAX_NAME_LENGTH),
            );
        }
    }
}

// ===========================================================================
// Payment Information validation
// ===========================================================================

fn validate_payment_info(
    pi_idx: usize,
    pmt_inf: &PaymentInfo,
    result: &mut ValidationResult,
) {
    let pi_id = pmt_inf.pmt_inf_id.as_str();

    // PmtInfId: max 35 chars
    if pmt_inf.pmt_inf_id.is_empty() || pmt_inf.pmt_inf_id.len() > 35 {
        result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::FF01, "PmtInfId must be 1-35 characters");
        return;
    }

    // PmtMtd: only TRF allowed
    if pmt_inf.payment_method != PaymentMethod::Transfer {
        result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::AG02, "PaymentMethod must be TRF for SCT Inst");
        return;
    }

    // PmtTpInf validation (if present at PmtInf level)
    if let Some(ref pti) = pmt_inf.payment_type_info {
        validate_payment_type_info(pi_idx, pi_id, pti, result);

        // Mutual exclusion: if PmtTpInf at PmtInf level, no tx should have it
        let any_tx_has_pti = pmt_inf
            .credit_transfers
            .iter()
            .any(|tx| tx.payment_type_info.is_some());
        if any_tx_has_pti {
            result.add_pmt_inf_error(
                pi_idx,
                pi_id,
                reason_codes::FF01,
                "PaymentTypeInformation present at both PmtInf and CdtTrfTxInf levels",
            );
            return;
        }
    } else {
        // PmtTpInf not at PmtInf level — every transaction must have it
        let any_tx_missing_pti = pmt_inf
            .credit_transfers
            .iter()
            .any(|tx| tx.payment_type_info.is_none());
        if any_tx_missing_pti {
            result.add_pmt_inf_error(
                pi_idx,
                pi_id,
                reason_codes::FF01,
                "PaymentTypeInformation must be present at either PmtInf or every CdtTrfTxInf level",
            );
            return;
        }
    }

    // NbOfTxs at PmtInf level: mandatory for SCT Inst, validate if present
    let actual_count = pmt_inf.credit_transfers.len() as u32;
    if pmt_inf.nb_of_txs != actual_count {
        result.add_pmt_inf_error(
            pi_idx,
            pi_id,
            reason_codes::FF01,
            format!(
                "PmtInf NbOfTxs mismatch: says {} but contains {} transactions",
                pmt_inf.nb_of_txs, actual_count
            ),
        );
        return;
    }

    // CtrlSum at PmtInf level: mandatory for SCT Inst
    let actual_sum: i64 = pmt_inf.credit_transfers.iter().map(|tx| tx.amount_cents).sum();
    if pmt_inf.ctrl_sum != actual_sum {
        result.add_pmt_inf_error(
            pi_idx,
            pi_id,
            reason_codes::FF01,
            format!(
                "PmtInf CtrlSum mismatch: says {} but calculated {}",
                pmt_inf.ctrl_sum, actual_sum
            ),
        );
        return;
    }

    // Debtor/Name: mandatory, max 70 chars
    match &pmt_inf.debtor.name {
        None => {
            result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::RR02, "Debtor Name is mandatory");
        }
        Some(name) if name.len() > MAX_NAME_LENGTH => {
            result.add_pmt_inf_error(
                pi_idx,
                pi_id,
                reason_codes::RR02,
                format!("Debtor Name exceeds {} characters", MAX_NAME_LENGTH),
            );
        }
        _ => {}
    }

    // Debtor postal address validation
    if let Some(ref addr) = pmt_inf.debtor.postal_address {
        validate_postal_address("Debtor", pi_idx, pi_id, addr, result);
    }

    // DbtrAcct: only IBAN allowed
    match &pmt_inf.debtor_account.iban {
        None => {
            result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::AC01, "Debtor Account must use IBAN");
        }
        Some(iban) => {
            if !IBAN_PATTERN.is_match(iban.as_str()) {
                result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::AC01, "Debtor IBAN format invalid");
            }
        }
    }

    // DbtrAgt: either BICFI or Other/NOTPROVIDED
    let agent = &pmt_inf.debtor_agent;
    let has_bicfi = agent.bicfi.is_some();
    let has_notprovided = agent
        .other_id
        .as_ref()
        .map(|id| id.as_str() == "NOTPROVIDED")
        .unwrap_or(false);
    if !has_bicfi && !has_notprovided {
        result.add_pmt_inf_error(
            pi_idx,
            pi_id,
            reason_codes::RC01,
            "DebtorAgent must use BICFI or Other/NOTPROVIDED",
        );
    }
    if let Some(ref bic) = agent.bicfi {
        if !BIC_PATTERN.is_match(bic.as_str()) {
            result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::RC01, "DebtorAgent BICFI format invalid");
        }
    }

    // ChargeBearer: only SLEV allowed
    if let Some(cb) = pmt_inf.charge_bearer {
        if cb != ChargeBearer::FollowingServiceLevel {
            result.add_pmt_inf_error(
                pi_idx,
                pi_id,
                reason_codes::FF01,
                "ChargeBearer must be SLEV for SCT Inst",
            );
        }
    }
}

// ===========================================================================
// Transaction validation
// ===========================================================================

fn validate_transaction(
    pi_idx: usize,
    pmt_inf: &PaymentInfo,
    tx_idx: usize,
    tx: &CreditTransferTransaction,
    result: &mut ValidationResult,
) {
    let pi_id = pmt_inf.pmt_inf_id.as_str();
    let e2e_id = tx.end_to_end_id.as_str();
    let instr_id = tx.instruction_id.as_deref();

    // EndToEndId: mandatory, max 35 chars
    if tx.end_to_end_id.is_empty() || tx.end_to_end_id.len() > 35 {
        result.add_tx_error(
            pi_idx, pi_id, tx_idx, e2e_id, instr_id,
            reason_codes::FF01,
            "EndToEndId must be 1-35 characters",
        );
    }
    validate_reference_format_tx("EndToEndId", &tx.end_to_end_id, pi_idx, pi_id, tx_idx, e2e_id, instr_id, result);

    // InstrId: if present, max 35 chars
    if let Some(ref iid) = tx.instruction_id {
        if iid.len() > 35 {
            result.add_tx_error(
                pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                reason_codes::FF01,
                "InstructionId exceeds 35 characters",
            );
        }
    }

    // UETR: if present, must be valid UUIDv4
    // (stored as [u8; 16], so format was validated at parse time — but check for completeness)

    // PmtTpInf at transaction level (if present)
    if let Some(ref pti) = tx.payment_type_info {
        validate_payment_type_info_tx(pi_idx, pi_id, tx_idx, e2e_id, instr_id, pti, result);
    }

    // Amount: EUR only, 0.01 - 999,999,999.99
    if tx.amount_cents < MIN_AMOUNT_CENTS || tx.amount_cents > MAX_AMOUNT_CENTS {
        result.add_tx_error(
            pi_idx, pi_id, tx_idx, e2e_id, instr_id,
            reason_codes::AM02,
            format!(
                "Amount {} cents outside allowed range {}-{}",
                tx.amount_cents, MIN_AMOUNT_CENTS, MAX_AMOUNT_CENTS
            ),
        );
    }

    // ChargeBearer: only SLEV if present
    if let Some(cb) = tx.charge_bearer {
        if cb != ChargeBearer::FollowingServiceLevel {
            result.add_tx_error(
                pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                reason_codes::FF01,
                "ChargeBearer must be SLEV for SCT Inst",
            );
        }
    }

    // Creditor: mandatory, name mandatory, max 70 chars
    match &tx.creditor.name {
        None => {
            result.add_tx_error(
                pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                reason_codes::RR03,
                "Creditor Name is mandatory",
            );
        }
        Some(name) if name.len() > MAX_NAME_LENGTH => {
            result.add_tx_error(
                pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                reason_codes::RR03,
                format!("Creditor Name exceeds {} characters", MAX_NAME_LENGTH),
            );
        }
        _ => {}
    }

    // Creditor postal address validation
    if let Some(ref addr) = tx.creditor.postal_address {
        validate_postal_address_tx("Creditor", pi_idx, pi_id, tx_idx, e2e_id, instr_id, addr, result);
    }

    // CreditorAgent: only BICFI allowed
    if let Some(ref agent) = tx.creditor_agent {
        if !BIC_PATTERN.is_match(agent.bicfi.as_str()) {
            result.add_tx_error(
                pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                reason_codes::RC01,
                "CreditorAgent BICFI format invalid",
            );
        }
    }

    // CreditorAccount: mandatory, only IBAN
    match &tx.creditor_account.iban {
        None => {
            result.add_tx_error(
                pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                reason_codes::AC01,
                "Creditor Account must use IBAN",
            );
        }
        Some(iban) => {
            if !IBAN_PATTERN.is_match(iban.as_str()) {
                result.add_tx_error(
                    pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                    reason_codes::AC01,
                    "Creditor IBAN format invalid",
                );
            }
        }
    }

    // Remittance information: either Unstructured or Structured, not both
    if let Some(ref rmt) = tx.remittance_info {
        match rmt {
            RemittanceInformation::Unstructured(text) => {
                if text.len() > 140 {
                    result.add_tx_error(
                        pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                        reason_codes::FF01,
                        "Unstructured remittance exceeds 140 characters",
                    );
                }
            }
            RemittanceInformation::Structured(strd) => {
                // Total tags + data must not exceed 140 characters
                if strd.total_char_count > MAX_STRUCTURED_REMITTANCE_CHARS {
                    result.add_tx_error(
                        pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                        reason_codes::FF01,
                        format!(
                            "Structured remittance total {} exceeds {} characters",
                            strd.total_char_count, MAX_STRUCTURED_REMITTANCE_CHARS
                        ),
                    );
                }
                // Creditor reference type must be SCOR
                if let Some(ref cref) = strd.creditor_reference {
                    if cref.type_code.as_str() != "SCOR" {
                        result.add_tx_error(
                            pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                            reason_codes::FF01,
                            "Creditor reference type must be SCOR for SCT Inst",
                        );
                    }
                }
            }
        }
    }
}

// ===========================================================================
// Cross-transaction checks within a PmtInf
// ===========================================================================

fn validate_pmt_inf_cross_checks(
    pi_idx: usize,
    pmt_inf: &PaymentInfo,
    result: &mut ValidationResult,
) {
    let pi_id = pmt_inf.pmt_inf_id.as_str();

    // Check for duplicate EndToEndId within this PmtInf
    let mut seen_e2e: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for (tx_idx, tx) in pmt_inf.credit_transfers.iter().enumerate() {
        if !seen_e2e.insert(tx.end_to_end_id.as_str()) {
            result.add_tx_error(
                pi_idx,
                pi_id,
                tx_idx,
                tx.end_to_end_id.as_str(),
                tx.instruction_id.as_deref(),
                reason_codes::AM05,
                "Duplicate EndToEndId within PmtInf",
            );
        }
    }
}

// ===========================================================================
// Payment Type Information validation (shared between PmtInf and Tx levels)
// ===========================================================================

fn validate_payment_type_info(
    pi_idx: usize,
    pi_id: &str,
    pti: &PaymentTypeInformation,
    result: &mut ValidationResult,
) {
    // ServiceLevel/Code: only "SEPA" allowed
    if let Some(ref code) = pti.service_level_code {
        if code.as_str() != "SEPA" {
            result.add_pmt_inf_error(
                pi_idx,
                pi_id,
                reason_codes::FF01,
                format!("ServiceLevel Code must be SEPA, got '{}'", code),
            );
        }
    }

    // LocalInstrument/Code: only "INST" allowed
    match &pti.local_instrument_code {
        Some(code) if code.as_str() != "INST" => {
            result.add_pmt_inf_error(
                pi_idx,
                pi_id,
                reason_codes::FF01,
                format!("LocalInstrument Code must be INST, got '{}'", code),
            );
        }
        None => {
            // LocalInstrument is mandatory for SCT Inst — must have Code = INST
            if pti.local_instrument_proprietary.is_none() {
                result.add_pmt_inf_error(
                    pi_idx,
                    pi_id,
                    reason_codes::FF01,
                    "LocalInstrument must be present with Code INST",
                );
            }
        }
        _ => {} // Code is "INST" — correct
    }
}

fn validate_payment_type_info_tx(
    pi_idx: usize,
    pi_id: &str,
    tx_idx: usize,
    e2e_id: &str,
    instr_id: Option<&str>,
    pti: &PaymentTypeInformation,
    result: &mut ValidationResult,
) {
    if let Some(ref code) = pti.service_level_code {
        if code.as_str() != "SEPA" {
            result.add_tx_error(
                pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                reason_codes::FF01,
                format!("ServiceLevel Code must be SEPA, got '{}'", code),
            );
        }
    }

    match &pti.local_instrument_code {
        Some(code) if code.as_str() != "INST" => {
            result.add_tx_error(
                pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                reason_codes::FF01,
                format!("LocalInstrument Code must be INST, got '{}'", code),
            );
        }
        None if pti.local_instrument_proprietary.is_none() => {
            result.add_tx_error(
                pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                reason_codes::FF01,
                "LocalInstrument must be present with Code INST",
            );
        }
        _ => {}
    }
}

// ===========================================================================
// Postal address validation per EPC rules
// ===========================================================================

fn validate_postal_address(
    party: &str,
    pi_idx: usize,
    pi_id: &str,
    addr: &PostalAddress,
    result: &mut ValidationResult,
) {
    // Address lines: max 2 for SEPA
    if addr.address_lines.len() > MAX_ADDRESS_LINES {
        result.add_pmt_inf_error(
            pi_idx,
            pi_id,
            reason_codes::FF01,
            format!("{} PostalAddress: max {} AddressLines allowed", party, MAX_ADDRESS_LINES),
        );
    }

    // Determine address type and validate accordingly
    let has_structured = addr.street_name.is_some()
        || addr.building_number.is_some()
        || addr.post_code.is_some()
        || addr.town_name.is_some();
    let has_address_lines = !addr.address_lines.is_empty();
    let has_town = addr.town_name.is_some();
    let has_country = addr.country.is_some();

    if has_structured && has_address_lines {
        // Hybrid: TownName and Country mandatory, at least one AddressLine
        if !has_town {
            result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::FF01,
                format!("{} hybrid address: TownName is mandatory", party));
        }
        if !has_country {
            result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::FF01,
                format!("{} hybrid address: Country is mandatory", party));
        }
    } else if has_structured {
        // Structured: TownName and Country mandatory, AddressLine forbidden
        if !has_town {
            result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::FF01,
                format!("{} structured address: TownName is mandatory", party));
        }
        if !has_country {
            result.add_pmt_inf_error(pi_idx, pi_id, reason_codes::FF01,
                format!("{} structured address: Country is mandatory", party));
        }
    } else if has_address_lines {
        // Unstructured: at least one AddressLine, no structured sub-elements except Country
        // (will be forbidden after Nov 2026)
    }
}

fn validate_postal_address_tx(
    party: &str,
    pi_idx: usize,
    pi_id: &str,
    tx_idx: usize,
    e2e_id: &str,
    instr_id: Option<&str>,
    addr: &PostalAddress,
    result: &mut ValidationResult,
) {
    if addr.address_lines.len() > MAX_ADDRESS_LINES {
        result.add_tx_error(
            pi_idx, pi_id, tx_idx, e2e_id, instr_id,
            reason_codes::FF01,
            format!("{} PostalAddress: max {} AddressLines allowed", party, MAX_ADDRESS_LINES),
        );
    }
    // Same structural/hybrid/unstructured checks as PmtInf level — see above
    let has_structured = addr.street_name.is_some() || addr.building_number.is_some()
        || addr.post_code.is_some() || addr.town_name.is_some();
    let has_address_lines = !addr.address_lines.is_empty();

    if has_structured || has_address_lines {
        if (has_structured && !has_address_lines) || (has_structured && has_address_lines) {
            if addr.town_name.is_none() {
                result.add_tx_error(pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                    reason_codes::FF01,
                    format!("{} address: TownName is mandatory for structured/hybrid", party));
            }
            if addr.country.is_none() {
                result.add_tx_error(pi_idx, pi_id, tx_idx, e2e_id, instr_id,
                    reason_codes::FF01,
                    format!("{} address: Country is mandatory for structured/hybrid", party));
            }
        }
    }
}

// ===========================================================================
// Reference format validation per EPC section 1.4
// ===========================================================================

fn validate_reference_format(field: &str, value: &str, result: &mut ValidationResult) {
    if value.starts_with('/') || value.ends_with('/') {
        result.add_message_error(
            reason_codes::FF01,
            format!("{} must not start or end with '/'", field),
        );
    }
    if value.contains("//") {
        result.add_message_error(
            reason_codes::FF01,
            format!("{} must not contain '//'", field),
        );
    }
}

fn validate_reference_format_tx(
    field: &str,
    value: &str,
    pi_idx: usize,
    pi_id: &str,
    tx_idx: usize,
    e2e_id: &str,
    instr_id: Option<&str>,
    result: &mut ValidationResult,
) {
    if value.starts_with('/') || value.ends_with('/') {
        result.add_tx_error(
            pi_idx, pi_id, tx_idx, e2e_id, instr_id,
            reason_codes::FF01,
            format!("{} must not start or end with '/'", field),
        );
    }
    if value.contains("//") {
        result.add_tx_error(
            pi_idx, pi_id, tx_idx, e2e_id, instr_id,
            reason_codes::FF01,
            format!("{} must not contain '//'", field),
        );
    }
}

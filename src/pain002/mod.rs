//! Pain.002.001.10 (CustomerPaymentStatusReportV10) builder.
//!
//! Generates pain.002 XML from validation results and the original payment initiation.

use chrono::Utc;
use uuid::Uuid;

use crate::clearing::StoredClearingResult;
use crate::model::*;
use crate::validation::result::{ValidationLevel, ValidationResult};

/// Configuration for pain.002 generation.
pub struct Pain002Config {
    /// BIC of this PSP (the originator PSP generating the status report)
    pub own_bic: String,
    /// Name of this PSP (fallback if BIC not available in some context)
    pub own_name: String,
}

/// Build a pain.002.001.10 XML string from validation results.
///
/// This handles the initial validation pain.002 (reject responses).
/// Positive confirmations from the clearing system are handled separately.
pub fn build_validation_pain002(
    initiation: &PaymentInitiation,
    result: &ValidationResult,
    config: &Pain002Config,
) -> String {
    let mut xml = String::with_capacity(8192);
    let report_msg_id = format!("RPT{}", Uuid::new_v4().to_string().replace('-', "")[..32].to_uppercase());
    let now = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3f+00:00");

    xml.push_str(r#"<?xml version="1.0" encoding="UTF-8"?>"#);
    xml.push('\n');
    xml.push_str(r#"<Document xmlns="urn:iso:std:iso:20022:tech:xsd:pain.002.001.10">"#);
    xml.push('\n');
    xml.push_str("  <CstmrPmtStsRpt>\n");

    // -- Group Header --
    xml.push_str("    <GrpHdr>\n");
    xml.push_str(&format!("      <MsgId>{}</MsgId>\n", report_msg_id));
    xml.push_str(&format!("      <CreDtTm>{}</CreDtTm>\n", now));
    if let Some(ref name) = initiation.group_header.initiating_party.name {
        xml.push_str("      <InitgPty>\n");
        xml.push_str(&format!("        <Nm>{}</Nm>\n", escape_xml(name)));
        xml.push_str("      </InitgPty>\n");
    }
    xml.push_str("    </GrpHdr>\n");

    // -- Original Group Information And Status --
    xml.push_str("    <OrgnlGrpInfAndSts>\n");
    xml.push_str(&format!(
        "      <OrgnlMsgId>{}</OrgnlMsgId>\n",
        escape_xml(&initiation.group_header.msg_id)
    ));
    xml.push_str("      <OrgnlMsgNmId>pain.001.001.09</OrgnlMsgNmId>\n");
    xml.push_str(&format!(
        "      <OrgnlCreDtTm>{}</OrgnlCreDtTm>\n",
        initiation.group_header.creation_date_time.format("%Y-%m-%dT%H:%M:%S%.3f+00:00")
    ));
    xml.push_str(&format!(
        "      <OrgnlNbOfTxs>{}</OrgnlNbOfTxs>\n",
        initiation.group_header.nb_of_txs
    ));
    xml.push_str(&format!(
        "      <OrgnlCtrlSum>{}</OrgnlCtrlSum>\n",
        format_amount(initiation.group_header.ctrl_sum)
    ));

    if result.message_rejected {
        // Group-level rejection
        xml.push_str("      <GrpSts>RJCT</GrpSts>\n");
        for err in result.errors.iter().filter(|e| e.level == ValidationLevel::Message) {
            write_status_reason_info(&mut xml, "      ", &err.reason_code, &config.own_bic, Some(&err.description));
        }
    }

    xml.push_str("    </OrgnlGrpInfAndSts>\n");

    // -- Per PmtInf status (only if message not rejected at group level) --
    if !result.message_rejected {
        for (pi_idx, pmt_inf) in initiation.payment_infos.iter().enumerate() {
            xml.push_str("    <OrgnlPmtInfAndSts>\n");
            xml.push_str(&format!(
                "      <OrgnlPmtInfId>{}</OrgnlPmtInfId>\n",
                escape_xml(&pmt_inf.pmt_inf_id)
            ));
            xml.push_str(&format!(
                "      <OrgnlNbOfTxs>{}</OrgnlNbOfTxs>\n",
                pmt_inf.credit_transfers.len()
            ));
            xml.push_str(&format!(
                "      <OrgnlCtrlSum>{}</OrgnlCtrlSum>\n",
                format_amount(pmt_inf.ctrl_sum)
            ));

            let pi_errors = result.pmt_inf_errors(pi_idx);
            if !pi_errors.is_empty() {
                // PmtInf-level rejection
                xml.push_str("      <PmtInfSts>RJCT</PmtInfSts>\n");
                for err in &pi_errors {
                    write_status_reason_info(&mut xml, "      ", &err.reason_code, &config.own_bic, Some(&err.description));
                }
            } else {
                // Per-transaction status
                let mut accepted = 0u32;
                let mut rejected = 0u32;

                for (tx_idx, _tx) in pmt_inf.credit_transfers.iter().enumerate() {
                    let tx_errors = result.tx_errors(pi_idx, tx_idx);
                    if tx_errors.is_empty() {
                        accepted += 1;
                    } else {
                        rejected += 1;
                    }
                }

                // NbOfTxsPerSts
                if accepted > 0 {
                    xml.push_str("      <NbOfTxsPerSts>\n");
                    xml.push_str(&format!("        <DtldNbOfTxs>{}</DtldNbOfTxs>\n", accepted));
                    xml.push_str("        <DtldSts>ACCP</DtldSts>\n");
                    let accepted_sum: i64 = pmt_inf.credit_transfers.iter().enumerate()
                        .filter(|(i, _)| !result.is_tx_rejected(pi_idx, *i))
                        .map(|(_, tx)| tx.amount_cents)
                        .sum();
                    xml.push_str(&format!("        <DtldCtrlSum>{}</DtldCtrlSum>\n", format_amount(accepted_sum)));
                    xml.push_str("      </NbOfTxsPerSts>\n");
                }
                if rejected > 0 {
                    xml.push_str("      <NbOfTxsPerSts>\n");
                    xml.push_str(&format!("        <DtldNbOfTxs>{}</DtldNbOfTxs>\n", rejected));
                    xml.push_str("        <DtldSts>RJCT</DtldSts>\n");
                    let rejected_sum: i64 = pmt_inf.credit_transfers.iter().enumerate()
                        .filter(|(i, _)| result.is_tx_rejected(pi_idx, *i))
                        .map(|(_, tx)| tx.amount_cents)
                        .sum();
                    xml.push_str(&format!("        <DtldCtrlSum>{}</DtldCtrlSum>\n", format_amount(rejected_sum)));
                    xml.push_str("      </NbOfTxsPerSts>\n");
                }

                // Per-transaction details (only for rejected transactions)
                for (tx_idx, tx) in pmt_inf.credit_transfers.iter().enumerate() {
                    let tx_errors = result.tx_errors(pi_idx, tx_idx);
                    if tx_errors.is_empty() {
                        continue; // Only report rejected transactions in detail
                    }

                    xml.push_str("      <TxInfAndSts>\n");
                    if let Some(ref iid) = tx.instruction_id {
                        xml.push_str(&format!(
                            "        <OrgnlInstrId>{}</OrgnlInstrId>\n",
                            escape_xml(iid)
                        ));
                    }
                    xml.push_str(&format!(
                        "        <OrgnlEndToEndId>{}</OrgnlEndToEndId>\n",
                        escape_xml(&tx.end_to_end_id)
                    ));
                    if let Some(uetr_bytes) = tx.uetr {
                        let uetr = uuid::Uuid::from_bytes(uetr_bytes);
                        xml.push_str(&format!(
                            "        <OrgnlUETR>{}</OrgnlUETR>\n",
                            uetr
                        ));
                    }
                    xml.push_str("        <TxSts>RJCT</TxSts>\n");

                    for err in &tx_errors {
                        write_status_reason_info(&mut xml, "        ", &err.reason_code, &config.own_bic, Some(&err.description));
                    }

                    xml.push_str("      </TxInfAndSts>\n");
                }
            }

            xml.push_str("    </OrgnlPmtInfAndSts>\n");
        }
    }

    xml.push_str("  </CstmrPmtStsRpt>\n");
    xml.push_str("</Document>\n");

    xml
}

/// Build a positive confirmation pain.002 for transactions that cleared successfully.
pub fn build_positive_confirmation_pain002(
    initiation: &PaymentInitiation,
    pmt_inf_id: &str,
    confirmed_tx_ids: &[String],
    beneficiary_psp_bic: &str,
    _config: &Pain002Config,
) -> String {
    let mut xml = String::with_capacity(4096);
    let report_msg_id = format!("CNF{}", Uuid::new_v4().to_string().replace('-', "")[..32].to_uppercase());
    let now = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3f+00:00");

    xml.push_str(r#"<?xml version="1.0" encoding="UTF-8"?>"#);
    xml.push('\n');
    xml.push_str(r#"<Document xmlns="urn:iso:std:iso:20022:tech:xsd:pain.002.001.10">"#);
    xml.push('\n');
    xml.push_str("  <CstmrPmtStsRpt>\n");

    // Group Header
    xml.push_str("    <GrpHdr>\n");
    xml.push_str(&format!("      <MsgId>{}</MsgId>\n", report_msg_id));
    xml.push_str(&format!("      <CreDtTm>{}</CreDtTm>\n", now));
    xml.push_str("    </GrpHdr>\n");

    // Original Group Info
    xml.push_str("    <OrgnlGrpInfAndSts>\n");
    xml.push_str(&format!(
        "      <OrgnlMsgId>{}</OrgnlMsgId>\n",
        escape_xml(&initiation.group_header.msg_id)
    ));
    xml.push_str("      <OrgnlMsgNmId>pain.001.001.09</OrgnlMsgNmId>\n");
    xml.push_str("    </OrgnlGrpInfAndSts>\n");

    // PmtInf status with positive confirmations
    xml.push_str("    <OrgnlPmtInfAndSts>\n");
    xml.push_str(&format!("      <OrgnlPmtInfId>{}</OrgnlPmtInfId>\n", escape_xml(pmt_inf_id)));

    for tx_id in confirmed_tx_ids {
        xml.push_str("      <TxInfAndSts>\n");
        xml.push_str(&format!("        <OrgnlEndToEndId>{}</OrgnlEndToEndId>\n", escape_xml(tx_id)));
        xml.push_str("        <TxSts>ACCP</TxSts>\n");
        // Status originator is the beneficiary PSP
        xml.push_str("        <StsRsnInf>\n");
        xml.push_str("          <Orgtr>\n");
        xml.push_str("            <Id>\n");
        xml.push_str("              <OrgId>\n");
        xml.push_str(&format!("                <AnyBIC>{}</AnyBIC>\n", beneficiary_psp_bic));
        xml.push_str("              </OrgId>\n");
        xml.push_str("            </Id>\n");
        xml.push_str("          </Orgtr>\n");
        xml.push_str("        </StsRsnInf>\n");
        xml.push_str(&format!("        <AccptncDtTm>{}</AccptncDtTm>\n", now));
        xml.push_str("      </TxInfAndSts>\n");
    }

    xml.push_str("    </OrgnlPmtInfAndSts>\n");
    xml.push_str("  </CstmrPmtStsRpt>\n");
    xml.push_str("</Document>\n");

    xml
}

/// Build a pain.002 for clearing results (Stage 3).
///
/// Handles all outcomes: all-accepted, all-rejected, mixed, and partial timeout.
/// Each transaction gets its own `TxInfAndSts` with the clearing verdict.
///
/// Since aggregation is keyed by `(msg_id, execution_date)`, a single group
/// may span multiple PmtInf blocks. This function emits one `OrgnlPmtInfAndSts`
/// per PmtInf that has clearing results or missing transactions.
///
/// For timed-out aggregations, pass the `missing_e2e_ids` of transactions that
/// never received a clearing result — they will be reported as RJCT/TM01.
pub fn build_clearing_result_pain002(
    initiation: &PaymentInitiation,
    pmt_inf_ids: &[String],
    results: &[StoredClearingResult],
    missing_e2e_ids: &[String],
    config: &Pain002Config,
) -> String {
    let mut xml = String::with_capacity(8192);
    let report_msg_id = format!(
        "CLR{}",
        Uuid::new_v4().to_string().replace('-', "")[..32].to_uppercase()
    );
    let now = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3f+00:00");

    xml.push_str(r#"<?xml version="1.0" encoding="UTF-8"?>"#);
    xml.push('\n');
    xml.push_str(r#"<Document xmlns="urn:iso:std:iso:20022:tech:xsd:pain.002.001.10">"#);
    xml.push('\n');
    xml.push_str("  <CstmrPmtStsRpt>\n");

    // -- Group Header --
    xml.push_str("    <GrpHdr>\n");
    xml.push_str(&format!("      <MsgId>{}</MsgId>\n", report_msg_id));
    xml.push_str(&format!("      <CreDtTm>{}</CreDtTm>\n", now));
    if let Some(ref name) = initiation.group_header.initiating_party.name {
        xml.push_str("      <InitgPty>\n");
        xml.push_str(&format!("        <Nm>{}</Nm>\n", escape_xml(name)));
        xml.push_str("      </InitgPty>\n");
    }
    xml.push_str("    </GrpHdr>\n");

    // -- Original Group Information --
    xml.push_str("    <OrgnlGrpInfAndSts>\n");
    xml.push_str(&format!(
        "      <OrgnlMsgId>{}</OrgnlMsgId>\n",
        escape_xml(&initiation.group_header.msg_id)
    ));
    xml.push_str("      <OrgnlMsgNmId>pain.001.001.09</OrgnlMsgNmId>\n");
    xml.push_str("    </OrgnlGrpInfAndSts>\n");

    // -- Per PmtInf status with clearing results --
    for pmt_inf_id in pmt_inf_ids {
        let pi = initiation
            .payment_infos
            .iter()
            .find(|pi| pi.pmt_inf_id.as_str() == pmt_inf_id.as_str());

        // Collect results belonging to this PmtInf
        let pi_results: Vec<&StoredClearingResult> = results
            .iter()
            .filter(|r| r.pmt_inf_id == pmt_inf_id.as_str())
            .collect();

        // Collect missing e2e IDs belonging to this PmtInf
        let pi_missing: Vec<&String> = if let Some(pi) = pi {
            missing_e2e_ids
                .iter()
                .filter(|e2e| {
                    pi.credit_transfers
                        .iter()
                        .any(|tx| tx.end_to_end_id.as_str() == e2e.as_str())
                })
                .collect()
        } else {
            Vec::new()
        };

        // Skip PmtInf blocks with no results and no missing transactions
        if pi_results.is_empty() && pi_missing.is_empty() {
            continue;
        }

        xml.push_str("    <OrgnlPmtInfAndSts>\n");
        xml.push_str(&format!(
            "      <OrgnlPmtInfId>{}</OrgnlPmtInfId>\n",
            escape_xml(pmt_inf_id)
        ));

        if let Some(pi) = pi {
            xml.push_str(&format!(
                "      <OrgnlNbOfTxs>{}</OrgnlNbOfTxs>\n",
                pi.credit_transfers.len()
            ));
            xml.push_str(&format!(
                "      <OrgnlCtrlSum>{}</OrgnlCtrlSum>\n",
                format_amount(pi.ctrl_sum)
            ));
        }

        // Count accepted and rejected for this PmtInf
        let accepted_count = pi_results.iter().filter(|r| r.status == "Accepted").count() as u32;
        let rejected_count = pi_results.iter().filter(|r| r.status != "Accepted").count() as u32
            + pi_missing.len() as u32;

        // NbOfTxsPerSts blocks
        if accepted_count > 0 {
            let accepted_sum: i64 = if let Some(pi) = pi {
                pi_results
                    .iter()
                    .filter(|r| r.status == "Accepted")
                    .filter_map(|r| {
                        pi.credit_transfers
                            .iter()
                            .find(|tx| tx.end_to_end_id.as_str() == r.end_to_end_id)
                            .map(|tx| tx.amount_cents)
                    })
                    .sum()
            } else {
                0
            };

            xml.push_str("      <NbOfTxsPerSts>\n");
            xml.push_str(&format!(
                "        <DtldNbOfTxs>{}</DtldNbOfTxs>\n",
                accepted_count
            ));
            xml.push_str("        <DtldSts>ACCP</DtldSts>\n");
            xml.push_str(&format!(
                "        <DtldCtrlSum>{}</DtldCtrlSum>\n",
                format_amount(accepted_sum)
            ));
            xml.push_str("      </NbOfTxsPerSts>\n");
        }

        if rejected_count > 0 {
            let rejected_sum: i64 = if let Some(pi) = pi {
                let from_results: i64 = pi_results
                    .iter()
                    .filter(|r| r.status != "Accepted")
                    .filter_map(|r| {
                        pi.credit_transfers
                            .iter()
                            .find(|tx| tx.end_to_end_id.as_str() == r.end_to_end_id)
                            .map(|tx| tx.amount_cents)
                    })
                    .sum();
                let from_missing: i64 = pi_missing
                    .iter()
                    .filter_map(|e2e| {
                        pi.credit_transfers
                            .iter()
                            .find(|tx| tx.end_to_end_id.as_str() == e2e.as_str())
                            .map(|tx| tx.amount_cents)
                    })
                    .sum();
                from_results + from_missing
            } else {
                0
            };

            xml.push_str("      <NbOfTxsPerSts>\n");
            xml.push_str(&format!(
                "        <DtldNbOfTxs>{}</DtldNbOfTxs>\n",
                rejected_count
            ));
            xml.push_str("        <DtldSts>RJCT</DtldSts>\n");
            xml.push_str(&format!(
                "        <DtldCtrlSum>{}</DtldCtrlSum>\n",
                format_amount(rejected_sum)
            ));
            xml.push_str("      </NbOfTxsPerSts>\n");
        }

        // Per-transaction TxInfAndSts for this PmtInf
        for result in &pi_results {
            xml.push_str("      <TxInfAndSts>\n");
            xml.push_str(&format!(
                "        <OrgnlEndToEndId>{}</OrgnlEndToEndId>\n",
                escape_xml(&result.end_to_end_id)
            ));
            if let Some(ref uetr) = result.uetr {
                xml.push_str(&format!("        <OrgnlUETR>{}</OrgnlUETR>\n", uetr));
            }

            if result.status == "Accepted" {
                xml.push_str("        <TxSts>ACCP</TxSts>\n");
                if let Some(ref bic) = result.beneficiary_psp_bic {
                    xml.push_str("        <StsRsnInf>\n");
                    xml.push_str("          <Orgtr>\n");
                    xml.push_str("            <Id>\n");
                    xml.push_str("              <OrgId>\n");
                    xml.push_str(&format!(
                        "                <AnyBIC>{}</AnyBIC>\n",
                        bic
                    ));
                    xml.push_str("              </OrgId>\n");
                    xml.push_str("            </Id>\n");
                    xml.push_str("          </Orgtr>\n");
                    xml.push_str("        </StsRsnInf>\n");
                }
                xml.push_str(&format!(
                    "        <AccptncDtTm>{}</AccptncDtTm>\n",
                    escape_xml(&result.clearing_timestamp)
                ));
            } else {
                xml.push_str("        <TxSts>RJCT</TxSts>\n");
                let reason = result.reason_code.as_deref().unwrap_or("MS03");
                write_status_reason_info(
                    &mut xml,
                    "        ",
                    reason,
                    &config.own_bic,
                    result.additional_info.as_deref(),
                );
            }

            xml.push_str("      </TxInfAndSts>\n");
        }

        // Missing transactions (timeout) for this PmtInf — reported as RJCT/TM01
        for e2e_id in &pi_missing {
            xml.push_str("      <TxInfAndSts>\n");
            xml.push_str(&format!(
                "        <OrgnlEndToEndId>{}</OrgnlEndToEndId>\n",
                escape_xml(e2e_id)
            ));
            xml.push_str("        <TxSts>RJCT</TxSts>\n");
            write_status_reason_info(
                &mut xml,
                "        ",
                "TM01",
                &config.own_bic,
                Some("No clearing response received within scheme time limit"),
            );
            xml.push_str("      </TxInfAndSts>\n");
        }

        xml.push_str("    </OrgnlPmtInfAndSts>\n");
    }

    xml.push_str("  </CstmrPmtStsRpt>\n");
    xml.push_str("</Document>\n");

    xml
}

// ===========================================================================
// Helpers
// ===========================================================================

fn write_status_reason_info(
    xml: &mut String,
    indent: &str,
    reason_code: &str,
    originator_bic: &str,
    additional_info: Option<&str>,
) {
    xml.push_str(&format!("{}<StsRsnInf>\n", indent));
    xml.push_str(&format!("{}  <Orgtr>\n", indent));
    xml.push_str(&format!("{}    <Id>\n", indent));
    xml.push_str(&format!("{}      <OrgId>\n", indent));
    xml.push_str(&format!("{}        <AnyBIC>{}</AnyBIC>\n", indent, originator_bic));
    xml.push_str(&format!("{}      </OrgId>\n", indent));
    xml.push_str(&format!("{}    </Id>\n", indent));
    xml.push_str(&format!("{}  </Orgtr>\n", indent));
    xml.push_str(&format!("{}  <Rsn>\n", indent));
    xml.push_str(&format!("{}    <Cd>{}</Cd>\n", indent, reason_code));
    xml.push_str(&format!("{}  </Rsn>\n", indent));
    if let Some(info) = additional_info {
        // Truncate to 105 chars per EPC spec
        let truncated = if info.len() > 105 { &info[..105] } else { info };
        xml.push_str(&format!(
            "{}  <AddtlInf>{}</AddtlInf>\n",
            indent,
            escape_xml(truncated)
        ));
    }
    xml.push_str(&format!("{}</StsRsnInf>\n", indent));
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn format_amount(cents: i64) -> String {
    format!("{}.{:02}", cents / 100, (cents % 100).abs())
}

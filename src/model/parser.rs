//! XML parser for pain.001.001.09 using quick-xml.
//!
//! Parses the entire document into the in-memory PaymentInitiation model.
//! Designed for correctness, not streaming — the full document is loaded.

use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDate, Utc};
use compact_str::CompactString;
use quick_xml::events::Event;
use quick_xml::Reader;
use std::path::Path;

use crate::model::*;

/// Parse a pain.001.001.09 XML file from disk into a PaymentInitiation.
pub fn parse_file(path: &Path) -> Result<PaymentInitiation> {
    let xml_content =
        std::fs::read_to_string(path).context("Failed to read pain.001 XML file")?;
    let mut initiation = parse_xml(&xml_content)?;
    initiation.raw_xml_path = Some(path.to_string_lossy().into_owned());
    Ok(initiation)
}

/// Parse pain.001.001.09 XML string into a PaymentInitiation.
pub fn parse_xml(xml: &str) -> Result<PaymentInitiation> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);

    let mut buf = Vec::with_capacity(4096);
    let mut path: Vec<String> = Vec::new();
    let mut text_buf = String::new();

    // State
    let mut group_header: Option<GroupHeader> = None;
    let mut payment_infos: Vec<PaymentInfo> = Vec::new();

    // Temporary builders
    let mut gh_builder = GroupHeaderBuilder::default();
    let mut pi_builder: Option<PaymentInfoBuilder> = None;
    let mut tx_builder: Option<TxBuilder> = None;

    // Track which nested structure we're in
    let mut in_group_header = false;
    let mut in_pmt_inf = false;
    let mut in_cdt_trf_tx_inf = false;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(ref e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).into_owned();
                path.push(tag.clone());

                match tag.as_str() {
                    "GrpHdr" => {
                        in_group_header = true;
                        gh_builder = GroupHeaderBuilder::default();
                    }
                    "PmtInf" => {
                        in_pmt_inf = true;
                        in_group_header = false;
                        pi_builder = Some(PaymentInfoBuilder::default());
                    }
                    "CdtTrfTxInf" => {
                        in_cdt_trf_tx_inf = true;
                        tx_builder = Some(TxBuilder::default());
                    }
                    _ => {}
                }
            }
            Ok(Event::End(ref e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).into_owned();

                // Process collected text for this element
                if !text_buf.is_empty() {
                    let text = text_buf.trim().to_string();
                    let full_path = path.join("/");

                    if in_cdt_trf_tx_inf {
                        if let Some(ref mut tb) = tx_builder {
                            tb.set_field(&full_path, &text);
                        }
                    } else if in_pmt_inf {
                        if let Some(ref mut pb) = pi_builder {
                            pb.set_field(&full_path, &text);
                        }
                    } else if in_group_header {
                        gh_builder.set_field(&full_path, &text);
                    }

                    text_buf.clear();
                }

                match tag.as_str() {
                    "GrpHdr" => {
                        in_group_header = false;
                        let builder = std::mem::take(&mut gh_builder);
                        group_header = Some(builder.build()?);
                    }
                    "PmtInf" => {
                        in_pmt_inf = false;
                        if let Some(pb) = pi_builder.take() {
                            payment_infos.push(pb.build()?);
                        }
                    }
                    "CdtTrfTxInf" => {
                        in_cdt_trf_tx_inf = false;
                        if let Some(tb) = tx_builder.take() {
                            if let Some(ref mut pb) = pi_builder {
                                pb.transactions.push(tb.build()?);
                            }
                        }
                    }
                    _ => {}
                }

                path.pop();
            }
            Ok(Event::Text(ref e)) => {
                text_buf.push_str(&e.unescape().unwrap_or_default());
            }
            Ok(Event::Eof) => break,
            Err(e) => {
                return Err(anyhow::anyhow!("XML parse error at position {}: {}", reader.buffer_position(), e));
            }
            _ => {}
        }
        buf.clear();
    }

    let gh = group_header.context("Missing GroupHeader in pain.001")?;

    Ok(PaymentInitiation {
        group_header: gh,
        payment_infos,
        raw_xml_path: None,
    })
}

// ===========================================================================
// Builder types for incremental construction during parsing
// ===========================================================================

#[derive(Default)]
struct GroupHeaderBuilder {
    msg_id: Option<String>,
    creation_date_time: Option<String>,
    nb_of_txs: Option<String>,
    ctrl_sum: Option<String>,
    initg_pty_nm: Option<String>,
    initg_pty_org_any_bic: Option<String>,
    initg_pty_org_other_id: Option<String>,
    initg_pty_org_other_schme_cd: Option<String>,
}

impl GroupHeaderBuilder {
    fn set_field(&mut self, path: &str, value: &str) {
        // Match on the tail of the path for flexibility
        if path.ends_with("GrpHdr/MsgId") {
            self.msg_id = Some(value.to_string());
        } else if path.ends_with("GrpHdr/CreDtTm") {
            self.creation_date_time = Some(value.to_string());
        } else if path.ends_with("GrpHdr/NbOfTxs") {
            self.nb_of_txs = Some(value.to_string());
        } else if path.ends_with("GrpHdr/CtrlSum") {
            self.ctrl_sum = Some(value.to_string());
        } else if path.ends_with("InitgPty/Nm") {
            self.initg_pty_nm = Some(value.to_string());
        } else if path.ends_with("InitgPty/Id/OrgId/AnyBIC") {
            self.initg_pty_org_any_bic = Some(value.to_string());
        } else if path.ends_with("InitgPty/Id/OrgId/Othr/Id") {
            self.initg_pty_org_other_id = Some(value.to_string());
        } else if path.ends_with("InitgPty/Id/OrgId/Othr/SchmeNm/Cd") {
            self.initg_pty_org_other_schme_cd = Some(value.to_string());
        }
    }

    fn build(self) -> Result<GroupHeader> {
        let ctrl_sum_str = self.ctrl_sum.unwrap_or_else(|| "0".to_string());
        let ctrl_sum_cents = parse_amount_to_cents(&ctrl_sum_str)?;

        let cdt_str = self
            .creation_date_time
            .context("Missing CreDtTm")?;
        let creation_dt = parse_iso_datetime(&cdt_str)?;

        let mut org_id = OrganisationId {
            any_bic: self.initg_pty_org_any_bic.map(CompactString::new),
            lei: None,
            other: Vec::new(),
        };
        if let Some(other_id) = self.initg_pty_org_other_id {
            org_id.other.push(GenericId {
                identification: CompactString::new(&other_id),
                scheme_name: self
                    .initg_pty_org_other_schme_cd
                    .map(|c| SchemeName::Code(CompactString::new(&c))),
                issuer: None,
            });
        }

        let identification = if org_id.any_bic.is_some() || !org_id.other.is_empty() {
            Some(PartyId::Organisation(org_id))
        } else {
            None
        };

        Ok(GroupHeader {
            msg_id: CompactString::new(self.msg_id.as_deref().unwrap_or("")),
            creation_date_time: creation_dt,
            authorisations: Vec::new(),
            nb_of_txs: self
                .nb_of_txs
                .as_deref()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0),
            ctrl_sum: ctrl_sum_cents,
            initiating_party: PartyIdentification {
                name: self.initg_pty_nm.map(CompactString::new),
                postal_address: None,
                identification,
                country_of_residence: None,
            },
            forwarding_agent: None,
        })
    }
}

#[derive(Default)]
struct PaymentInfoBuilder {
    pmt_inf_id: Option<String>,
    pmt_mtd: Option<String>,
    btch_bookg: Option<String>,
    nb_of_txs: Option<String>,
    ctrl_sum: Option<String>,
    svc_lvl_cd: Option<String>,
    lcl_instrm_cd: Option<String>,
    ctgy_purp_cd: Option<String>,
    reqd_exctn_dt: Option<String>,
    reqd_exctn_dt_tm: Option<String>,
    dbtr_nm: Option<String>,
    dbtr_ctry: Option<String>,
    dbtr_iban: Option<String>,
    dbtr_agt_bicfi: Option<String>,
    dbtr_agt_other_id: Option<String>,
    chrg_br: Option<String>,
    transactions: Vec<CreditTransferTransaction>,
}

impl PaymentInfoBuilder {
    fn set_field(&mut self, path: &str, value: &str) {
        if path.ends_with("PmtInf/PmtInfId") {
            self.pmt_inf_id = Some(value.to_string());
        } else if path.ends_with("PmtInf/PmtMtd") {
            self.pmt_mtd = Some(value.to_string());
        } else if path.ends_with("PmtInf/BtchBookg") {
            self.btch_bookg = Some(value.to_string());
        } else if path.ends_with("PmtInf/NbOfTxs") {
            self.nb_of_txs = Some(value.to_string());
        } else if path.ends_with("PmtInf/CtrlSum") {
            self.ctrl_sum = Some(value.to_string());
        } else if path.ends_with("PmtTpInf/SvcLvl/Cd") {
            self.svc_lvl_cd = Some(value.to_string());
        } else if path.ends_with("PmtTpInf/LclInstrm/Cd") {
            self.lcl_instrm_cd = Some(value.to_string());
        } else if path.ends_with("PmtTpInf/CtgyPurp/Cd") {
            self.ctgy_purp_cd = Some(value.to_string());
        } else if path.ends_with("ReqdExctnDt/Dt") {
            self.reqd_exctn_dt = Some(value.to_string());
        } else if path.ends_with("ReqdExctnDt/DtTm") {
            self.reqd_exctn_dt_tm = Some(value.to_string());
        } else if path.ends_with("Dbtr/Nm") {
            self.dbtr_nm = Some(value.to_string());
        } else if path.ends_with("Dbtr/PstlAdr/Ctry") {
            self.dbtr_ctry = Some(value.to_string());
        } else if path.ends_with("DbtrAcct/Id/IBAN") {
            self.dbtr_iban = Some(value.to_string());
        } else if path.ends_with("DbtrAgt/FinInstnId/BICFI") {
            self.dbtr_agt_bicfi = Some(value.to_string());
        } else if path.ends_with("DbtrAgt/FinInstnId/Othr/Id") {
            self.dbtr_agt_other_id = Some(value.to_string());
        } else if path.ends_with("PmtInf/ChrgBr") {
            self.chrg_br = Some(value.to_string());
        }
    }

    fn build(self) -> Result<PaymentInfo> {
        let ctrl_sum_cents = parse_amount_to_cents(
            self.ctrl_sum.as_deref().unwrap_or("0"),
        )?;

        let pti = if self.svc_lvl_cd.is_some() || self.lcl_instrm_cd.is_some() {
            Some(PaymentTypeInformation {
                instruction_priority: None,
                service_level_code: self.svc_lvl_cd.map(CompactString::new),
                service_level_proprietary: None,
                local_instrument_code: self.lcl_instrm_cd.map(CompactString::new),
                local_instrument_proprietary: None,
                category_purpose_code: self.ctgy_purp_cd.map(CompactString::new),
                category_purpose_proprietary: None,
            })
        } else {
            None
        };

        let exec_date = if let Some(dt) = self.reqd_exctn_dt_tm {
            ExecutionDate::DateTime(parse_iso_datetime(&dt)?)
        } else if let Some(d) = self.reqd_exctn_dt {
            ExecutionDate::Date(NaiveDate::parse_from_str(&d, "%Y-%m-%d")?)
        } else {
            return Err(anyhow::anyhow!("Missing RequestedExecutionDate"));
        };

        let charge_bearer = match self.chrg_br.as_deref() {
            Some("SLEV") => Some(ChargeBearer::FollowingServiceLevel),
            Some(_) => Some(ChargeBearer::FollowingServiceLevel), // will be caught by validation
            None => None,
        };

        Ok(PaymentInfo {
            pmt_inf_id: CompactString::new(self.pmt_inf_id.as_deref().unwrap_or("")),
            payment_method: match self.pmt_mtd.as_deref() {
                Some("TRF") => PaymentMethod::Transfer,
                _ => PaymentMethod::Transfer, // parse as TRF, validation catches invalid values
            },
            batch_booking: self.btch_bookg.as_deref().map(|v| v == "true"),
            nb_of_txs: self.nb_of_txs.as_deref().unwrap_or("0").parse().unwrap_or(0),
            ctrl_sum: ctrl_sum_cents,
            payment_type_info: pti,
            requested_execution_date: exec_date,
            debtor: PartyIdentification {
                name: self.dbtr_nm.map(CompactString::new),
                postal_address: self.dbtr_ctry.map(|c| PostalAddress {
                    country: Some(CompactString::new(&c)),
                    ..default_postal_address()
                }),
                identification: None,
                country_of_residence: None,
            },
            debtor_account: AccountIdentification {
                iban: self.dbtr_iban.map(CompactString::new),
                other_id: None,
                currency: None,
                proxy: None,
            },
            debtor_agent: AgentIdentification {
                bicfi: self.dbtr_agt_bicfi.map(CompactString::new),
                clearing_system_id: None,
                clearing_member_id: None,
                lei: None,
                name: None,
                other_id: self.dbtr_agt_other_id.map(CompactString::new),
                postal_address: None,
            },
            ultimate_debtor: None,
            charge_bearer,
            credit_transfers: self.transactions,
        })
    }
}

#[derive(Default)]
struct TxBuilder {
    instr_id: Option<String>,
    end_to_end_id: Option<String>,
    uetr: Option<String>,
    svc_lvl_cd: Option<String>,
    lcl_instrm_cd: Option<String>,
    ctgy_purp_cd: Option<String>,
    instd_amt: Option<String>,
    _instd_amt_ccy: Option<String>,
    chrg_br: Option<String>,
    cdtr_agt_bicfi: Option<String>,
    cdtr_nm: Option<String>,
    cdtr_ctry: Option<String>,
    cdtr_twn_nm: Option<String>,
    cdtr_adr_lines: Vec<String>,
    cdtr_iban: Option<String>,
    purp_cd: Option<String>,
    ustrd: Option<String>,
    strd_ref: Option<String>,
    strd_ref_tp_cd: Option<String>,
    strd_ref_issr: Option<String>,
}

impl TxBuilder {
    fn set_field(&mut self, path: &str, value: &str) {
        if path.ends_with("PmtId/InstrId") {
            self.instr_id = Some(value.to_string());
        } else if path.ends_with("PmtId/EndToEndId") {
            self.end_to_end_id = Some(value.to_string());
        } else if path.ends_with("PmtId/UETR") {
            self.uetr = Some(value.to_string());
        } else if path.ends_with("PmtTpInf/SvcLvl/Cd") {
            self.svc_lvl_cd = Some(value.to_string());
        } else if path.ends_with("PmtTpInf/LclInstrm/Cd") {
            self.lcl_instrm_cd = Some(value.to_string());
        } else if path.ends_with("PmtTpInf/CtgyPurp/Cd") {
            self.ctgy_purp_cd = Some(value.to_string());
        } else if path.ends_with("InstdAmt") {
            self.instd_amt = Some(value.to_string());
        } else if path.ends_with("CdtTrfTxInf/ChrgBr") {
            self.chrg_br = Some(value.to_string());
        } else if path.ends_with("CdtrAgt/FinInstnId/BICFI") {
            self.cdtr_agt_bicfi = Some(value.to_string());
        } else if path.ends_with("Cdtr/Nm") {
            self.cdtr_nm = Some(value.to_string());
        } else if path.ends_with("Cdtr/PstlAdr/Ctry") {
            self.cdtr_ctry = Some(value.to_string());
        } else if path.ends_with("Cdtr/PstlAdr/TwnNm") {
            self.cdtr_twn_nm = Some(value.to_string());
        } else if path.ends_with("Cdtr/PstlAdr/AdrLine") {
            self.cdtr_adr_lines.push(value.to_string());
        } else if path.ends_with("CdtrAcct/Id/IBAN") {
            self.cdtr_iban = Some(value.to_string());
        } else if path.ends_with("Purp/Cd") {
            self.purp_cd = Some(value.to_string());
        } else if path.ends_with("RmtInf/Ustrd") {
            self.ustrd = Some(value.to_string());
        } else if path.ends_with("CdtrRefInf/Ref") {
            self.strd_ref = Some(value.to_string());
        } else if path.ends_with("CdOrPrtry/Cd") {
            self.strd_ref_tp_cd = Some(value.to_string());
        } else if path.ends_with("CdtrRefInf/Tp/Issr") {
            self.strd_ref_issr = Some(value.to_string());
        }
    }

    fn build(self) -> Result<CreditTransferTransaction> {
        let amount_cents = parse_amount_to_cents(
            self.instd_amt.as_deref().unwrap_or("0"),
        )?;

        let pti = if self.svc_lvl_cd.is_some() || self.lcl_instrm_cd.is_some() {
            Some(PaymentTypeInformation {
                instruction_priority: None,
                service_level_code: self.svc_lvl_cd.map(CompactString::new),
                service_level_proprietary: None,
                local_instrument_code: self.lcl_instrm_cd.map(CompactString::new),
                local_instrument_proprietary: None,
                category_purpose_code: self.ctgy_purp_cd.map(CompactString::new),
                category_purpose_proprietary: None,
            })
        } else {
            None
        };

        let uetr = self.uetr.and_then(|u| uuid::Uuid::parse_str(&u).ok())
            .map(|u| *u.as_bytes());

        let creditor_agent = self.cdtr_agt_bicfi.map(|b| CreditorAgentId {
            bicfi: CompactString::new(&b),
        });

        let creditor_address = if self.cdtr_ctry.is_some() || self.cdtr_twn_nm.is_some() || !self.cdtr_adr_lines.is_empty() {
            Some(PostalAddress {
                country: self.cdtr_ctry.map(CompactString::new),
                town_name: self.cdtr_twn_nm.map(CompactString::new),
                address_lines: self.cdtr_adr_lines.into_iter().map(CompactString::new).collect(),
                ..default_postal_address()
            })
        } else {
            None
        };

        let remittance_info = if let Some(ustrd) = self.ustrd {
            Some(RemittanceInformation::Unstructured(CompactString::new(&ustrd)))
        } else if let Some(ref_val) = self.strd_ref {
            Some(RemittanceInformation::Structured(StructuredRemittance {
                creditor_reference: Some(CreditorReference {
                    type_code: CompactString::new(
                        self.strd_ref_tp_cd.as_deref().unwrap_or("SCOR"),
                    ),
                    issuer: self.strd_ref_issr.map(CompactString::new),
                    reference: CompactString::new(&ref_val),
                }),
                referred_document_info: Vec::new(),
                additional_remittance_info: Vec::new(),
                total_char_count: ref_val.len() + 30, // approximate: tags + content
            }))
        } else {
            None
        };

        let purpose = self.purp_cd.map(|c| PurposeCode::Code(CompactString::new(&c)));

        let charge_bearer = match self.chrg_br.as_deref() {
            Some("SLEV") => Some(ChargeBearer::FollowingServiceLevel),
            Some(_) => Some(ChargeBearer::FollowingServiceLevel),
            None => None,
        };

        Ok(CreditTransferTransaction {
            instruction_id: self.instr_id.map(CompactString::new),
            end_to_end_id: CompactString::new(
                self.end_to_end_id.as_deref().unwrap_or(""),
            ),
            uetr,
            payment_type_info: pti,
            amount_cents,
            charge_bearer,
            ultimate_debtor: None,
            creditor_agent,
            creditor: PartyIdentification {
                name: self.cdtr_nm.map(CompactString::new),
                postal_address: creditor_address,
                identification: None,
                country_of_residence: None,
            },
            creditor_account: AccountIdentification {
                iban: self.cdtr_iban.map(CompactString::new),
                other_id: None,
                currency: None,
                proxy: None,
            },
            ultimate_creditor: None,
            purpose,
            remittance_info,
        })
    }
}

// ===========================================================================
// Helper functions
// ===========================================================================

/// Parse a decimal amount string (e.g. "1234.56") to cents (123456).
fn parse_amount_to_cents(amount_str: &str) -> Result<i64> {
    let parts: Vec<&str> = amount_str.split('.').collect();
    match parts.len() {
        1 => {
            let whole: i64 = parts[0].parse().context("Invalid amount")?;
            Ok(whole * 100)
        }
        2 => {
            let whole: i64 = parts[0].parse().context("Invalid amount whole part")?;
            let frac_str = parts[1];
            let frac: i64 = match frac_str.len() {
                0 => 0,
                1 => frac_str.parse::<i64>().context("Invalid fraction")? * 10,
                2 => frac_str.parse::<i64>().context("Invalid fraction")?,
                _ => return Err(anyhow::anyhow!("Amount has more than 2 decimal places")),
            };
            Ok(whole * 100 + frac)
        }
        _ => Err(anyhow::anyhow!("Invalid amount format: {}", amount_str)),
    }
}

fn parse_iso_datetime(s: &str) -> Result<DateTime<Utc>> {
    // Try parsing with timezone offset first, then without
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    // Try ISO format without offset (assume UTC)
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S") {
        return Ok(dt.and_utc());
    }
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f") {
        return Ok(dt.and_utc());
    }
    Err(anyhow::anyhow!("Cannot parse datetime: {}", s))
}

fn default_postal_address() -> PostalAddress {
    PostalAddress {
        department: None,
        sub_department: None,
        street_name: None,
        building_number: None,
        building_name: None,
        floor: None,
        post_box: None,
        room: None,
        post_code: None,
        town_name: None,
        town_location_name: None,
        district_name: None,
        country_sub_division: None,
        country: None,
        address_lines: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_amount_to_cents() {
        assert_eq!(parse_amount_to_cents("100").unwrap(), 10000);
        assert_eq!(parse_amount_to_cents("100.50").unwrap(), 10050);
        assert_eq!(parse_amount_to_cents("0.01").unwrap(), 1);
        assert_eq!(parse_amount_to_cents("999999999.99").unwrap(), 99999999999);
    }
}

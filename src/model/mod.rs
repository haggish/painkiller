//! Core data model for SCT Inst payment initiation (pain.001.001.09)
//!
//! Designed for memory efficiency: ~300-350 bytes per transaction.
//! 100,000 transactions ≈ 30-35 MB in Rust.

pub mod parser;

use chrono::{DateTime, NaiveDate, Utc};
use compact_str::CompactString;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Top-level payment initiation
// ---------------------------------------------------------------------------

/// Complete parsed pain.001.001.09 payment initiation held in memory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentInitiation {
    pub group_header: GroupHeader,
    pub payment_infos: Vec<PaymentInfo>,
    /// Path to the raw XML file on disk (for external forwarding).
    #[serde(skip)]
    pub raw_xml_path: Option<String>,
}

// ---------------------------------------------------------------------------
// Group Header (GrpHdr)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupHeader {
    /// MsgId - unique per customer, min 90 days
    pub msg_id: CompactString,
    /// CreDtTm
    pub creation_date_time: DateTime<Utc>,
    /// Authorisation (0..2)
    pub authorisations: Vec<CompactString>,
    /// NbOfTxs at message level
    pub nb_of_txs: u32,
    /// CtrlSum at message level (stored as cents to avoid floating point)
    pub ctrl_sum: i64,
    /// InitgPty
    pub initiating_party: PartyIdentification,
    /// FwdgAgt (optional)
    pub forwarding_agent: Option<AgentIdentification>,
}

// ---------------------------------------------------------------------------
// Payment Information (PmtInf)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentInfo {
    /// PmtInfId
    pub pmt_inf_id: CompactString,
    /// PmtMtd - must be TRF for SCT Inst
    pub payment_method: PaymentMethod,
    /// BtchBookg
    pub batch_booking: Option<bool>,
    /// NbOfTxs at PmtInf level
    pub nb_of_txs: u32,
    /// CtrlSum at PmtInf level (cents)
    pub ctrl_sum: i64,
    /// PmtTpInf at PmtInf level (mutually exclusive with tx level)
    pub payment_type_info: Option<PaymentTypeInformation>,
    /// ReqdExctnDt
    pub requested_execution_date: ExecutionDate,
    /// Dbtr
    pub debtor: PartyIdentification,
    /// DbtrAcct
    pub debtor_account: AccountIdentification,
    /// DbtrAgt
    pub debtor_agent: AgentIdentification,
    /// UltmtDbtr at PmtInf level
    pub ultimate_debtor: Option<PartyIdentification>,
    /// ChrgBr at PmtInf level
    pub charge_bearer: Option<ChargeBearer>,
    /// CdtTrfTxInf
    pub credit_transfers: Vec<CreditTransferTransaction>,
}

// ---------------------------------------------------------------------------
// Credit Transfer Transaction Information (CdtTrfTxInf)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreditTransferTransaction {
    // -- Payment Identification --
    /// InstrId (optional, max 35)
    pub instruction_id: Option<CompactString>,
    /// EndToEndId (mandatory, max 35)
    pub end_to_end_id: CompactString,
    /// UETR (optional, UUIDv4 stored as raw bytes)
    pub uetr: Option<[u8; 16]>,

    // -- Payment Type Information (at tx level, mutually exclusive with PmtInf level) --
    pub payment_type_info: Option<PaymentTypeInformation>,

    // -- Amount --
    /// Instructed amount in EUR cents. 0.01 EUR = 1, 999999999.99 EUR = 99999999999
    pub amount_cents: i64,

    // -- Charge Bearer --
    pub charge_bearer: Option<ChargeBearer>,

    // -- Ultimate Debtor at tx level --
    pub ultimate_debtor: Option<PartyIdentification>,

    // -- Creditor Agent --
    pub creditor_agent: Option<CreditorAgentId>,

    // -- Creditor --
    pub creditor: PartyIdentification,

    // -- Creditor Account --
    pub creditor_account: AccountIdentification,

    // -- Ultimate Creditor --
    pub ultimate_creditor: Option<PartyIdentification>,

    // -- Purpose --
    pub purpose: Option<PurposeCode>,

    // -- Remittance Information --
    pub remittance_info: Option<RemittanceInformation>,
}

// ---------------------------------------------------------------------------
// Supporting types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PaymentMethod {
    /// TRF - Credit Transfer (only allowed value for SCT Inst)
    Transfer,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentTypeInformation {
    /// InstrPrty (optional)
    pub instruction_priority: Option<CompactString>,
    /// SvcLvl/Cd - must be "SEPA" for SCT Inst
    pub service_level_code: Option<CompactString>,
    /// SvcLvl/Prtry
    pub service_level_proprietary: Option<CompactString>,
    /// LclInstrm/Cd - must be "INST" for SCT Inst
    pub local_instrument_code: Option<CompactString>,
    /// LclInstrm/Prtry
    pub local_instrument_proprietary: Option<CompactString>,
    /// CtgyPurp/Cd
    pub category_purpose_code: Option<CompactString>,
    /// CtgyPurp/Prtry
    pub category_purpose_proprietary: Option<CompactString>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ExecutionDate {
    Date(NaiveDate),
    DateTime(DateTime<Utc>),
}

impl ExecutionDate {
    /// Extract the date portion (ignoring time) for aggregation grouping.
    pub fn to_naive_date(&self) -> NaiveDate {
        match self {
            ExecutionDate::Date(d) => *d,
            ExecutionDate::DateTime(dt) => dt.date_naive(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartyIdentification {
    /// Nm (max 70 for SEPA)
    pub name: Option<CompactString>,
    /// PstlAdr
    pub postal_address: Option<PostalAddress>,
    /// Id
    pub identification: Option<PartyId>,
    /// CtryOfRes
    pub country_of_residence: Option<CompactString>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PartyId {
    Organisation(OrganisationId),
    Private(PrivateId),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrganisationId {
    pub any_bic: Option<CompactString>,
    pub lei: Option<CompactString>,
    pub other: Vec<GenericId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrivateId {
    pub date_and_place_of_birth: Option<DateAndPlaceOfBirth>,
    pub other: Vec<GenericId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DateAndPlaceOfBirth {
    pub birth_date: NaiveDate,
    pub province_of_birth: Option<CompactString>,
    pub city_of_birth: CompactString,
    pub country_of_birth: CompactString,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GenericId {
    pub identification: CompactString,
    pub scheme_name: Option<SchemeName>,
    pub issuer: Option<CompactString>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SchemeName {
    Code(CompactString),
    Proprietary(CompactString),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostalAddress {
    pub department: Option<CompactString>,
    pub sub_department: Option<CompactString>,
    pub street_name: Option<CompactString>,
    pub building_number: Option<CompactString>,
    pub building_name: Option<CompactString>,
    pub floor: Option<CompactString>,
    pub post_box: Option<CompactString>,
    pub room: Option<CompactString>,
    pub post_code: Option<CompactString>,
    pub town_name: Option<CompactString>,
    pub town_location_name: Option<CompactString>,
    pub district_name: Option<CompactString>,
    pub country_sub_division: Option<CompactString>,
    pub country: Option<CompactString>,
    pub address_lines: Vec<CompactString>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountIdentification {
    /// IBAN (mandatory for SCT Inst)
    pub iban: Option<CompactString>,
    /// Other (for NOTPROVIDED on debtor agent)
    pub other_id: Option<CompactString>,
    /// Ccy
    pub currency: Option<CompactString>,
    /// Prxy
    pub proxy: Option<ProxyAccount>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyAccount {
    pub proxy_type: Option<CompactString>,
    pub identification: CompactString,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentIdentification {
    pub bicfi: Option<CompactString>,
    pub clearing_system_id: Option<CompactString>,
    pub clearing_member_id: Option<CompactString>,
    pub lei: Option<CompactString>,
    pub name: Option<CompactString>,
    pub other_id: Option<CompactString>,
    pub postal_address: Option<PostalAddress>,
}

/// Creditor Agent - for SCT Inst, only BICFI is allowed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreditorAgentId {
    pub bicfi: CompactString,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChargeBearer {
    /// SLEV - only allowed value for SCT Inst
    FollowingServiceLevel,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PurposeCode {
    Code(CompactString),
    Proprietary(CompactString),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RemittanceInformation {
    Unstructured(CompactString),
    Structured(StructuredRemittance),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StructuredRemittance {
    pub creditor_reference: Option<CreditorReference>,
    pub referred_document_info: Vec<ReferredDocumentInfo>,
    pub additional_remittance_info: Vec<CompactString>,
    /// Total character count of the structured block (tags + data, must be <= 140)
    pub total_char_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreditorReference {
    /// Must be SCOR for SCT Inst
    pub type_code: CompactString,
    pub issuer: Option<CompactString>,
    pub reference: CompactString,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReferredDocumentInfo {
    pub type_code: Option<CompactString>,
    pub number: Option<CompactString>,
    pub related_date: Option<NaiveDate>,
}

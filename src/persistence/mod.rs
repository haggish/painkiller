//! Persistence for pain.002 reports and payment state.
//!
//! Provides a `ReportStorage` trait with two implementations:
//! - `InMemoryReportStore` — for development and testing (no database required)
//! - `ReportRepository` — PostgreSQL-backed production store

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

/// A stored pain.002 report record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusReport {
    pub report_id: Uuid,
    pub original_msg_id: String,
    pub original_msg_nm_id: String,
    pub report_msg_id: String,
    pub initiating_party: Option<String>,
    pub processing_source: ProcessingSource,
    pub report_type: ReportType,
    pub report_date: chrono::NaiveDate,
    pub created_at: DateTime<Utc>,
    pub report_xml: String,
    pub report_xml_hash: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text")]
pub enum ProcessingSource {
    Internal,
    External,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text")]
pub enum ReportType {
    /// Initial validation reject
    ValidationReject,
    /// Positive confirmation from clearing
    PositiveConfirmation,
    /// Negative confirmation (timeout/error from clearing)
    NegativeConfirmation,
    /// External processing result
    ExternalResult,
}

impl std::fmt::Display for ReportType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReportType::ValidationReject => write!(f, "ValidationReject"),
            ReportType::PositiveConfirmation => write!(f, "PositiveConfirmation"),
            ReportType::NegativeConfirmation => write!(f, "NegativeConfirmation"),
            ReportType::ExternalResult => write!(f, "ExternalResult"),
        }
    }
}

impl std::fmt::Display for ProcessingSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProcessingSource::Internal => write!(f, "Internal"),
            ProcessingSource::External => write!(f, "External"),
        }
    }
}

// ===========================================================================
// Trait
// ===========================================================================

/// Abstract storage for pain.002 status reports.
#[async_trait]
pub trait ReportStorage: Send + Sync {
    /// Store a pain.002 report.
    async fn store(&self, report: StatusReport) -> anyhow::Result<()>;

    /// Find all reports for a given original MsgId, ordered by creation time.
    async fn find_by_original_msg_id(
        &self,
        original_msg_id: &str,
    ) -> anyhow::Result<Vec<StatusReport>>;
}

// ===========================================================================
// In-memory implementation
// ===========================================================================

/// In-memory store for pain.002 status reports.
///
/// Reports are lost on process restart. Suitable for development and testing.
pub struct InMemoryReportStore {
    reports: tokio::sync::RwLock<Vec<StatusReport>>,
}

impl InMemoryReportStore {
    pub fn new() -> Self {
        Self {
            reports: tokio::sync::RwLock::new(Vec::new()),
        }
    }
}

#[async_trait]
impl ReportStorage for InMemoryReportStore {
    async fn store(&self, report: StatusReport) -> anyhow::Result<()> {
        tracing::info!(
            report_id = %report.report_id,
            original_msg_id = %report.original_msg_id,
            report_type = %report.report_type,
            "Stored pain.002 report (in-memory)"
        );
        self.reports.write().await.push(report);
        Ok(())
    }

    async fn find_by_original_msg_id(
        &self,
        original_msg_id: &str,
    ) -> anyhow::Result<Vec<StatusReport>> {
        let reports = self.reports.read().await;
        let mut matched: Vec<StatusReport> = reports
            .iter()
            .filter(|r| r.original_msg_id == original_msg_id)
            .cloned()
            .collect();
        matched.sort_by_key(|r| r.created_at);
        Ok(matched)
    }
}

// ===========================================================================
// PostgreSQL implementation
// ===========================================================================

/// PostgreSQL-backed repository for pain.002 status reports.
pub struct PgReportStore {
    pool: PgPool,
}

impl PgReportStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Initialize the database schema.
    pub async fn initialize(&self) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS payment_status_reports (
                report_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                original_msg_id    VARCHAR(35) NOT NULL,
                original_msg_nm_id VARCHAR(35) NOT NULL,
                report_msg_id      VARCHAR(35) NOT NULL,
                initiating_party   VARCHAR(140),
                processing_source  TEXT NOT NULL DEFAULT 'Internal',
                report_type        TEXT NOT NULL,
                report_date        DATE NOT NULL,
                created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
                report_xml         TEXT NOT NULL,
                report_xml_hash    BYTEA NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_reports_orig_msg
                ON payment_status_reports(original_msg_id);

            CREATE INDEX IF NOT EXISTS idx_reports_party_date
                ON payment_status_reports(initiating_party, report_date);

            CREATE INDEX IF NOT EXISTS idx_reports_report_msg_id
                ON payment_status_reports(report_msg_id);
            "#,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}

#[async_trait]
impl ReportStorage for PgReportStore {
    async fn store(&self, report: StatusReport) -> anyhow::Result<()> {
        sqlx::query(
            r#"
            INSERT INTO payment_status_reports
                (report_id, original_msg_id, original_msg_nm_id, report_msg_id,
                 initiating_party, processing_source, report_type, report_date,
                 created_at, report_xml, report_xml_hash)
            VALUES ($1, $2, $3, $4, $5, $6::text, $7::text, $8, $9, $10, $11)
            "#,
        )
        .bind(report.report_id)
        .bind(&report.original_msg_id)
        .bind(&report.original_msg_nm_id)
        .bind(&report.report_msg_id)
        .bind(&report.initiating_party)
        .bind(format!("{}", report.processing_source))
        .bind(format!("{}", report.report_type))
        .bind(report.report_date)
        .bind(report.created_at)
        .bind(&report.report_xml)
        .bind(&report.report_xml_hash)
        .execute(&self.pool)
        .await?;

        tracing::info!(
            report_id = %report.report_id,
            original_msg_id = %report.original_msg_id,
            report_type = %report.report_type,
            "Stored pain.002 report (PostgreSQL)"
        );

        Ok(())
    }

    async fn find_by_original_msg_id(
        &self,
        original_msg_id: &str,
    ) -> anyhow::Result<Vec<StatusReport>> {
        let rows = sqlx::query_as::<_, StatusReportRow>(
            r#"
            SELECT report_id, original_msg_id, original_msg_nm_id, report_msg_id,
                   initiating_party, processing_source, report_type, report_date,
                   created_at, report_xml, report_xml_hash
            FROM payment_status_reports
            WHERE original_msg_id = $1
            ORDER BY created_at
            "#,
        )
        .bind(original_msg_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|r| r.into()).collect())
    }
}

// Internal row type for sqlx mapping
#[derive(sqlx::FromRow)]
struct StatusReportRow {
    report_id: Uuid,
    original_msg_id: String,
    original_msg_nm_id: String,
    report_msg_id: String,
    initiating_party: Option<String>,
    processing_source: String,
    report_type: String,
    report_date: chrono::NaiveDate,
    created_at: DateTime<Utc>,
    report_xml: String,
    report_xml_hash: Vec<u8>,
}

impl From<StatusReportRow> for StatusReport {
    fn from(row: StatusReportRow) -> Self {
        Self {
            report_id: row.report_id,
            original_msg_id: row.original_msg_id,
            original_msg_nm_id: row.original_msg_nm_id,
            report_msg_id: row.report_msg_id,
            initiating_party: row.initiating_party,
            processing_source: match row.processing_source.as_str() {
                "External" => ProcessingSource::External,
                _ => ProcessingSource::Internal,
            },
            report_type: match row.report_type.as_str() {
                "PositiveConfirmation" => ReportType::PositiveConfirmation,
                "NegativeConfirmation" => ReportType::NegativeConfirmation,
                "ExternalResult" => ReportType::ExternalResult,
                _ => ReportType::ValidationReject,
            },
            report_date: row.report_date,
            created_at: row.created_at,
            report_xml: row.report_xml,
            report_xml_hash: row.report_xml_hash,
        }
    }
}
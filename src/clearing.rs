//! Clearing result aggregation storage.
//!
//! Tracks in-flight clearing aggregations: when Stage 1 emits Kafka events
//! for valid transactions, a seed row is created per `(msg_id, execution_date)`
//! with the expected transaction count. As `ClearingResultEvent`s arrive,
//! they are recorded atomically. Once all expected results have arrived
//! (or a timeout fires), the aggregation is considered complete and a
//! final pain.002 can be built.
//!
//! Provides a `ClearingAggregationStorage` trait with two implementations:
//! - `InMemoryClearingAggregationStore` — for development and testing
//! - `PgClearingAggregationStore` — PostgreSQL-backed production store

use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

use crate::kafka::ClearingResultEvent;

// ===========================================================================
// Domain types
// ===========================================================================

/// Status of an aggregation group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AggregationStatus {
    /// Waiting for clearing results
    Pending,
    /// All expected results received
    Complete,
    /// Timeout sweep marked this group as timed out
    TimedOut,
    /// Processing failed
    Failed,
}

impl std::fmt::Display for AggregationStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AggregationStatus::Pending => write!(f, "Pending"),
            AggregationStatus::Complete => write!(f, "Complete"),
            AggregationStatus::TimedOut => write!(f, "TimedOut"),
            AggregationStatus::Failed => write!(f, "Failed"),
        }
    }
}

fn parse_aggregation_status(s: &str) -> AggregationStatus {
    match s {
        "Pending" => AggregationStatus::Pending,
        "Complete" => AggregationStatus::Complete,
        "TimedOut" => AggregationStatus::TimedOut,
        "Failed" => AggregationStatus::Failed,
        _ => AggregationStatus::Failed,
    }
}

/// A single clearing result stored in the JSONB array.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredClearingResult {
    pub end_to_end_id: String,
    pub pmt_inf_id: String,
    pub uetr: Option<String>,
    /// "Accepted", "Rejected", or "Timeout"
    pub status: String,
    pub reason_code: Option<String>,
    pub additional_info: Option<String>,
    pub beneficiary_psp_bic: Option<String>,
    pub clearing_timestamp: String,
}

impl From<&ClearingResultEvent> for StoredClearingResult {
    fn from(event: &ClearingResultEvent) -> Self {
        use crate::kafka::ClearingStatus;
        Self {
            end_to_end_id: event.end_to_end_id.to_string(),
            pmt_inf_id: event.pmt_inf_id.to_string(),
            uetr: event.uetr.clone(),
            status: match event.status {
                ClearingStatus::Accepted => "Accepted".to_string(),
                ClearingStatus::Rejected => "Rejected".to_string(),
                ClearingStatus::Timeout => "Timeout".to_string(),
            },
            reason_code: event.reason_code.as_ref().map(|c| c.to_string()),
            additional_info: event.additional_info.clone(),
            beneficiary_psp_bic: event.beneficiary_psp_bic.as_ref().map(|b| b.to_string()),
            clearing_timestamp: event.clearing_timestamp.clone(),
        }
    }
}

/// The aggregation group state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClearingAggregation {
    pub id: Uuid,
    pub msg_id: String,
    pub execution_date: NaiveDate,
    pub expected_count: u32,
    pub received_count: u32,
    pub status: AggregationStatus,
    pub results: Vec<StoredClearingResult>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

/// The outcome of recording a clearing result.
#[derive(Debug)]
pub enum RecordOutcome {
    /// Result recorded, group still incomplete.
    Pending { received: u32, expected: u32 },
    /// Result recorded and the group is now complete.
    Complete(ClearingAggregation),
    /// No aggregation group found for this (msg_id, execution_date).
    GroupNotFound,
    /// This end_to_end_id was already recorded (idempotent skip).
    Duplicate,
}

// ===========================================================================
// Trait
// ===========================================================================

/// Abstract storage for clearing result aggregations.
#[async_trait]
pub trait ClearingAggregationStorage: Send + Sync {
    /// Store the original pain.001 XML for a msg_id (idempotent).
    async fn store_original_xml(
        &self,
        msg_id: &str,
        xml: &str,
        initiating_party: Option<&str>,
    ) -> anyhow::Result<()>;

    /// Retrieve the original pain.001 XML for a msg_id.
    async fn get_original_xml(&self, msg_id: &str) -> anyhow::Result<Option<String>>;

    /// Seed an aggregation group. Called by Stage 1 after validation.
    /// Idempotent — a second call with the same (msg_id, execution_date) is a no-op.
    async fn seed_aggregation(
        &self,
        msg_id: &str,
        execution_date: NaiveDate,
        expected_count: u32,
    ) -> anyhow::Result<()>;

    /// Record a clearing result event. Returns the outcome.
    ///
    /// Atomically: append the result, increment received_count,
    /// set status to Complete if received_count reaches expected_count.
    async fn record_clearing_result(
        &self,
        event: &ClearingResultEvent,
    ) -> anyhow::Result<RecordOutcome>;

    /// Find all aggregation groups that are still Pending and whose
    /// clearing deadline has passed. Used by the timeout sweep.
    async fn find_timed_out(
        &self,
        deadline_before: DateTime<Utc>,
    ) -> anyhow::Result<Vec<ClearingAggregation>>;

    /// Mark an aggregation group as timed out and return its current state.
    /// Returns None if the group was already completed/timed out.
    async fn mark_timed_out(&self, id: Uuid) -> anyhow::Result<Option<ClearingAggregation>>;
}

// ===========================================================================
// In-memory implementation
// ===========================================================================

/// In-memory store for clearing aggregations.
///
/// State is lost on process restart. Suitable for development and testing.
pub struct InMemoryClearingAggregationStore {
    /// Original XML keyed by msg_id
    originals: tokio::sync::RwLock<std::collections::HashMap<String, (String, Option<String>)>>,
    /// Aggregation groups keyed by (msg_id, execution_date)
    aggregations:
        tokio::sync::RwLock<std::collections::HashMap<(String, NaiveDate), ClearingAggregation>>,
}

impl InMemoryClearingAggregationStore {
    pub fn new() -> Self {
        Self {
            originals: tokio::sync::RwLock::new(std::collections::HashMap::new()),
            aggregations: tokio::sync::RwLock::new(std::collections::HashMap::new()),
        }
    }
}

#[async_trait]
impl ClearingAggregationStorage for InMemoryClearingAggregationStore {
    async fn store_original_xml(
        &self,
        msg_id: &str,
        xml: &str,
        initiating_party: Option<&str>,
    ) -> anyhow::Result<()> {
        let mut originals = self.originals.write().await;
        originals
            .entry(msg_id.to_string())
            .or_insert_with(|| (xml.to_string(), initiating_party.map(|s| s.to_string())));
        tracing::info!(msg_id = msg_id, "Stored original XML (in-memory)");
        Ok(())
    }

    async fn get_original_xml(&self, msg_id: &str) -> anyhow::Result<Option<String>> {
        let originals = self.originals.read().await;
        Ok(originals.get(msg_id).map(|(xml, _)| xml.clone()))
    }

    async fn seed_aggregation(
        &self,
        msg_id: &str,
        execution_date: NaiveDate,
        expected_count: u32,
    ) -> anyhow::Result<()> {
        let mut aggregations = self.aggregations.write().await;
        let key = (msg_id.to_string(), execution_date);
        aggregations.entry(key).or_insert_with(|| {
            tracing::info!(
                msg_id = msg_id,
                execution_date = %execution_date,
                expected_count = expected_count,
                "Seeded aggregation group (in-memory)"
            );
            ClearingAggregation {
                id: Uuid::new_v4(),
                msg_id: msg_id.to_string(),
                execution_date,
                expected_count,
                received_count: 0,
                status: AggregationStatus::Pending,
                results: Vec::new(),
                created_at: Utc::now(),
                updated_at: Utc::now(),
                completed_at: None,
            }
        });
        Ok(())
    }

    async fn record_clearing_result(
        &self,
        event: &ClearingResultEvent,
    ) -> anyhow::Result<RecordOutcome> {
        let mut aggregations = self.aggregations.write().await;
        let execution_date = event.requested_execution_date;
        let key = (event.original_msg_id.to_string(), execution_date);

        let agg = match aggregations.get_mut(&key) {
            Some(a) => a,
            None => return Ok(RecordOutcome::GroupNotFound),
        };

        if agg.status != AggregationStatus::Pending {
            return Ok(RecordOutcome::Duplicate);
        }

        // Check for duplicate end_to_end_id
        let e2e = event.end_to_end_id.as_str();
        if agg.results.iter().any(|r| r.end_to_end_id == e2e) {
            return Ok(RecordOutcome::Duplicate);
        }

        let stored = StoredClearingResult::from(event);
        agg.results.push(stored);
        agg.received_count += 1;
        agg.updated_at = Utc::now();

        if agg.received_count >= agg.expected_count {
            agg.status = AggregationStatus::Complete;
            agg.completed_at = Some(Utc::now());
            Ok(RecordOutcome::Complete(agg.clone()))
        } else {
            Ok(RecordOutcome::Pending {
                received: agg.received_count,
                expected: agg.expected_count,
            })
        }
    }

    async fn find_timed_out(
        &self,
        _deadline_before: DateTime<Utc>,
    ) -> anyhow::Result<Vec<ClearingAggregation>> {
        let aggregations = self.aggregations.read().await;
        // Return all Pending groups; the sweep computes per-group deadlines
        // using the bank timezone and filters accordingly.
        Ok(aggregations
            .values()
            .filter(|a| a.status == AggregationStatus::Pending)
            .cloned()
            .collect())
    }

    async fn mark_timed_out(&self, id: Uuid) -> anyhow::Result<Option<ClearingAggregation>> {
        let mut aggregations = self.aggregations.write().await;
        for agg in aggregations.values_mut() {
            if agg.id == id && agg.status == AggregationStatus::Pending {
                agg.status = AggregationStatus::TimedOut;
                agg.updated_at = Utc::now();
                agg.completed_at = Some(Utc::now());
                return Ok(Some(agg.clone()));
            }
        }
        Ok(None)
    }
}

// ===========================================================================
// PostgreSQL implementation
// ===========================================================================

/// PostgreSQL-backed store for clearing aggregations.
pub struct PgClearingAggregationStore {
    pool: PgPool,
}

impl PgClearingAggregationStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Initialize the database schema.
    pub async fn initialize(&self) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS original_initiations (
                msg_id           VARCHAR(35) PRIMARY KEY,
                original_xml     TEXT NOT NULL,
                initiating_party VARCHAR(140),
                created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
            );

            CREATE TABLE IF NOT EXISTS clearing_aggregations (
                id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                msg_id           VARCHAR(35) NOT NULL,
                execution_date   DATE NOT NULL,
                expected_count   INTEGER NOT NULL,
                received_count   INTEGER NOT NULL DEFAULT 0,
                status           TEXT NOT NULL DEFAULT 'Pending',
                results          JSONB NOT NULL DEFAULT '[]'::jsonb,
                created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
                updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
                completed_at     TIMESTAMPTZ,
                CONSTRAINT uq_clearing_agg_msg_exec_date UNIQUE (msg_id, execution_date)
            );

            CREATE INDEX IF NOT EXISTS idx_clearing_agg_status
                ON clearing_aggregations(status, execution_date);

            CREATE INDEX IF NOT EXISTS idx_clearing_agg_msg_id
                ON clearing_aggregations(msg_id);
            "#,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}

#[async_trait]
impl ClearingAggregationStorage for PgClearingAggregationStore {
    async fn store_original_xml(
        &self,
        msg_id: &str,
        xml: &str,
        initiating_party: Option<&str>,
    ) -> anyhow::Result<()> {
        sqlx::query(
            r#"
            INSERT INTO original_initiations (msg_id, original_xml, initiating_party)
            VALUES ($1, $2, $3)
            ON CONFLICT (msg_id) DO NOTHING
            "#,
        )
        .bind(msg_id)
        .bind(xml)
        .bind(initiating_party)
        .execute(&self.pool)
        .await?;

        tracing::info!(msg_id = msg_id, "Stored original XML (PostgreSQL)");
        Ok(())
    }

    async fn get_original_xml(&self, msg_id: &str) -> anyhow::Result<Option<String>> {
        let row: Option<(String,)> = sqlx::query_as(
            r#"
            SELECT original_xml FROM original_initiations WHERE msg_id = $1
            "#,
        )
        .bind(msg_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|(xml,)| xml))
    }

    async fn seed_aggregation(
        &self,
        msg_id: &str,
        execution_date: NaiveDate,
        expected_count: u32,
    ) -> anyhow::Result<()> {
        sqlx::query(
            r#"
            INSERT INTO clearing_aggregations (id, msg_id, execution_date, expected_count)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (msg_id, execution_date) DO NOTHING
            "#,
        )
        .bind(Uuid::new_v4())
        .bind(msg_id)
        .bind(execution_date)
        .bind(expected_count as i32)
        .execute(&self.pool)
        .await?;

        tracing::info!(
            msg_id = msg_id,
            execution_date = %execution_date,
            expected_count = expected_count,
            "Seeded aggregation group (PostgreSQL)"
        );
        Ok(())
    }

    async fn record_clearing_result(
        &self,
        event: &ClearingResultEvent,
    ) -> anyhow::Result<RecordOutcome> {
        let mut tx = self.pool.begin().await?;

        // Lock the row for this (msg_id, execution_date) group
        let row: Option<AggregationRow> = sqlx::query_as(
            r#"
            SELECT id, msg_id, execution_date, expected_count, received_count,
                   status, results, created_at, updated_at, completed_at
            FROM clearing_aggregations
            WHERE msg_id = $1 AND execution_date = $2
            FOR UPDATE
            "#,
        )
        .bind(event.original_msg_id.as_str())
        .bind(event.requested_execution_date)
        .fetch_optional(&mut *tx)
        .await?;

        let row = match row {
            Some(r) => r,
            None => {
                tx.rollback().await?;
                return Ok(RecordOutcome::GroupNotFound);
            }
        };

        if row.status != "Pending" {
            tx.rollback().await?;
            return Ok(RecordOutcome::Duplicate);
        }

        // Check for duplicate end_to_end_id in existing results
        let existing: Vec<StoredClearingResult> = serde_json::from_value(row.results.clone())
            .unwrap_or_default();
        if existing
            .iter()
            .any(|r| r.end_to_end_id == event.end_to_end_id.as_str())
        {
            tx.rollback().await?;
            return Ok(RecordOutcome::Duplicate);
        }

        let stored = StoredClearingResult::from(event);
        let stored_json = serde_json::to_value(&stored)?;

        let new_received = row.received_count + 1;
        let is_complete = new_received >= row.expected_count;

        sqlx::query(
            r#"
            UPDATE clearing_aggregations
            SET received_count = $1,
                results = results || $2::jsonb,
                updated_at = now(),
                status = $3,
                completed_at = CASE WHEN $4 THEN now() ELSE NULL END
            WHERE id = $5
            "#,
        )
        .bind(new_received)
        .bind(stored_json)
        .bind(if is_complete { "Complete" } else { "Pending" })
        .bind(is_complete)
        .bind(row.id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        if is_complete {
            let mut all_results = existing;
            all_results.push(stored);

            Ok(RecordOutcome::Complete(ClearingAggregation {
                id: row.id,
                msg_id: row.msg_id,
                execution_date: row.execution_date,
                expected_count: row.expected_count as u32,
                received_count: new_received as u32,
                status: AggregationStatus::Complete,
                results: all_results,
                created_at: row.created_at,
                updated_at: Utc::now(),
                completed_at: Some(Utc::now()),
            }))
        } else {
            Ok(RecordOutcome::Pending {
                received: new_received as u32,
                expected: row.expected_count as u32,
            })
        }
    }

    async fn find_timed_out(
        &self,
        _deadline_before: DateTime<Utc>,
    ) -> anyhow::Result<Vec<ClearingAggregation>> {
        // Return all Pending groups; the sweep computes per-group deadlines
        let rows: Vec<AggregationRow> = sqlx::query_as(
            r#"
            SELECT id, msg_id, execution_date, expected_count, received_count,
                   status, results, created_at, updated_at, completed_at
            FROM clearing_aggregations
            WHERE status = 'Pending'
            ORDER BY execution_date
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|r| r.into()).collect())
    }

    async fn mark_timed_out(&self, id: Uuid) -> anyhow::Result<Option<ClearingAggregation>> {
        let mut tx = self.pool.begin().await?;

        let row: Option<AggregationRow> = sqlx::query_as(
            r#"
            SELECT id, msg_id, execution_date, expected_count, received_count,
                   status, results, created_at, updated_at, completed_at
            FROM clearing_aggregations
            WHERE id = $1 AND status = 'Pending'
            FOR UPDATE
            "#,
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;

        let row = match row {
            Some(r) => r,
            None => {
                tx.rollback().await?;
                return Ok(None);
            }
        };

        sqlx::query(
            r#"
            UPDATE clearing_aggregations
            SET status = 'TimedOut', updated_at = now(), completed_at = now()
            WHERE id = $1
            "#,
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        let mut agg: ClearingAggregation = row.into();
        agg.status = AggregationStatus::TimedOut;
        agg.updated_at = Utc::now();
        agg.completed_at = Some(Utc::now());
        Ok(Some(agg))
    }
}

// Internal row type for sqlx mapping
#[derive(sqlx::FromRow)]
struct AggregationRow {
    id: Uuid,
    msg_id: String,
    execution_date: NaiveDate,
    expected_count: i32,
    received_count: i32,
    status: String,
    results: serde_json::Value,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    completed_at: Option<DateTime<Utc>>,
}

impl From<AggregationRow> for ClearingAggregation {
    fn from(row: AggregationRow) -> Self {
        Self {
            id: row.id,
            msg_id: row.msg_id,
            execution_date: row.execution_date,
            expected_count: row.expected_count as u32,
            received_count: row.received_count as u32,
            status: parse_aggregation_status(&row.status),
            results: serde_json::from_value(row.results).unwrap_or_default(),
            created_at: row.created_at,
            updated_at: row.updated_at,
            completed_at: row.completed_at,
        }
    }
}
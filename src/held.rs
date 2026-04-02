//! Future-dated payment holding and execution.
//!
//! Per EPC004-16 section 4.2.1: when an Originator submits an SCT Inst Instruction
//! with a future Requested Execution Date and Time, the Originator PSP holds the
//! instruction and only sends it on the requested date/time.
//!
//! The Originator must be allowed to cancel held instructions before execution.
//!
//! Provides a `HeldPaymentStorage` trait with two implementations:
//! - `InMemoryHeldStore` — for development and testing (no database required)
//! - `PgHeldStore` — PostgreSQL-backed production store

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

/// A payment initiation held for future execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeldPayment {
    /// Unique ID for this held record
    pub held_id: Uuid,
    /// Original MsgId from the pain.001
    pub original_msg_id: String,
    /// PmtInfId of the held payment info block
    pub pmt_inf_id: String,
    /// The requested execution date/time
    pub execute_at: DateTime<Utc>,
    /// Current status
    pub status: HeldPaymentStatus,
    /// The original XML body (needed to re-run the pipeline at execution time)
    pub original_xml: String,
    /// The validation pain.002 XML returned to the originator at submission
    pub acceptance_pain002_xml: String,
    /// Number of transactions in this payment info block
    pub tx_count: u32,
    /// Total amount in cents
    pub total_amount_cents: i64,
    /// Initiating party name (for queries)
    pub initiating_party: Option<String>,
    /// When the instruction was received
    pub received_at: DateTime<Utc>,
    /// When the status last changed
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HeldPaymentStatus {
    /// Waiting for execution date
    Pending,
    /// Being processed (execution started)
    Executing,
    /// Successfully submitted to clearing
    Executed,
    /// Cancelled by the originator before execution
    Cancelled,
    /// Execution failed
    Failed,
}

impl std::fmt::Display for HeldPaymentStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HeldPaymentStatus::Pending => write!(f, "Pending"),
            HeldPaymentStatus::Executing => write!(f, "Executing"),
            HeldPaymentStatus::Executed => write!(f, "Executed"),
            HeldPaymentStatus::Cancelled => write!(f, "Cancelled"),
            HeldPaymentStatus::Failed => write!(f, "Failed"),
        }
    }
}

pub enum CancelResult {
    Cancelled,
    NotFound,
    NotCancellable(HeldPaymentStatus),
}

// ===========================================================================
// Trait
// ===========================================================================

/// Abstract storage for held (future-dated) payment initiations.
#[async_trait]
pub trait HeldPaymentStorage: Send + Sync {
    /// Store a new held payment.
    async fn store(&self, payment: HeldPayment) -> anyhow::Result<()>;

    /// Find all pending payments whose execution time has arrived.
    async fn find_ready_for_execution(&self) -> anyhow::Result<Vec<HeldPayment>>;

    /// Update the status of a held payment. Returns true if found.
    async fn update_status(
        &self,
        held_id: Uuid,
        new_status: HeldPaymentStatus,
    ) -> anyhow::Result<bool>;

    /// Cancel a held payment by MsgId. Only pending payments can be cancelled.
    async fn cancel_by_msg_id(&self, msg_id: &str) -> anyhow::Result<CancelResult>;

    /// Find a held payment by MsgId.
    async fn find_by_msg_id(&self, msg_id: &str) -> anyhow::Result<Option<HeldPayment>>;
}

// ===========================================================================
// In-memory implementation
// ===========================================================================

/// In-memory store for held payments.
///
/// Held payments are lost on process restart. Suitable for development and testing.
pub struct InMemoryHeldStore {
    payments: tokio::sync::RwLock<Vec<HeldPayment>>,
}

impl InMemoryHeldStore {
    pub fn new() -> Self {
        Self {
            payments: tokio::sync::RwLock::new(Vec::new()),
        }
    }
}

#[async_trait]
impl HeldPaymentStorage for InMemoryHeldStore {
    async fn store(&self, payment: HeldPayment) -> anyhow::Result<()> {
        tracing::info!(
            held_id = %payment.held_id,
            msg_id = %payment.original_msg_id,
            pmt_inf_id = %payment.pmt_inf_id,
            execute_at = %payment.execute_at,
            "Stored future-dated payment (in-memory)"
        );
        self.payments.write().await.push(payment);
        Ok(())
    }

    async fn find_ready_for_execution(&self) -> anyhow::Result<Vec<HeldPayment>> {
        let now = Utc::now();
        let payments = self.payments.read().await;
        Ok(payments
            .iter()
            .filter(|p| p.status == HeldPaymentStatus::Pending && p.execute_at <= now)
            .cloned()
            .collect())
    }

    async fn update_status(
        &self,
        held_id: Uuid,
        new_status: HeldPaymentStatus,
    ) -> anyhow::Result<bool> {
        let mut payments = self.payments.write().await;
        if let Some(p) = payments.iter_mut().find(|p| p.held_id == held_id) {
            p.status = new_status;
            p.updated_at = Utc::now();
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn cancel_by_msg_id(&self, msg_id: &str) -> anyhow::Result<CancelResult> {
        let mut payments = self.payments.write().await;
        let found = payments.iter_mut().find(|p| p.original_msg_id == msg_id);

        Ok(match found {
            None => CancelResult::NotFound,
            Some(p) if p.status == HeldPaymentStatus::Pending => {
                p.status = HeldPaymentStatus::Cancelled;
                p.updated_at = Utc::now();
                tracing::info!(msg_id = msg_id, "Cancelled future-dated payment");
                CancelResult::Cancelled
            }
            Some(p) => CancelResult::NotCancellable(p.status),
        })
    }

    async fn find_by_msg_id(&self, msg_id: &str) -> anyhow::Result<Option<HeldPayment>> {
        let payments = self.payments.read().await;
        Ok(payments
            .iter()
            .find(|p| p.original_msg_id == msg_id)
            .cloned())
    }
}

// ===========================================================================
// PostgreSQL implementation
// ===========================================================================

/// PostgreSQL-backed store for held payments.
pub struct PgHeldStore {
    pool: PgPool,
}

impl PgHeldStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Initialize the database schema.
    pub async fn initialize(&self) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS held_payments (
                held_id              UUID PRIMARY KEY,
                original_msg_id      VARCHAR(35) NOT NULL,
                pmt_inf_id           VARCHAR(35) NOT NULL,
                execute_at           TIMESTAMPTZ NOT NULL,
                status               TEXT NOT NULL DEFAULT 'Pending',
                original_xml         TEXT NOT NULL,
                acceptance_pain002   TEXT NOT NULL,
                tx_count             INTEGER NOT NULL,
                total_amount_cents   BIGINT NOT NULL,
                initiating_party     VARCHAR(140),
                received_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
                updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
            );

            CREATE INDEX IF NOT EXISTS idx_held_status_execute
                ON held_payments(status, execute_at);

            CREATE INDEX IF NOT EXISTS idx_held_msg_id
                ON held_payments(original_msg_id);
            "#,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}

#[async_trait]
impl HeldPaymentStorage for PgHeldStore {
    async fn store(&self, payment: HeldPayment) -> anyhow::Result<()> {
        sqlx::query(
            r#"
            INSERT INTO held_payments
                (held_id, original_msg_id, pmt_inf_id, execute_at, status,
                 original_xml, acceptance_pain002, tx_count, total_amount_cents,
                 initiating_party, received_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(payment.held_id)
        .bind(&payment.original_msg_id)
        .bind(&payment.pmt_inf_id)
        .bind(payment.execute_at)
        .bind(format!("{}", payment.status))
        .bind(&payment.original_xml)
        .bind(&payment.acceptance_pain002_xml)
        .bind(payment.tx_count as i32)
        .bind(payment.total_amount_cents)
        .bind(&payment.initiating_party)
        .bind(payment.received_at)
        .bind(payment.updated_at)
        .execute(&self.pool)
        .await?;

        tracing::info!(
            held_id = %payment.held_id,
            msg_id = %payment.original_msg_id,
            execute_at = %payment.execute_at,
            "Stored future-dated payment (PostgreSQL)"
        );

        Ok(())
    }

    async fn find_ready_for_execution(&self) -> anyhow::Result<Vec<HeldPayment>> {
        let rows = sqlx::query_as::<_, HeldPaymentRow>(
            r#"
            SELECT held_id, original_msg_id, pmt_inf_id, execute_at, status,
                   original_xml, acceptance_pain002, tx_count, total_amount_cents,
                   initiating_party, received_at, updated_at
            FROM held_payments
            WHERE status = 'Pending' AND execute_at <= now()
            ORDER BY execute_at
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.into_iter().map(|r| r.into()).collect())
    }

    async fn update_status(
        &self,
        held_id: Uuid,
        new_status: HeldPaymentStatus,
    ) -> anyhow::Result<bool> {
        let result = sqlx::query(
            r#"
            UPDATE held_payments
            SET status = $1, updated_at = now()
            WHERE held_id = $2
            "#,
        )
        .bind(format!("{}", new_status))
        .bind(held_id)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }

    async fn cancel_by_msg_id(&self, msg_id: &str) -> anyhow::Result<CancelResult> {
        // Check current status first
        let row = sqlx::query_as::<_, HeldPaymentRow>(
            r#"
            SELECT held_id, original_msg_id, pmt_inf_id, execute_at, status,
                   original_xml, acceptance_pain002, tx_count, total_amount_cents,
                   initiating_party, received_at, updated_at
            FROM held_payments
            WHERE original_msg_id = $1
            LIMIT 1
            "#,
        )
        .bind(msg_id)
        .fetch_optional(&self.pool)
        .await?;

        let row = match row {
            None => return Ok(CancelResult::NotFound),
            Some(r) => r,
        };

        let current_status = parse_held_status(&row.status);
        if current_status != HeldPaymentStatus::Pending {
            return Ok(CancelResult::NotCancellable(current_status));
        }

        sqlx::query(
            r#"
            UPDATE held_payments
            SET status = 'Cancelled', updated_at = now()
            WHERE held_id = $1 AND status = 'Pending'
            "#,
        )
        .bind(row.held_id)
        .execute(&self.pool)
        .await?;

        tracing::info!(msg_id = msg_id, "Cancelled future-dated payment (PostgreSQL)");
        Ok(CancelResult::Cancelled)
    }

    async fn find_by_msg_id(&self, msg_id: &str) -> anyhow::Result<Option<HeldPayment>> {
        let row = sqlx::query_as::<_, HeldPaymentRow>(
            r#"
            SELECT held_id, original_msg_id, pmt_inf_id, execute_at, status,
                   original_xml, acceptance_pain002, tx_count, total_amount_cents,
                   initiating_party, received_at, updated_at
            FROM held_payments
            WHERE original_msg_id = $1
            LIMIT 1
            "#,
        )
        .bind(msg_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|r| r.into()))
    }
}

// Internal row type for sqlx mapping
#[derive(sqlx::FromRow)]
struct HeldPaymentRow {
    held_id: Uuid,
    original_msg_id: String,
    pmt_inf_id: String,
    execute_at: DateTime<Utc>,
    status: String,
    original_xml: String,
    acceptance_pain002: String,
    tx_count: i32,
    total_amount_cents: i64,
    initiating_party: Option<String>,
    received_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

fn parse_held_status(s: &str) -> HeldPaymentStatus {
    match s {
        "Pending" => HeldPaymentStatus::Pending,
        "Executing" => HeldPaymentStatus::Executing,
        "Executed" => HeldPaymentStatus::Executed,
        "Cancelled" => HeldPaymentStatus::Cancelled,
        "Failed" => HeldPaymentStatus::Failed,
        _ => HeldPaymentStatus::Failed,
    }
}

impl From<HeldPaymentRow> for HeldPayment {
    fn from(row: HeldPaymentRow) -> Self {
        Self {
            held_id: row.held_id,
            original_msg_id: row.original_msg_id,
            pmt_inf_id: row.pmt_inf_id,
            execute_at: row.execute_at,
            status: parse_held_status(&row.status),
            original_xml: row.original_xml,
            acceptance_pain002_xml: row.acceptance_pain002,
            tx_count: row.tx_count as u32,
            total_amount_cents: row.total_amount_cents,
            initiating_party: row.initiating_party,
            received_at: row.received_at,
            updated_at: row.updated_at,
        }
    }
}
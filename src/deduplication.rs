//! Deduplication service using Redis.
//!
//! Checks MsgId, PmtInfId, and EndToEndId uniqueness against a Redis store.
//! Uses SET NX with TTL for atomic check-and-reserve.

use async_trait::async_trait;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DeduplicationError {
    #[error("Redis error: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("Duplicate detected: {key_type} '{value}' already exists")]
    Duplicate { key_type: String, value: String },
}

/// Trait for deduplication checks.
#[async_trait]
pub trait DeduplicationService: Send + Sync {
    /// Check if a MsgId is unique. Returns error if duplicate.
    async fn check_msg_id(&self, msg_id: &str) -> Result<(), DeduplicationError>;

    /// Check if a PmtInfId is unique. Returns error if duplicate.
    async fn check_pmt_inf_id(&self, pmt_inf_id: &str) -> Result<(), DeduplicationError>;

    /// Check if an EndToEndId + debtor IBAN combination is unique.
    async fn check_end_to_end_id(
        &self,
        end_to_end_id: &str,
        debtor_iban: &str,
    ) -> Result<(), DeduplicationError>;
}

/// Redis-based deduplication service.
pub struct RedisDeduplicationService {
    pool: redis::aio::ConnectionManager,
    /// TTL for deduplication keys. 90 days per ACME Bank MIG / pre-agreed period.
    ttl_seconds: u64,
    /// Key prefix to namespace deduplication entries
    key_prefix: String,
}

impl RedisDeduplicationService {
    pub fn new(pool: redis::aio::ConnectionManager, ttl_days: u64, key_prefix: String) -> Self {
        Self {
            pool,
            ttl_seconds: ttl_days * 24 * 3600,
            key_prefix,
        }
    }

    async fn check_unique(&self, key: &str, key_type: &str, value: &str) -> Result<(), DeduplicationError> {
        let full_key = format!("{}:dedup:{}", self.key_prefix, key);
        let mut conn = self.pool.clone();

        // SET NX with TTL: only sets if key doesn't exist
        let was_set: bool = redis::cmd("SET")
            .arg(&full_key)
            .arg("1")
            .arg("NX")
            .arg("EX")
            .arg(self.ttl_seconds)
            .query_async(&mut conn)
            .await
            .unwrap_or(false);

        if was_set {
            Ok(())
        } else {
            Err(DeduplicationError::Duplicate {
                key_type: key_type.to_string(),
                value: value.to_string(),
            })
        }
    }
}

#[async_trait]
impl DeduplicationService for RedisDeduplicationService {
    async fn check_msg_id(&self, msg_id: &str) -> Result<(), DeduplicationError> {
        self.check_unique(&format!("msgid:{}", msg_id), "MsgId", msg_id)
            .await
    }

    async fn check_pmt_inf_id(&self, pmt_inf_id: &str) -> Result<(), DeduplicationError> {
        self.check_unique(
            &format!("pmtinfid:{}", pmt_inf_id),
            "PmtInfId",
            pmt_inf_id,
        )
        .await
    }

    async fn check_end_to_end_id(
        &self,
        end_to_end_id: &str,
        debtor_iban: &str,
    ) -> Result<(), DeduplicationError> {
        let compound_key = format!("{}:{}", end_to_end_id, debtor_iban);
        self.check_unique(
            &format!("e2eid:{}", compound_key),
            "EndToEndId",
            end_to_end_id,
        )
        .await
    }
}

/// Mock deduplication service for testing — everything is unique.
pub struct MockDeduplicationService;

#[async_trait]
impl DeduplicationService for MockDeduplicationService {
    async fn check_msg_id(&self, _msg_id: &str) -> Result<(), DeduplicationError> {
        Ok(())
    }

    async fn check_pmt_inf_id(&self, _pmt_inf_id: &str) -> Result<(), DeduplicationError> {
        Ok(())
    }

    async fn check_end_to_end_id(
        &self,
        _end_to_end_id: &str,
        _debtor_iban: &str,
    ) -> Result<(), DeduplicationError> {
        Ok(())
    }
}

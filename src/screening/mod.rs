//! AML/Sanctions screening service integration.
//!
//! Provides a trait for screening and a REST-based implementation.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The outcome of a sanctions/AML screening check.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScreeningResult {
    /// Unique screening reference
    pub screening_id: String,
    /// Overall verdict
    pub verdict: ScreeningVerdict,
    /// Hit details if any matches found
    pub hits: Vec<ScreeningHit>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScreeningVerdict {
    /// No matches found — transaction can proceed
    Clear,
    /// Potential match requiring manual review — transaction held
    PotentialMatch,
    /// Confirmed match — transaction must be blocked
    Blocked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScreeningHit {
    pub list_name: String,
    pub matched_name: String,
    pub match_score: f64,
    pub entity_type: String,
}

/// Request sent to the screening service.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScreeningRequest {
    pub transaction_id: String,
    pub debtor_name: String,
    pub debtor_iban: String,
    pub debtor_country: Option<String>,
    pub creditor_name: String,
    pub creditor_iban: String,
    pub creditor_country: Option<String>,
    pub amount_eur: f64,
    pub purpose: Option<String>,
}

#[derive(Debug, Error)]
pub enum ScreeningError {
    #[error("Screening service unavailable: {0}")]
    Unavailable(String),
    #[error("Screening service timeout")]
    Timeout,
    #[error("Screening service error: {0}")]
    ServiceError(String),
}

/// Trait for AML/Sanctions screening.
/// Implementations can be REST-based, gRPC-based, or mock for testing.
#[async_trait]
pub trait ScreeningService: Send + Sync {
    async fn screen(&self, request: &ScreeningRequest) -> Result<ScreeningResult, ScreeningError>;
}

// ===========================================================================
// REST-based implementation
// ===========================================================================

pub struct RestScreeningService {
    client: reqwest::Client,
    base_url: String,
    _timeout: std::time::Duration,
}

impl RestScreeningService {
    pub fn new(base_url: String, timeout_ms: u64) -> Self {
        let timeout = std::time::Duration::from_millis(timeout_ms);
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .expect("Failed to build HTTP client");

        Self {
            client,
            base_url,
            _timeout: timeout,
        }
    }
}

#[async_trait]
impl ScreeningService for RestScreeningService {
    async fn screen(&self, request: &ScreeningRequest) -> Result<ScreeningResult, ScreeningError> {
        let url = format!("{}/api/v1/screen", self.base_url);

        let response = self
            .client
            .post(&url)
            .json(request)
            .send()
            .await
            .map_err(|e| {
                if e.is_timeout() {
                    ScreeningError::Timeout
                } else {
                    ScreeningError::Unavailable(e.to_string())
                }
            })?;

        if !response.status().is_success() {
            return Err(ScreeningError::ServiceError(format!(
                "HTTP {}",
                response.status()
            )));
        }

        let result: ScreeningResult = response
            .json()
            .await
            .map_err(|e| ScreeningError::ServiceError(e.to_string()))?;

        Ok(result)
    }
}

// ===========================================================================
// Mock implementation for testing
// ===========================================================================

pub struct MockScreeningService;

#[async_trait]
impl ScreeningService for MockScreeningService {
    async fn screen(&self, request: &ScreeningRequest) -> Result<ScreeningResult, ScreeningError> {
        Ok(ScreeningResult {
            screening_id: format!("MOCK-{}", request.transaction_id),
            verdict: ScreeningVerdict::Clear,
            hits: Vec::new(),
        })
    }
}

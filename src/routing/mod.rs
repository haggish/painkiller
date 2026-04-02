//! Content-based routing plugin framework.
//!
//! Receives the full parsed PaymentInitiation and decides whether to
//! process internally or forward to an external destination.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;
use thiserror::Error;
use tokio::time::timeout;

use crate::model::PaymentInitiation;

/// The routing decision for a payment initiation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RoutingVerdict {
    /// Process through the internal Kafka pipeline.
    Internal,
    /// Forward to an external destination.
    External {
        destination: String,
        forward_raw_xml: bool,
        metadata: HashMap<String, String>,
    },
}

#[derive(Debug, Error)]
pub enum RoutingError {
    #[error("Routing plugin error: {0}")]
    PluginError(String),
    #[error("Routing plugin timed out")]
    Timeout,
}

/// Trait that routing plugins must implement.
///
/// Plugins receive the full parsed PaymentInitiation and return a verdict.
/// They must be fast — the framework enforces a timeout.
#[async_trait]
pub trait RoutingPlugin: Send + Sync {
    /// Evaluate the payment initiation and decide on routing.
    async fn route(&self, initiation: &PaymentInitiation) -> Result<RoutingVerdict, RoutingError>;

    /// Human-readable name for logging and metrics.
    fn name(&self) -> &str;

    /// Priority. Lower values are evaluated first.
    /// First plugin to return External wins.
    fn priority(&self) -> u32;
}

/// The routing engine that evaluates a chain of plugins.
pub struct RoutingEngine {
    plugins: Vec<Box<dyn RoutingPlugin>>,
    plugin_timeout: Duration,
}

/// The outcome of routing evaluation, with metadata about which plugin triggered.
#[derive(Debug)]
pub struct RoutingOutcome {
    pub verdict: RoutingVerdict,
    pub triggered_by: Option<String>,
    pub evaluation_duration: Duration,
}

impl RoutingEngine {
    pub fn new(mut plugins: Vec<Box<dyn RoutingPlugin>>, plugin_timeout: Duration) -> Self {
        // Sort by priority (lower first)
        plugins.sort_by_key(|p| p.priority());
        Self {
            plugins,
            plugin_timeout,
        }
    }

    /// Evaluate all plugins against the payment initiation.
    /// First plugin to return External wins. If all return Internal, verdict is Internal.
    pub async fn evaluate(&self, initiation: &PaymentInitiation) -> RoutingOutcome {
        let start = std::time::Instant::now();

        for plugin in &self.plugins {
            match timeout(self.plugin_timeout, plugin.route(initiation)).await {
                Ok(Ok(RoutingVerdict::External {
                    destination,
                    forward_raw_xml,
                    metadata,
                })) => {
                    tracing::info!(
                        plugin = plugin.name(),
                        destination = destination.as_str(),
                        "Routing plugin triggered external routing"
                    );
                    return RoutingOutcome {
                        verdict: RoutingVerdict::External {
                            destination,
                            forward_raw_xml,
                            metadata,
                        },
                        triggered_by: Some(plugin.name().to_string()),
                        evaluation_duration: start.elapsed(),
                    };
                }
                Ok(Ok(RoutingVerdict::Internal)) => {
                    // This plugin says internal, continue to next
                    continue;
                }
                Ok(Err(e)) => {
                    tracing::warn!(
                        plugin = plugin.name(),
                        error = %e,
                        "Routing plugin returned error, skipping"
                    );
                    continue;
                }
                Err(_) => {
                    tracing::warn!(
                        plugin = plugin.name(),
                        "Routing plugin timed out, skipping"
                    );
                    continue;
                }
            }
        }

        // All plugins said Internal (or failed/timed out)
        RoutingOutcome {
            verdict: RoutingVerdict::Internal,
            triggered_by: None,
            evaluation_duration: start.elapsed(),
        }
    }
}

// ===========================================================================
// Example plugin: route by creditor agent BIC prefix
// ===========================================================================

pub struct BicPrefixRoutingPlugin {
    pub bic_prefixes: Vec<String>,
    pub destination: String,
    pub plugin_name: String,
    pub plugin_priority: u32,
}

#[async_trait]
impl RoutingPlugin for BicPrefixRoutingPlugin {
    async fn route(&self, initiation: &PaymentInitiation) -> Result<RoutingVerdict, RoutingError> {
        for pmt_inf in &initiation.payment_infos {
            for tx in &pmt_inf.credit_transfers {
                if let Some(ref agent) = tx.creditor_agent {
                    let bic = agent.bicfi.as_str();
                    for prefix in &self.bic_prefixes {
                        if bic.starts_with(prefix.as_str()) {
                            return Ok(RoutingVerdict::External {
                                destination: self.destination.clone(),
                                forward_raw_xml: true,
                                metadata: HashMap::from([
                                    ("trigger_bic".to_string(), bic.to_string()),
                                    ("trigger_prefix".to_string(), prefix.clone()),
                                ]),
                            });
                        }
                    }
                }
            }
        }
        Ok(RoutingVerdict::Internal)
    }

    fn name(&self) -> &str {
        &self.plugin_name
    }

    fn priority(&self) -> u32 {
        self.plugin_priority
    }
}

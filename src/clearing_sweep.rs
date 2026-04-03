//! Background timeout sweep for clearing aggregations.
//!
//! Periodically checks for aggregation groups whose clearing deadline
//! has passed. The deadline for an execution date is:
//!
//!   midnight(execution_date + 1 day) + 25 seconds in bank timezone
//!
//! When found, marks them as TimedOut and builds a partial pain.002
//! with TM01 reason codes for any missing transactions.

use std::sync::Arc;
use std::time::Duration;

use chrono::{NaiveTime, Utc};
use chrono_tz::Tz;

use crate::clearing::{ClearingAggregation, ClearingAggregationStorage};
use crate::clearing_aggregator;
use crate::pain002::Pain002Config;
use crate::persistence::ReportStorage;

/// Configuration for the clearing timeout sweep.
pub struct SweepConfig {
    /// How often to check for timed-out groups.
    pub poll_interval: Duration,
    /// Bank timezone for computing end-of-day deadlines.
    pub bank_timezone: Tz,
    /// Buffer in seconds added after midnight to account for in-flight clearing
    /// results (e.g. a payment executed at 23:59:59 whose result arrives just
    /// after midnight). Default: 25 seconds.
    pub eod_buffer_secs: u32,
}

/// Compute the clearing deadline for a given execution date:
/// midnight at the start of the next day in bank timezone + buffer.
fn clearing_deadline(
    agg: &ClearingAggregation,
    bank_tz: Tz,
    buffer_secs: u32,
) -> chrono::DateTime<Utc> {
    let next_day = agg
        .execution_date
        .succ_opt()
        .unwrap_or(agg.execution_date);
    let midnight = next_day
        .and_time(NaiveTime::from_hms_opt(0, 0, 0).unwrap());
    let deadline_local = midnight
        .and_local_timezone(bank_tz)
        .single()
        .unwrap_or_else(|| midnight.and_local_timezone(bank_tz).latest().unwrap());
    deadline_local.with_timezone(&Utc) + chrono::Duration::seconds(buffer_secs as i64)
}

/// Start the timeout sweep loop. Runs until the process shuts down.
pub async fn run(
    agg_store: Arc<dyn ClearingAggregationStorage>,
    report_store: Arc<dyn ReportStorage>,
    pain002_config: Pain002Config,
    config: SweepConfig,
) {
    tracing::info!(
        interval_secs = config.poll_interval.as_secs(),
        bank_timezone = %config.bank_timezone,
        eod_buffer_secs = config.eod_buffer_secs,
        "Clearing timeout sweep started"
    );

    loop {
        tokio::time::sleep(config.poll_interval).await;

        let now = Utc::now();

        // Fetch all Pending groups; we filter by per-group deadline below
        let pending = match agg_store.find_timed_out(now).await {
            Ok(groups) => groups,
            Err(e) => {
                tracing::error!(error = %e, "Failed to query pending aggregation groups");
                continue;
            }
        };

        let timed_out: Vec<ClearingAggregation> = pending
            .into_iter()
            .filter(|g| now >= clearing_deadline(g, config.bank_timezone, config.eod_buffer_secs))
            .collect();

        if timed_out.is_empty() {
            continue;
        }

        tracing::info!(count = timed_out.len(), "Found timed-out aggregation groups");

        for group in timed_out {
            // Mark as timed out atomically (returns None if already processed)
            let aggregation = match agg_store.mark_timed_out(group.id).await {
                Ok(Some(a)) => a,
                Ok(None) => continue,
                Err(e) => {
                    tracing::error!(error = %e, id = %group.id, "Failed to mark group as timed out");
                    continue;
                }
            };

            let original_xml = match agg_store.get_original_xml(&aggregation.msg_id).await {
                Ok(Some(xml)) => xml,
                Ok(None) => {
                    tracing::error!(
                        msg_id = %aggregation.msg_id,
                        "Original XML not found for timed-out group"
                    );
                    continue;
                }
                Err(e) => {
                    tracing::error!(error = %e, "Failed to retrieve original XML");
                    continue;
                }
            };

            match clearing_aggregator::build_clearing_pain002(
                &aggregation,
                &original_xml,
                &pain002_config,
            ) {
                Ok(report) => {
                    tracing::info!(
                        msg_id = %aggregation.msg_id,
                        execution_date = %aggregation.execution_date,
                        received = aggregation.received_count,
                        expected = aggregation.expected_count,
                        "Built timeout pain.002 for partial results"
                    );
                    if let Err(e) = report_store.store(report).await {
                        tracing::error!(error = %e, "Failed to store timeout pain.002");
                    }
                }
                Err(e) => {
                    tracing::error!(
                        error = %e,
                        msg_id = %aggregation.msg_id,
                        "Failed to build timeout pain.002"
                    );
                }
            }
        }
    }
}
//! Background executor for future-dated held payments.
//!
//! Periodically polls the held payment store for instructions whose
//! Requested Execution Date has arrived, then re-runs them through
//! the pipeline to emit Kafka events.

use std::sync::Arc;
use std::time::Duration;

use crate::api::AppState;
use crate::held::HeldPaymentStatus;

/// Start the background executor loop. Runs until the process shuts down.
///
/// Polls every `poll_interval` for held payments that are ready to execute.
pub async fn run(state: Arc<AppState>, poll_interval: Duration) {
    tracing::info!(
        interval_secs = poll_interval.as_secs(),
        "Held payment executor started"
    );

    loop {
        tokio::time::sleep(poll_interval).await;

        let ready = match state.held_store.find_ready_for_execution().await {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(error = %e, "Failed to query held payments");
                continue;
            }
        };

        if ready.is_empty() {
            continue;
        }

        tracing::info!(count = ready.len(), "Found held payments ready for execution");

        for held in ready {
            if let Err(e) = state
                .held_store
                .update_status(held.held_id, HeldPaymentStatus::Executing)
                .await
            {
                tracing::error!(held_id = %held.held_id, error = %e, "Failed to mark as executing");
                continue;
            }

            tracing::info!(
                held_id = %held.held_id,
                msg_id = %held.original_msg_id,
                "Executing held payment"
            );

            // Re-process through the pipeline — this time the execution date
            // will be current (or past), so it won't be held again.
            match crate::pipeline::process_payment_initiation_xml(
                &held.original_xml,
                &state.config,
                &state.routing_engine,
            )
            .await
            {
                Ok(outcome) => {
                    if outcome.held_for_future_execution {
                        tracing::error!(
                            held_id = %held.held_id,
                            "Re-processed held payment is still future-dated — marking failed"
                        );
                        let _ = state
                            .held_store
                            .update_status(held.held_id, HeldPaymentStatus::Failed)
                            .await;
                        continue;
                    }

                    // Persist the execution report
                    if let Err(e) = state.report_store.store(outcome.status_report.clone()).await {
                        tracing::error!(
                            held_id = %held.held_id,
                            error = %e,
                            "Failed to persist execution report"
                        );
                    }

                    // Seed clearing aggregation for the now-executing payment
                    if !outcome.aggregation_seeds.is_empty() {
                        if let Err(e) = state
                            .agg_store
                            .store_original_xml(
                                &outcome.msg_id,
                                &held.original_xml,
                                outcome.status_report.initiating_party.as_deref(),
                            )
                            .await
                        {
                            tracing::error!(error = %e, "Failed to store original XML for aggregation");
                        }
                        for seed in &outcome.aggregation_seeds {
                            if let Err(e) = state
                                .agg_store
                                .seed_aggregation(
                                    &seed.msg_id,
                                    seed.execution_date,
                                    seed.expected_count,
                                )
                                .await
                            {
                                tracing::error!(error = %e, "Failed to seed aggregation group");
                            }
                        }
                    }

                    tracing::info!(
                        held_id = %held.held_id,
                        msg_id = %outcome.msg_id,
                        accepted = outcome.accepted_tx_count,
                        rejected = outcome.rejected_tx_count,
                        kafka_events = outcome.kafka_events.len(),
                        "Held payment executed successfully"
                    );

                    let _ = state
                        .held_store
                        .update_status(held.held_id, HeldPaymentStatus::Executed)
                        .await;
                }
                Err(e) => {
                    tracing::error!(
                        held_id = %held.held_id,
                        error = %e,
                        "Failed to execute held payment"
                    );
                    let _ = state
                        .held_store
                        .update_status(held.held_id, HeldPaymentStatus::Failed)
                        .await;
                }
            }
        }
    }
}
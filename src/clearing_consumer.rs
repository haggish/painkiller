//! Stage 3 — Kafka consumer for clearing results.
//!
//! Subscribes to the `payment.clearing.results` topic and feeds each
//! `ClearingResultEvent` into the clearing aggregation store. When an
//! aggregation group reaches its expected count, the final pain.002 is
//! built and persisted.

use std::sync::Arc;

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;

use crate::clearing::{ClearingAggregationStorage, RecordOutcome};
use crate::clearing_aggregator;
use crate::kafka::{topics, ClearingResultEvent};
use crate::pain002::Pain002Config;
use crate::persistence::ReportStorage;

/// Start the clearing result consumer loop. Runs until the process shuts down.
pub async fn run(
    agg_store: Arc<dyn ClearingAggregationStorage>,
    report_store: Arc<dyn ReportStorage>,
    pain002_config: Pain002Config,
    kafka_brokers: &str,
    consumer_group: &str,
) {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", kafka_brokers)
        .set("group.id", consumer_group)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Failed to create Kafka consumer for clearing results");

    consumer
        .subscribe(&[topics::CLEARING_RESULTS])
        .expect("Failed to subscribe to clearing results topic");

    tracing::info!(
        brokers = kafka_brokers,
        group = consumer_group,
        topic = topics::CLEARING_RESULTS,
        "Stage 3 clearing consumer started"
    );

    loop {
        match consumer.recv().await {
            Ok(msg) => {
                let payload = match msg.payload_view::<str>() {
                    Some(Ok(s)) => s,
                    _ => {
                        tracing::warn!("Received Kafka message with no payload, skipping");
                        let _ = consumer
                            .commit_message(&msg, rdkafka::consumer::CommitMode::Async);
                        continue;
                    }
                };

                let event: ClearingResultEvent = match serde_json::from_str(payload) {
                    Ok(e) => e,
                    Err(e) => {
                        tracing::error!(error = %e, "Failed to deserialize ClearingResultEvent");
                        let _ = consumer
                            .commit_message(&msg, rdkafka::consumer::CommitMode::Async);
                        continue;
                    }
                };

                match agg_store.record_clearing_result(&event).await {
                    Ok(RecordOutcome::Complete(aggregation)) => {
                        tracing::info!(
                            msg_id = %aggregation.msg_id,
                            execution_date = %aggregation.execution_date,
                            count = aggregation.received_count,
                            "Aggregation complete, building clearing pain.002"
                        );

                        finalize_aggregation(
                            &aggregation,
                            &*agg_store,
                            &*report_store,
                            &pain002_config,
                        )
                        .await;
                    }
                    Ok(RecordOutcome::Pending { received, expected }) => {
                        tracing::debug!(
                            msg_id = %event.original_msg_id,
                            execution_date = %event.requested_execution_date,
                            received,
                            expected,
                            "Clearing result recorded, group incomplete"
                        );
                    }
                    Ok(RecordOutcome::GroupNotFound) => {
                        tracing::warn!(
                            msg_id = %event.original_msg_id,
                            execution_date = %event.requested_execution_date,
                            "No aggregation group found for clearing result"
                        );
                    }
                    Ok(RecordOutcome::Duplicate) => {
                        tracing::debug!(
                            end_to_end_id = %event.end_to_end_id,
                            "Duplicate clearing result, skipping"
                        );
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "Failed to record clearing result");
                        // Do NOT commit — retry on rebalance
                        continue;
                    }
                }

                let _ =
                    consumer.commit_message(&msg, rdkafka::consumer::CommitMode::Async);
            }
            Err(e) => {
                tracing::error!(error = %e, "Kafka consumer error");
            }
        }
    }
}

/// Fetch original XML and build + store the final clearing pain.002.
async fn finalize_aggregation(
    aggregation: &crate::clearing::ClearingAggregation,
    agg_store: &dyn ClearingAggregationStorage,
    report_store: &dyn ReportStorage,
    pain002_config: &Pain002Config,
) {
    let original_xml = match agg_store.get_original_xml(&aggregation.msg_id).await {
        Ok(Some(xml)) => xml,
        Ok(None) => {
            tracing::error!(
                msg_id = %aggregation.msg_id,
                "Original XML not found for completed aggregation"
            );
            return;
        }
        Err(e) => {
            tracing::error!(error = %e, "Failed to retrieve original XML");
            return;
        }
    };

    match clearing_aggregator::build_clearing_pain002(aggregation, &original_xml, pain002_config) {
        Ok(report) => {
            tracing::info!(
                msg_id = %aggregation.msg_id,
                execution_date = %aggregation.execution_date,
                report_type = %report.report_type,
                "Built clearing pain.002"
            );
            if let Err(e) = report_store.store(report).await {
                tracing::error!(error = %e, "Failed to store clearing pain.002");
            }
        }
        Err(e) => {
            tracing::error!(
                error = %e,
                msg_id = %aggregation.msg_id,
                "Failed to build clearing pain.002"
            );
        }
    }
}
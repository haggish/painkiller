//! HTTP API layer for accepting pain.001.001.09 payment initiations.
//!
//! Exposes a POST endpoint that accepts XML in the request body,
//! runs it through the Stage 1 pipeline, and returns the pain.002 response.
//! Supports future-dated instructions (held for later execution) and
//! cancellation of held payments per EPC004-16 §4.2.1.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::Router;
use chrono::Utc;
use tower::ServiceBuilder;
use tower_http::compression::CompressionLayer;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::trace::TraceLayer;
use uuid::Uuid;

use crate::clearing::ClearingAggregationStorage;
use crate::held::{CancelResult, HeldPayment, HeldPaymentStatus, HeldPaymentStorage};
use crate::persistence::ReportStorage;
use crate::pipeline::PipelineConfig;
use crate::routing::RoutingEngine;

/// Shared application state, wrapped in Arc for cheap cloning across handlers.
pub struct AppState {
    pub config: PipelineConfig,
    pub routing_engine: RoutingEngine,
    pub held_store: Box<dyn HeldPaymentStorage>,
    pub report_store: Box<dyn ReportStorage>,
    pub agg_store: Arc<dyn ClearingAggregationStorage>,
}

/// Build the axum Router with all middleware and routes.
pub fn router(state: Arc<AppState>) -> Router {
    // 50 MB body limit — a 100K-transaction pain.001 is ~30 MB
    let body_limit = 50 * 1024 * 1024;

    let middleware = ServiceBuilder::new()
        .layer(TraceLayer::new_for_http())
        .layer(RequestBodyLimitLayer::new(body_limit))
        .layer(CompressionLayer::new());

    Router::new()
        .route("/api/v1/payment-initiation", post(submit_payment_initiation))
        .route(
            "/api/v1/payment-initiation/{msg_id}",
            delete(cancel_payment_initiation).get(get_payment_status),
        )
        .route(
            "/api/v1/payment-initiation/{msg_id}/reports",
            get(get_payment_reports),
        )
        .route("/health", get(health))
        .layer(middleware)
        .with_state(state)
}

/// POST /api/v1/payment-initiation
///
/// Accepts a pain.001.001.09 XML document in the request body.
/// Returns the pain.002.001.10 XML response.
///
/// - Immediate execution: 200 with pain.002 XML
/// - Future-dated (held): 202 Accepted with pain.002 XML acknowledging receipt
/// - Validation rejection: 200 with pain.002 XML containing rejection details
/// - Malformed XML / parse failure: 400
async fn submit_payment_initiation(
    State(state): State<Arc<AppState>>,
    body: Bytes,
) -> Response {
    let xml = match std::str::from_utf8(&body) {
        Ok(s) => s,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                "Request body is not valid UTF-8",
            )
                .into_response();
        }
    };

    if xml.is_empty() {
        return (StatusCode::BAD_REQUEST, "Empty request body").into_response();
    }

    let xml_owned = xml.to_string();

    let outcome = crate::pipeline::process_payment_initiation_xml(
        xml,
        &state.config,
        &state.routing_engine,
    )
    .await;

    match outcome {
        Ok(outcome) => {
            // Persist the pain.002 report
            if let Err(e) = state.report_store.store(outcome.status_report.clone()).await {
                tracing::error!(error = %e, "Failed to persist pain.002 report");
            }

            // Seed clearing aggregation for internally-routed, immediate payments
            if !outcome.routed_externally
                && !outcome.held_for_future_execution
                && !outcome.aggregation_seeds.is_empty()
            {
                if let Err(e) = state
                    .agg_store
                    .store_original_xml(
                        &outcome.msg_id,
                        &xml_owned,
                        outcome.status_report.initiating_party.as_deref(),
                    )
                    .await
                {
                    tracing::error!(error = %e, "Failed to store original XML for aggregation");
                }
                for seed in &outcome.aggregation_seeds {
                    if let Err(e) = state
                        .agg_store
                        .seed_aggregation(&seed.msg_id, seed.execution_date, seed.expected_count)
                        .await
                    {
                        tracing::error!(error = %e, "Failed to seed aggregation group");
                    }
                }
            }

            if outcome.held_for_future_execution {
                let execute_at = outcome.execute_at.unwrap();

                let held = HeldPayment {
                    held_id: Uuid::new_v4(),
                    original_msg_id: outcome.msg_id.clone(),
                    pmt_inf_id: outcome.msg_id.clone(),
                    execute_at,
                    status: HeldPaymentStatus::Pending,
                    original_xml: xml_owned,
                    acceptance_pain002_xml: outcome.pain002_xml.clone(),
                    tx_count: outcome.accepted_tx_count as u32,
                    total_amount_cents: 0,
                    initiating_party: outcome
                        .status_report
                        .initiating_party
                        .clone(),
                    received_at: Utc::now(),
                    updated_at: Utc::now(),
                };

                if let Err(e) = state.held_store.store(held).await {
                    tracing::error!(error = %e, "Failed to persist held payment");
                }

                tracing::info!(
                    msg_id = %outcome.msg_id,
                    execute_at = %execute_at,
                    accepted = outcome.accepted_tx_count,
                    rejected = outcome.rejected_tx_count,
                    "Payment initiation accepted for future execution"
                );

                let mut response = (
                    StatusCode::ACCEPTED,
                    [(header::CONTENT_TYPE, "application/xml")],
                    outcome.pain002_xml,
                )
                    .into_response();
                if let Ok(val) = header::HeaderValue::from_str(&execute_at.to_rfc3339()) {
                    response.headers_mut().insert("x-execution-date", val);
                }
                response
            } else {
                tracing::info!(
                    msg_id = %outcome.msg_id,
                    accepted = outcome.accepted_tx_count,
                    rejected = outcome.rejected_tx_count,
                    "Payment initiation processed"
                );

                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/xml")],
                    outcome.pain002_xml,
                )
                    .into_response()
            }
        }
        Err(e) => {
            tracing::error!(error = %e, "Failed to process payment initiation");
            (
                StatusCode::BAD_REQUEST,
                format!("Failed to process payment initiation: {e}"),
            )
                .into_response()
        }
    }
}

/// DELETE /api/v1/payment-initiation/{msg_id}
///
/// Cancel a future-dated payment initiation before its execution date.
/// Per EPC004-16 §4.2.1: the Originator PSP shall allow the Originator
/// to cancel the SCT Inst Instruction prior to the Requested Execution Date.
async fn cancel_payment_initiation(
    State(state): State<Arc<AppState>>,
    Path(msg_id): Path<String>,
) -> Response {
    match state.held_store.cancel_by_msg_id(&msg_id).await {
        Ok(CancelResult::Cancelled) => {
            tracing::info!(msg_id = %msg_id, "Payment initiation cancelled");
            (StatusCode::OK, "Payment initiation cancelled").into_response()
        }
        Ok(CancelResult::NotFound) => {
            (StatusCode::NOT_FOUND, "Payment initiation not found").into_response()
        }
        Ok(CancelResult::NotCancellable(status)) => {
            let msg = format!(
                "Payment initiation cannot be cancelled (status: {})",
                status
            );
            (StatusCode::CONFLICT, msg).into_response()
        }
        Err(e) => {
            tracing::error!(error = %e, "Failed to cancel payment initiation");
            (StatusCode::INTERNAL_SERVER_ERROR, "Internal error").into_response()
        }
    }
}

/// GET /api/v1/payment-initiation/{msg_id}
///
/// Query the status of a payment initiation (primarily for held payments).
async fn get_payment_status(
    State(state): State<Arc<AppState>>,
    Path(msg_id): Path<String>,
) -> Response {
    match state.held_store.find_by_msg_id(&msg_id).await {
        Ok(Some(held)) => {
            let body = serde_json::json!({
                "msg_id": held.original_msg_id,
                "status": format!("{}", held.status),
                "execute_at": held.execute_at.to_rfc3339(),
                "tx_count": held.tx_count,
                "received_at": held.received_at.to_rfc3339(),
                "updated_at": held.updated_at.to_rfc3339(),
            });
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                body.to_string(),
            )
                .into_response()
        }
        Ok(None) => (StatusCode::NOT_FOUND, "Payment initiation not found").into_response(),
        Err(e) => {
            tracing::error!(error = %e, "Failed to query payment status");
            (StatusCode::INTERNAL_SERVER_ERROR, "Internal error").into_response()
        }
    }
}

/// GET /api/v1/payment-initiation/{msg_id}/reports
///
/// Retrieve all pain.002 reports for a given original MsgId.
/// Returns reports ordered by creation time (oldest first).
/// Multiple reports exist when a payment goes through several stages
/// (e.g., initial validation, then clearing confirmation or timeout).
async fn get_payment_reports(
    State(state): State<Arc<AppState>>,
    Path(msg_id): Path<String>,
) -> Response {
    let reports = match state.report_store.find_by_original_msg_id(&msg_id).await {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(error = %e, "Failed to query reports");
            return (StatusCode::INTERNAL_SERVER_ERROR, "Internal error").into_response();
        }
    };

    if reports.is_empty() {
        return (StatusCode::NOT_FOUND, "No reports found for this MsgId").into_response();
    }

    let body: Vec<serde_json::Value> = reports
        .iter()
        .map(|r| {
            serde_json::json!({
                "report_id": r.report_id.to_string(),
                "report_msg_id": r.report_msg_id,
                "report_type": format!("{}", r.report_type),
                "processing_source": format!("{}", r.processing_source),
                "report_date": r.report_date.to_string(),
                "created_at": r.created_at.to_rfc3339(),
                "report_xml": r.report_xml,
            })
        })
        .collect();

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::to_string(&body).unwrap_or_default(),
    )
        .into_response()
}

/// GET /health — basic liveness probe.
async fn health() -> &'static str {
    "ok"
}
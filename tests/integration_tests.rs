//! Integration tests for the SCT Inst payment processor.

use std::path::PathBuf;
use std::time::Duration;

use sct_inst_processor::model::parser;
use sct_inst_processor::pipeline::{self, PipelineConfig};
use sct_inst_processor::routing::RoutingEngine;
use sct_inst_processor::validation::rules;

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

fn default_config() -> PipelineConfig {
    PipelineConfig {
        own_bic: "NDEAFIHH".to_string(),
        own_name: "ACME Bank".to_string(),
        max_transactions: 100_000,
    }
}

fn empty_routing_engine() -> RoutingEngine {
    RoutingEngine::new(Vec::new(), Duration::from_millis(50))
}

// ===========================================================================
// Parser tests
// ===========================================================================

#[test]
fn test_parse_valid_sct_inst() {
    let path = fixture_path("valid_sct_inst.xml");
    let initiation = parser::parse_file(&path).expect("Failed to parse valid SCT Inst");

    assert_eq!(initiation.group_header.msg_id.as_str(), "MSG-2026-04-01-001");
    assert_eq!(initiation.group_header.nb_of_txs, 3);
    assert_eq!(initiation.group_header.ctrl_sum, 135050); // 1350.50 EUR in cents

    assert_eq!(initiation.payment_infos.len(), 1);
    let pi = &initiation.payment_infos[0];
    assert_eq!(pi.pmt_inf_id.as_str(), "PMT-2026-04-01-001");
    assert_eq!(pi.credit_transfers.len(), 3);

    let tx1 = &pi.credit_transfers[0];
    assert_eq!(tx1.end_to_end_id.as_str(), "E2E-2026-04-01-001");
    assert_eq!(tx1.amount_cents, 50000); // 500.00 EUR
    assert_eq!(
        tx1.creditor.name.as_ref().unwrap().as_str(),
        "Supplier Alpha Oy"
    );

    let tx2 = &pi.credit_transfers[1];
    assert_eq!(tx2.amount_cents, 35050); // 350.50 EUR

    let tx3 = &pi.credit_transfers[2];
    assert_eq!(tx3.amount_cents, 50000); // 500.00 EUR
}

#[test]
fn test_parse_preserves_debtor_info() {
    let path = fixture_path("valid_sct_inst.xml");
    let initiation = parser::parse_file(&path).unwrap();
    let pi = &initiation.payment_infos[0];

    assert_eq!(pi.debtor.name.as_ref().unwrap().as_str(), "ACME Corporation Oy");
    assert_eq!(
        pi.debtor_account.iban.as_ref().unwrap().as_str(),
        "FI2112345600000785"
    );
    assert_eq!(
        pi.debtor_agent.bicfi.as_ref().unwrap().as_str(),
        "NDEAFIHH"
    );
}

#[test]
fn test_parse_creditor_agent_bic() {
    let path = fixture_path("valid_sct_inst.xml");
    let initiation = parser::parse_file(&path).unwrap();
    let pi = &initiation.payment_infos[0];

    assert_eq!(
        pi.credit_transfers[0]
            .creditor_agent
            .as_ref()
            .unwrap()
            .bicfi
            .as_str(),
        "OLOYFIHH"
    );
    assert_eq!(
        pi.credit_transfers[1]
            .creditor_agent
            .as_ref()
            .unwrap()
            .bicfi
            .as_str(),
        "COBADEFF"
    );
}

// ===========================================================================
// Validation tests
// ===========================================================================

#[test]
fn test_validate_valid_sct_inst_passes() {
    let path = fixture_path("valid_sct_inst.xml");
    let initiation = parser::parse_file(&path).unwrap();
    let result = rules::validate(&initiation);

    assert!(!result.message_rejected, "Valid message should not be rejected");
    assert!(
        !result.has_errors(),
        "Valid message should have no errors, got: {:?}",
        result.errors
    );
}

#[test]
fn test_validate_group_level_reject_nb_of_txs_mismatch() {
    let path = fixture_path("group_level_reject.xml");
    let initiation = parser::parse_file(&path).unwrap();
    let result = rules::validate(&initiation);

    assert!(result.message_rejected, "Should reject at group level");
    assert!(
        result.errors.iter().any(|e| e.reason_code.as_str() == "FF01"
            && e.description.contains("NbOfTxs mismatch")),
        "Should have NbOfTxs mismatch error, got: {:?}",
        result.errors
    );
}

#[test]
fn test_validate_mixed_errors_partial_reject() {
    let path = fixture_path("invalid_mixed_errors.xml");
    let initiation = parser::parse_file(&path).unwrap();
    let result = rules::validate(&initiation);

    // Message should NOT be rejected at group level
    assert!(!result.message_rejected, "Should not reject at group level");

    // Transaction 0 should be valid
    assert!(
        !result.is_tx_rejected(0, 0),
        "Transaction 0 should be accepted"
    );

    // Transaction 1 should be rejected (missing creditor name + invalid IBAN)
    assert!(
        result.is_tx_rejected(0, 1),
        "Transaction 1 should be rejected"
    );

    // Transaction 2 should be rejected (EndToEndId starts with /, invalid BIC)
    assert!(
        result.is_tx_rejected(0, 2),
        "Transaction 2 should be rejected"
    );
}

// ===========================================================================
// Pain.002 generation tests
// ===========================================================================

#[test]
fn test_pain002_group_reject_contains_rjct() {
    let path = fixture_path("group_level_reject.xml");
    let initiation = parser::parse_file(&path).unwrap();
    let result = rules::validate(&initiation);

    let config = sct_inst_processor::pain002::Pain002Config {
        own_bic: "NDEAFIHH".to_string(),
        own_name: "ACME Bank".to_string(),
    };
    let xml = sct_inst_processor::pain002::build_validation_pain002(&initiation, &result, &config);

    assert!(xml.contains("<GrpSts>RJCT</GrpSts>"), "Should contain group RJCT");
    assert!(xml.contains("<Cd>FF01</Cd>"), "Should contain FF01 reason code");
    assert!(xml.contains("pain.001.001.09"), "Should reference original message type");
    assert!(
        xml.contains(&initiation.group_header.msg_id.to_string()),
        "Should reference original MsgId"
    );
}

#[test]
fn test_pain002_mixed_errors_contains_per_tx_status() {
    let path = fixture_path("invalid_mixed_errors.xml");
    let initiation = parser::parse_file(&path).unwrap();
    let result = rules::validate(&initiation);

    let config = sct_inst_processor::pain002::Pain002Config {
        own_bic: "NDEAFIHH".to_string(),
        own_name: "ACME Bank".to_string(),
    };
    let xml = sct_inst_processor::pain002::build_validation_pain002(&initiation, &result, &config);

    // Should NOT have group-level reject
    assert!(!xml.contains("<GrpSts>RJCT</GrpSts>"), "Should not have group RJCT");

    // Should have per-transaction status
    assert!(xml.contains("<TxSts>RJCT</TxSts>"), "Should contain transaction RJCT");
    assert!(xml.contains("<DtldSts>ACCP</DtldSts>"), "Should contain accepted count");
    assert!(xml.contains("<DtldSts>RJCT</DtldSts>"), "Should contain rejected count");
}

// ===========================================================================
// Kafka event generation tests
// ===========================================================================

#[test]
fn test_kafka_events_only_for_valid_transactions() {
    let path = fixture_path("invalid_mixed_errors.xml");
    let initiation = parser::parse_file(&path).unwrap();
    let result = rules::validate(&initiation);

    let events = sct_inst_processor::kafka::build_payment_events(&initiation, &result);

    // Only transaction 0 is valid
    assert_eq!(events.len(), 1, "Should emit 1 event for 1 valid transaction");
    assert_eq!(events[0].1.end_to_end_id.as_str(), "E2E-ERR-001");
    assert_eq!(events[0].1.amount_cents, 10000);
    assert_eq!(events[0].1.currency.as_str(), "EUR");
}

#[test]
fn test_kafka_events_all_valid() {
    let path = fixture_path("valid_sct_inst.xml");
    let initiation = parser::parse_file(&path).unwrap();
    let result = rules::validate(&initiation);

    let events = sct_inst_processor::kafka::build_payment_events(&initiation, &result);

    assert_eq!(events.len(), 3, "Should emit 3 events for 3 valid transactions");

    // All partitioned by same PmtInfId
    assert!(events.iter().all(|(key, _)| key == "PMT-2026-04-01-001"));

    // Verify debtor info propagated from PmtInf level
    for (_, event) in &events {
        assert_eq!(event.debtor_name.as_str(), "ACME Corporation Oy");
        assert_eq!(event.debtor_iban.as_str(), "FI2112345600000785");
    }
}

// ===========================================================================
// Pipeline integration tests
// ===========================================================================

#[tokio::test]
async fn test_pipeline_valid_message() {
    let path = fixture_path("valid_sct_inst.xml");
    let config = default_config();
    let routing = empty_routing_engine();

    let outcome = pipeline::process_payment_initiation(&path, &config, &routing)
        .await
        .expect("Pipeline should succeed");

    assert_eq!(outcome.msg_id, "MSG-2026-04-01-001");
    assert!(!outcome.routed_externally);
    assert_eq!(outcome.accepted_tx_count, 3);
    assert_eq!(outcome.rejected_tx_count, 0);
    assert_eq!(outcome.kafka_events.len(), 3);
    assert!(!outcome.pain002_xml.is_empty());
}

#[tokio::test]
async fn test_pipeline_group_reject() {
    let path = fixture_path("group_level_reject.xml");
    let config = default_config();
    let routing = empty_routing_engine();

    let outcome = pipeline::process_payment_initiation(&path, &config, &routing)
        .await
        .expect("Pipeline should succeed even for rejected messages");

    assert_eq!(outcome.accepted_tx_count, 0);
    assert_eq!(outcome.rejected_tx_count, 1);
    assert!(outcome.kafka_events.is_empty());
    assert!(outcome.pain002_xml.contains("<GrpSts>RJCT</GrpSts>"));
}

#[tokio::test]
async fn test_pipeline_mixed_errors() {
    let path = fixture_path("invalid_mixed_errors.xml");
    let config = default_config();
    let routing = empty_routing_engine();

    let outcome = pipeline::process_payment_initiation(&path, &config, &routing)
        .await
        .expect("Pipeline should succeed");

    assert_eq!(outcome.accepted_tx_count, 1);
    assert_eq!(outcome.rejected_tx_count, 2);
    assert_eq!(outcome.kafka_events.len(), 1);
}

#[tokio::test]
async fn test_pipeline_routing_external() {
    let path = fixture_path("valid_sct_inst.xml");
    let config = default_config();

    // Configure a routing plugin that matches OLOYFIHH (first tx's creditor agent)
    let plugins: Vec<Box<dyn sct_inst_processor::routing::RoutingPlugin>> = vec![Box::new(
        sct_inst_processor::routing::BicPrefixRoutingPlugin {
            bic_prefixes: vec!["OLOY".to_string()],
            destination: "test_external".to_string(),
            plugin_name: "test_router".to_string(),
            plugin_priority: 100,
        },
    )];
    let routing = RoutingEngine::new(plugins, Duration::from_millis(50));

    let outcome = pipeline::process_payment_initiation(&path, &config, &routing)
        .await
        .expect("Pipeline should succeed");

    assert!(outcome.routed_externally);
    assert_eq!(outcome.external_destination.as_deref(), Some("test_external"));
    assert!(outcome.kafka_events.is_empty(), "External routing should not emit Kafka events");
}

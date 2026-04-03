# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Is

A Rust SEPA Instant Credit Transfer (SCT Inst) payment processor compliant with EPC121-16 (2025 v1.0). Processes pain.001.001.09 XML into validated Kafka events + pain.002.001.10 responses.

## Build & Test Commands

```bash
cargo build --release
cargo test                                    # all tests
cargo test -- --nocapture                     # with stdout
cargo test test_validate_valid_sct_inst_passes  # single test by name
cargo run --release -- path/to/pain001.xml    # process a file
```

Note: `rdkafka` uses `cmake-build` feature, so CMake must be installed for builds.

## Environment Variables

- `OWN_BIC` (default: `NDEAFIHH`) — this PSP's BIC
- `OWN_NAME` (default: `ACME Bank`) — this PSP's name
- `MAX_TRANSACTIONS` (default: `100000`) — cap per payment initiation
- `KAFKA_BROKERS` (default: `localhost:9092`) — Kafka bootstrap servers for Stage 3 consumer
- `BANK_TIMEZONE` (default: `Europe/Helsinki`) — IANA timezone for computing clearing deadlines (end-of-day)
- `CLEARING_EOD_BUFFER_SECS` (default: `25`) — buffer in seconds added after midnight on the execution date before the timeout sweep fires; accounts for clearing results arriving just after end-of-day
- `RUST_LOG` — tracing filter (e.g. `sct_inst_processor=debug`)

## Architecture

Three-stage pipeline:

**Stage 1 (pipeline.rs):** Parse XML -> EPC validate -> Route -> Build Kafka events -> Build pain.002
- Full in-memory parse (no streaming). ~300 bytes/tx, 100K txns ~ 30 MB.
- Nothing reaches Kafka until the entire PmtInf block passes validation.
- Routing is pluggable via `RoutingPlugin` trait — determines internal vs external processing.
- Seeds clearing aggregation groups (one per requested execution date) for Stage 3 tracking.

**Stage 2 (processing.rs):** Kafka consumer -> Dedup (Redis) -> Balance reservation (Redis) -> AML screening (REST) -> Emit to clearing
- Trait-based: `DeduplicationService`, `BalanceService`, `ScreeningService` — all have mock implementations for testing.

**Stage 3 (clearing.rs, clearing_aggregator.rs, clearing_consumer.rs, clearing_sweep.rs):**
- `clearing_consumer.rs` — Kafka consumer on `payment.clearing.results` topic
- `clearing.rs` — `ClearingAggregationStorage` trait + InMemory/Pg implementations; tracks `(msg_id, execution_date)` groups with expected/received counts; stores original pain.001 XML for re-parsing
- `clearing_aggregator.rs` — Pure business logic: classifies results (all-accepted/all-rejected/mixed/timeout), builds final pain.002 via `build_clearing_result_pain002`; a single aggregation group may span multiple PmtInf blocks sharing the same execution date
- `clearing_sweep.rs` — Background task that checks for Pending groups whose clearing deadline has passed (midnight after execution date + buffer, in bank timezone), marks them TimedOut, builds partial pain.002 with TM01 for missing transactions
- Count-based completion: aggregation completes when `received_count == expected_count`
- Clearing deadline: `midnight(execution_date + 1 day, BANK_TIMEZONE) + CLEARING_EOD_BUFFER_SECS`

## Key Module Relationships

- `model/parser.rs` — Parses pain.001.001.09 XML (quick-xml) into `model::PaymentInitiation`
- `validation/rules.rs` — Validates a `PaymentInitiation` against EPC business rules, produces `ValidationResult`
- `validation/result.rs` — `ValidationResult` tracks errors at message, payment-info, and transaction level; `reason_codes` module has all EPC121-16 codes
- `kafka/mod.rs` — Builds `PaymentEvent` structs from valid transactions (consulting `ValidationResult` to skip rejected ones); `ClearingResultEvent` includes `requested_execution_date` for aggregation grouping
- `pain002/mod.rs` — Builds pain.002.001.10 XML from initiation + validation result; `build_clearing_result_pain002` handles clearing outcomes across multiple PmtInf blocks
- `routing/mod.rs` — `RoutingEngine` runs a chain of `RoutingPlugin` impls with timeout; `BicPrefixRoutingPlugin` is the built-in router
- `pipeline.rs` — Orchestrates Stage 1: parse -> validate -> route -> kafka events -> pain.002; produces `AggregationSeed`s (keyed by execution date) for Stage 3
- `clearing.rs` — `ClearingAggregationStorage` trait with InMemory + PostgreSQL implementations
- `clearing_aggregator.rs` — Business logic for building clearing pain.002 from aggregated results
- `clearing_consumer.rs` — Kafka consumer loop for `payment.clearing.results`
- `clearing_sweep.rs` — Background timeout sweep for incomplete aggregations using end-of-day deadline

## Domain Conventions

- Monetary amounts stored as `i64` cents (e.g., `50000` = 500.00 EUR). No floating point for money.
- Strings use `CompactString` from `compact_str` crate for memory efficiency.
- EPC reason codes (AC01, FF01, AM02, etc.) are string constants in `validation::result::reason_codes`.
- Validation errors are scoped: message-level (`message_rejected`), payment-info-level, or transaction-level. Group-level rejection short-circuits the entire message.
- Clearing aggregation is keyed by `(msg_id, requested_execution_date)`, not by PmtInfId. All valid transactions sharing the same execution date within a message are grouped together, producing one clearing pain.002 per execution date.

## Test Fixtures

XML fixtures in `tests/fixtures/`:
- `valid_sct_inst.xml` — 3 valid transactions
- `invalid_mixed_errors.xml` — 1 valid + 2 invalid (partial reject)
- `group_level_reject.xml` — NbOfTxs mismatch (full reject)

Integration tests in `tests/integration_tests.rs` cover parsing, validation, pain.002 generation, Kafka events, and full pipeline flow.
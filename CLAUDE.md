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
- `RUST_LOG` — tracing filter (e.g. `sct_inst_processor=debug`)

## Architecture

Three-stage pipeline, currently Stage 1 is fully implemented:

**Stage 1 (pipeline.rs):** Parse XML -> EPC validate -> Route -> Build Kafka events -> Build pain.002
- Full in-memory parse (no streaming). ~300 bytes/tx, 100K txns ~ 30 MB.
- Nothing reaches Kafka until the entire PmtInf block passes validation.
- Routing is pluggable via `RoutingPlugin` trait — determines internal vs external processing.

**Stage 2 (processing.rs):** Kafka consumer -> Dedup (Redis) -> Balance reservation (Redis) -> AML screening (REST) -> Emit to clearing
- Trait-based: `DeduplicationService`, `BalanceService`, `ScreeningService` — all have mock implementations for testing.

**Stage 3 (persistence.rs):** Aggregate clearing verdicts -> Final pain.002 -> Store in PostgreSQL

## Key Module Relationships

- `model/parser.rs` — Parses pain.001.001.09 XML (quick-xml) into `model::PaymentInitiation`
- `validation/rules.rs` — Validates a `PaymentInitiation` against EPC business rules, produces `ValidationResult`
- `validation/result.rs` — `ValidationResult` tracks errors at message, payment-info, and transaction level; `reason_codes` module has all EPC121-16 codes
- `kafka/mod.rs` — Builds `PaymentEvent` structs from valid transactions (consulting `ValidationResult` to skip rejected ones)
- `pain002/mod.rs` — Builds pain.002.001.10 XML from initiation + validation result
- `routing/mod.rs` — `RoutingEngine` runs a chain of `RoutingPlugin` impls with timeout; `BicPrefixRoutingPlugin` is the built-in router
- `pipeline.rs` — Orchestrates Stage 1: parse -> validate -> route -> kafka events -> pain.002

## Domain Conventions

- Monetary amounts stored as `i64` cents (e.g., `50000` = 500.00 EUR). No floating point for money.
- Strings use `CompactString` from `compact_str` crate for memory efficiency.
- EPC reason codes (AC01, FF01, AM02, etc.) are string constants in `validation::result::reason_codes`.
- Validation errors are scoped: message-level (`message_rejected`), payment-info-level, or transaction-level. Group-level rejection short-circuits the entire message.

## Test Fixtures

XML fixtures in `tests/fixtures/`:
- `valid_sct_inst.xml` — 3 valid transactions
- `invalid_mixed_errors.xml` — 1 valid + 2 invalid (partial reject)
- `group_level_reject.xml` — NbOfTxs mismatch (full reject)

Integration tests in `tests/integration_tests.rs` cover parsing, validation, pain.002 generation, Kafka events, and full pipeline flow.

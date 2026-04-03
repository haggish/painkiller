//! SCT Inst Payment Initiation Processor
//!
//! A Rust implementation of a SEPA Instant Credit Transfer payment initiation
//! processing system, compliant with EPC121-16 (2025 Version 1.0).
//!
//! # Architecture
//!
//! The system processes pain.001.001.09 XML files through a pipeline:
//!
//! 1. **Parse** — Full XML parse into memory (~30-50 MB for 100K transactions)
//! 2. **Validate** — EPC business rules, producing structured validation results
//! 3. **Route** — Pluggable content-based routing (internal vs external)
//! 4. **Emit** — Valid transactions emitted as Kafka events
//! 5. **Report** — pain.002.001.10 XML generated and persisted to PostgreSQL
//!
//! # Key Design Decisions
//!
//! - **No stream parsing**: The full payment initiation is held in memory.
//!   Rust's memory efficiency (~300 bytes/transaction) makes this feasible
//!   for files up to 100,000 transactions (~30 MB).
//!
//! - **Validate before emit**: No transaction reaches Kafka until the entire
//!   PmtInf block has been validated. This eliminates retroactive invalidation.
//!
//! - **Pluggable routing**: Content-based routing decisions are made by a
//!   chain of plugins that inspect the full parsed structure.
//!
//! - **EPC-first validation**: Business rules from EPC121-16 are the primary
//!   validation layer. Bank-specific rules can be added as additional plugins.

pub mod api;
pub mod clearing;
pub mod clearing_aggregator;
pub mod clearing_consumer;
pub mod clearing_sweep;
pub mod deduplication;
pub mod held;
pub mod held_executor;
pub mod kafka;
pub mod model;
pub mod pain002;
pub mod persistence;
pub mod pipeline;
pub mod processing;
pub mod routing;
pub mod screening;
pub mod validation;

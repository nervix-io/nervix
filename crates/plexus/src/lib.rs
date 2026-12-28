//! The Plexus language: source text in, Models out.
//!
//! Layer: language, which is an edge dependency only. The language crate itself, the formatter, the
//! client tools and the session adapter may name the parser; every other layer consumes Models.
//!
//! - **Owns.** The lexer, the composed statement grammar, the completion expectations derived from
//!   it, diagnostics with source spans, and the lowering of parsed source into Models.
//! - **Depends on.** The vocabulary.
//! - **Must not know.** The registry, the runtime, the control plane or any engine. Parsing
//!   produces a Model and stops.
//!
#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

pub mod backup;
#[cfg(test)]
mod canonical_round_trip_tests;
mod change_state;
pub mod client;
#[cfg(feature = "client")]
pub mod client_statement;
pub mod cluster_parameters;
pub mod codec;
#[cfg(test)]
mod conformance_support;
pub mod continuation_secret;
pub mod correlator;
pub mod create_resource;
pub mod deduplicator;
pub mod describe_client;
pub mod describe_cluster;
pub mod describe_correlator;
pub mod describe_deduplicator;
pub mod describe_domain;
pub mod describe_emitter;
pub mod describe_endpoint;
pub mod describe_inferencer;
pub mod describe_ingestor;
pub mod describe_junction;
pub mod describe_license;
pub mod describe_lookup;
pub mod describe_parametrizer;
pub mod describe_reingestor;
pub mod describe_reorderer;
pub mod describe_resource;
pub mod describe_stream;
pub mod describe_transaction;
pub mod describe_wasm_processor;
pub mod describe_window_processor;
pub mod domain;
pub mod domain_sync;
pub mod drop_stmt;
mod duration_literal;
pub mod emitter;
pub mod endpoint;
pub mod generator;
pub mod inferencer;
pub mod ingestor;
pub mod junction;
mod labels;
pub mod lexer;
pub mod licensing;
pub mod lookup;
pub mod lookup_query;
pub mod node_control;
pub mod operation;
pub mod parametrizer;
mod parser_support;
pub mod placement;
mod semantic_program;
pub use semantic_program::{parse_expression, parse_expression_list, parse_route_construction};
pub mod rebind_resource;
pub mod reingestor;
pub mod relay;
pub mod relocation;
pub mod reorderer;
pub mod reset_wasm_state;
pub mod schema;
#[cfg(feature = "server")]
pub mod server_statement;
pub mod show_cluster_status;
pub mod show_create;
mod show_nodes;
pub mod show_processor_state;
pub mod show_stream_state;
pub mod show_transactions;
pub mod signaling_protocol;
mod state_branch_selection;
mod state_inspection_clauses;
pub mod statement;
pub mod subscribe;
pub mod udf;
pub mod upload_resource;
pub mod user;
pub mod vhost;
mod wait_limit;
pub mod wasm_processor;
pub mod window_processor;

pub use lexer::*;

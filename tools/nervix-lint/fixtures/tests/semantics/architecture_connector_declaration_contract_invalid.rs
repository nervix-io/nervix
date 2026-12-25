//! Source-contract compiler fixture for misplaced connector(declaration) and invalid value contracts.

#![cfg_attr(nervix_lint, nervix::layer(engine, reason = "engine layer, not connector_declarations"))]
#![cfg_attr(nervix_lint, nervix::connector(declaration, reason = "invalid on an engine crate"))]

#[cfg_attr(
    nervix_lint,
    nervix::connector(declaration, reason = "invalid below the crate root")
)]
pub mod nested {}

#[cfg_attr(nervix_lint, nervix::value(client_config_entry, reason = ""))]
pub struct EmptyEntryReason;

#[cfg_attr(nervix_lint, nervix::value(client_config_key, reason = "   "))]
pub struct BlankKeyReason;

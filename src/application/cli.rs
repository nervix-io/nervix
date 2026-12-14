//! Layer: edges.
//! Owns: node CLI arguments and command variants, composed of one options group per area.
//! Depends on: control-plane configuration values, Clap and the shared vocabulary.
//! Must not know: graph execution or connector internals.
#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns node command-line configuration")
)]

use clap::{CommandFactory as _, FromArgMatches as _, Subcommand};

use super::*;

mod capacity;
mod cluster_parameters;
mod connector_host;
mod consensus;
mod consensus_operations;
mod data_plane;
mod database;
#[cfg(feature = "deloxide")]
mod diagnostics;
mod dns;
mod engines;
mod execution;
mod interconnect;
mod listeners;
mod membership;
mod memory_pressure;
mod node;
mod operational;
#[cfg(test)]
mod properties;
mod resources;
mod runtime;
mod scheduling;
mod settings;
mod shutdown;
#[cfg(test)]
mod tests;
mod trace_export;
mod transactions;
mod value_kind;
mod web_console;

#[cfg(feature = "deloxide")]
pub use self::diagnostics::DiagnosticArgs;
pub use self::{
    capacity::CapacityArgs,
    consensus::ConsensusArgs,
    execution::ExecutionArgs,
    membership::MembershipArgs,
    memory_pressure::MemoryPressureArgs,
    node::{NODE_TAGS_OPTION, NodeArgs},
    operational::OperationalArgs,
    resources::ResourceArgs,
    runtime::RuntimeArgs,
    scheduling::SchedulingArgs,
    settings::{SettingOverride, SettingsArgs},
    shutdown::ShutdownArgs,
    transactions::TransactionArgs,
};

#[derive(Parser, Debug, Clone)]
#[command(name = "nervix-server")]
#[command(about = "Nervix node serving native client sessions, HTTP endpoints, and cluster peers")]
pub struct Args {
    /// Who the node is, where it listens and is reached, and the files and directories it uses.
    #[command(flatten)]
    pub node: NodeArgs,
    /// Every setting, one group per area.
    #[command(flatten)]
    pub settings: SettingsArgs,
    #[cfg(feature = "deloxide")]
    #[command(flatten)]
    pub diagnostics: DiagnosticArgs,
    #[command(subcommand)]
    pub subcommand: Option<Command>,
}

#[derive(Subcommand, Debug, Clone)]
pub enum Command {
    /// Generate shell completion scripts
    Completions {
        /// Target shell
        shell: Shell,
    },
    /// Print the AWS-LC module this executable runs as JSON: its mode, its version and whether it
    /// runs in approved mode. A FIPS build verifies the module first and fails when a check refuses it
    CryptoModule,
}

impl Args {
    /// Whether a command line asks only for the report of the AWS-LC module this executable runs,
    /// which reads none of the node's options, so the server answers it before it requires them.
    /// A command line the parser refuses asks for no report: parsing it as the node's says why.
    pub fn requests_crypto_module<I, T>(arguments: I) -> bool
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        let command = Self::command().subcommand_negates_reqs(true);
        let Ok(matches) = command.try_get_matches_from(arguments) else {
            return false;
        };
        matches!(
            Command::from_arg_matches(&matches),
            Ok(Command::CryptoModule)
        )
    }
}

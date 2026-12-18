//! The `storage-keys metadata` commands: generating, wrapping and rewrapping the metadata secret
//! offline into one wrapped document, published safely, without a node, a session or a license.
//!
//! Layer: edges.
//!
//! - **Owns.** The commands' arguments, reading the providers configuration and the document to
//!   rewrap, publishing the result, cancellation by Ctrl-C, and what each command prints.
//! - **Depends on.** The storage keys provisioning interface, the key document's bounds the node
//!   settings declare, the resolver configuration the CLI's `--dns-*` options name and the
//!   boundary's default outward TLS policy, through which a key service is reached.
//! - **Must not know.** Sessions, servers or licensing: the commands need none of them.
//!
//! Ctrl-C cancels a command until its document is complete, and nothing is written then. Once the
//! document is complete, its publication finishes whatever arrives, since publishing is one quick
//! step that either gives the output its new document or leaves it as it was.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{io::Write as _, path::PathBuf};

use clap::{Args, Subcommand};
use error_stack::{Report as StackReport, Result};
use nervix_dns::DnsConfiguration;
use nervix_recovery::Discarded as _;
use nervix_storage_keys::{
    DocumentLimits, Name,
    provisioning::{
        Existing, Output, OutputError, Outward, ProvidersConfig, Provisioner, ProvisioningError,
        WrappedMetadata,
    },
};
use nervix_tls::OutwardTlsPolicy;
use thiserror::Error;

use crate::{interrupt, status::RunEnd};

/// The commands that prepare the deployment's storage keys offline.
#[derive(Subcommand, Debug, Clone)]
pub(super) enum StorageKeysCommand {
    /// Prepare the metadata secret: generate it, wrap it or rewrap it under a wrapping key
    Metadata {
        #[command(subcommand)]
        command: MetadataCommand,
    },
}

/// One offline operation on the metadata secret.
#[derive(Subcommand, Debug, Clone)]
pub(super) enum MetadataCommand {
    /// Generate a fresh metadata secret, written wrapped under a key
    Generate {
        #[command(flatten)]
        target: Target,
    },
    /// Wrap an existing metadata secret, read from a file, under a key
    Wrap {
        /// The file holding the metadata secret as standard base64 of its 32 bytes, as the key
        /// document's metadata secret file does
        #[arg(long)]
        input_file: PathBuf,
        #[command(flatten)]
        target: Target,
    },
    /// Rewrap a wrapped metadata secret under another key, keeping the exact secret and scope
    Rewrap {
        /// The wrapped document whose secret is rewrapped
        #[arg(long)]
        input: PathBuf,
        #[command(flatten)]
        target: Target,
    },
}

/// The configuration, the key a command wraps under, and where its document goes.
#[derive(Args, Debug, Clone)]
pub(super) struct Target {
    /// The providers configuration: the deployment's scope and the keys its providers declare
    #[arg(long)]
    config: PathBuf,
    /// The provider of the key to wrap under
    #[arg(long, value_parser = Name::new)]
    provider: Name,
    /// The key to wrap under: its name in a local provider, or the CryptoKey's full resource name,
    /// projects/PROJECT/locations/LOCATION/keyRings/KEY_RING/cryptoKeys/KEY, in a Google Cloud KMS
    /// provider
    #[arg(long, value_parser = Name::new)]
    key: Name,
    /// Where the wrapped document is written, readable only by its owner
    #[arg(long, short = 'o')]
    output: PathBuf,
    /// Replace the output if it exists, in one step; without it an existing output is refused
    #[arg(long)]
    replace: bool,
}

impl MetadataCommand {
    fn target(&self) -> &Target {
        match self {
            Self::Generate { target } | Self::Wrap { target, .. } | Self::Rewrap { target, .. } => {
                target
            }
        }
    }

    /// What the command did, for the line it prints once its document is published.
    fn done(&self) -> &'static str {
        match self {
            Self::Generate { .. } => "generated a new metadata secret",
            Self::Wrap { .. } => "wrapped the metadata secret",
            Self::Rewrap { .. } => "rewrapped the metadata secret",
        }
    }
}

/// Why a metadata command published nothing.
#[derive(Debug, Error)]
enum MetadataCommandError {
    #[error("the output was refused before any key was read")]
    Output,
    #[error("the providers configuration {} was refused", path.display())]
    Config { path: PathBuf },
    #[error("the wrapped document {} was refused", path.display())]
    Input { path: PathBuf },
    #[error("the metadata secret was not {operation}")]
    Operation { operation: &'static str },
    #[error("the wrapped document was not published")]
    Publish,
}

/// The key document's bounds a node applies by default, which the configuration is read within.
fn limits() -> DocumentLimits {
    let capabilities = nervix_models::NodeOperationalCapabilities::default().control_plane;
    DocumentLimits {
        max_document_bytes: capabilities.storage_keys_max_document_bytes().get(),
        max_entries: capabilities.storage_keys_max_entries().get(),
    }
}

/// The context of a refused operation, which names what the command did not do.
fn operation(
    operation: &'static str,
) -> impl FnOnce(StackReport<ProvisioningError>) -> StackReport<MetadataCommandError> {
    move |report| report.change_context(MetadataCommandError::Operation { operation })
}

/// Refuse the output, read the configuration and any input, and run the operation: everything up
/// to a complete document, which Ctrl-C may cancel.
async fn prepare(
    command: &MetadataCommand,
    output: &Output,
    dns: DnsConfiguration,
) -> Result<WrappedMetadata, MetadataCommandError> {
    let target = command.target();
    output
        .check()
        .await
        .map_err(|report| report.change_context(MetadataCommandError::Output))?;
    let config = ProvidersConfig::read(&target.config, &limits())
        .await
        .map_err(|report| {
            report.change_context(MetadataCommandError::Config {
                path: target.config.clone(),
            })
        })?;
    let provisioner = Provisioner::new(config, Outward::new(dns, OutwardTlsPolicy::default()));
    match command {
        MetadataCommand::Generate { target } => provisioner
            .generate(&target.provider, &target.key)
            .await
            .map_err(operation("generated")),
        MetadataCommand::Wrap { input_file, target } => provisioner
            .wrap(input_file, &target.provider, &target.key)
            .await
            .map_err(operation("wrapped")),
        MetadataCommand::Rewrap { input, target } => {
            let document = WrappedMetadata::read(input).await.map_err(|report| {
                report.change_context(MetadataCommandError::Input {
                    path: input.clone(),
                })
            })?;
            provisioner
                .rewrap(&document, &target.provider, &target.key)
                .await
                .map_err(operation("rewrapped"))
        }
    }
}

/// Print why the command published nothing, and how to replace an existing output.
fn report_failure(report: &StackReport<MetadataCommandError>) {
    let mut stderr = std::io::stderr().lock();
    writeln!(stderr, "{report:#}")
        .discarded("a failed command still exits with its status when standard error is closed");
    if let Some(OutputError::Exists { .. }) = report.downcast_ref::<OutputError>() {
        writeln!(stderr, "pass --replace to replace an existing output").discarded(
            "a failed command still exits with its status when standard error is closed",
        );
    }
}

/// Run one `storage-keys` command, reaching any key service through the resolver `dns` configures,
/// and report how it ended.
pub(super) async fn run(command: StorageKeysCommand, dns: DnsConfiguration) -> RunEnd {
    let StorageKeysCommand::Metadata { command } = command;
    let target = command.target();
    let existing = if target.replace {
        Existing::Replace
    } else {
        Existing::Refuse
    };
    let output = Output::new(target.output.clone(), existing);
    let prepared = match interrupt::unless_interrupted(prepare(&command, &output, dns)).await {
        Ok(Some(prepared)) => prepared,
        Ok(None) => {
            eprintln!("the metadata command was cancelled; nothing was written");
            return RunEnd::Cancelled;
        }
        Err(report) => {
            eprintln!("{report:#}");
            return RunEnd::Failed;
        }
    };
    let document = match prepared {
        Ok(document) => document,
        Err(report) => {
            report_failure(&report);
            return RunEnd::Failed;
        }
    };
    if let Err(report) = output.publish(&document.encode()).await {
        report_failure(&report.change_context(MetadataCommandError::Publish));
        return RunEnd::Failed;
    }
    let association = document.association();
    let version = match document.wrapped().version() {
        Some(version) => format!(", version {}", version.as_str()),
        None => String::new(),
    };
    println!(
        "{}: {} for scope {:?}, wrapped under {} ({}){version}",
        output.path().display(),
        command.done(),
        association.scope().as_str(),
        association.authority(),
        association.authority().algorithm()
    );
    RunEnd::Completed
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use clap::Parser as _;
    use meticulous::ResultExt as _;

    use super::*;
    use crate::{Args, Command};

    fn parsed(arguments: &[&str]) -> MetadataCommand {
        let args = Args::try_parse_from(arguments).assured("the CLI accepts the command");
        let Some(Command::StorageKeys {
            command: StorageKeysCommand::Metadata { command },
        }) = args.subcommand
        else {
            panic!("a storage-keys metadata command");
        };
        command
    }

    #[test]
    fn each_metadata_command_needs_no_connection_option() {
        let rewrap = parsed(&[
            "nervix-cli",
            "storage-keys",
            "metadata",
            "rewrap",
            "--config",
            "providers.json",
            "--input",
            "metadata.json",
            "--provider",
            "site",
            "--key",
            "primary",
            "--output",
            "next.json",
            "--replace",
        ]);
        let target = rewrap.target();
        assert_eq!(target.provider.as_str(), "site");
        assert_eq!(target.key.as_str(), "primary");
        assert!(target.replace);
        assert!(matches!(rewrap, MetadataCommand::Rewrap { .. }));
        let wrap = parsed(&[
            "nervix-cli",
            "storage-keys",
            "metadata",
            "wrap",
            "--config",
            "providers.json",
            "--provider",
            "site",
            "--key",
            "primary",
            "--input-file",
            "metadata.secret",
            "--output",
            "metadata.json",
        ]);
        assert!(!wrap.target().replace);
        assert!(matches!(wrap, MetadataCommand::Wrap { .. }));
    }

    #[test]
    fn a_provider_or_key_that_is_not_a_name_is_refused_before_anything_runs() {
        let refused = Args::try_parse_from([
            "nervix-cli",
            "storage-keys",
            "metadata",
            "generate",
            "--config",
            "providers.json",
            "--provider",
            "",
            "--key",
            "primary",
            "--output",
            "metadata.json",
        ]);
        assert!(refused.is_err());
    }
}

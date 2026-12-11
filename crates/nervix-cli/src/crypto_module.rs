//! The CLI's report of the AWS-LC module it runs.
//!
//! Layer: edges.
//!
//! - **Owns.** The `crypto-module` command: printing the module report as one JSON object, and the
//!   failure that tells a FIPS build's refused module from a reported one.
//! - **Depends on.** The cryptography boundary's reading of the module it links.
//! - **Must not know.** Sessions, servers or any other command.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use error_stack::Report as StackReport;
use meticulous::ResultExt as _;

use crate::{ClientError, status::RunEnd};

/// Print the AWS-LC module this executable runs as one JSON object, and fail when a FIPS build's
/// module fails a check: its report then says it does not run in approved mode.
pub(super) fn report() -> Result<RunEnd, StackReport<ClientError>> {
    let reading = nervix_crypto::provider::read_module();
    let report = serde_json::to_string(&reading.report)
        .assured("a module report holds only text and a flag, which JSON always encodes");
    println!("{report}");
    match reading.refusal {
        Some(refusal) => Err(refusal.change_context(ClientError::CryptoModule)),
        None => Ok(RunEnd::Completed),
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;
    use meticulous::ResultExt as _;

    use crate::{Args, Command};

    #[test]
    fn the_module_report_needs_no_connection_option() {
        let args = Args::try_parse_from(["nervix-cli", "crypto-module"])
            .assured("the CLI accepts its module report command alone");
        assert!(matches!(args.subcommand, Some(Command::CryptoModule)));
    }
}

//! The addresses of an account's SQL API.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The three addresses this connector requests: submitting a statement, reading its
//!   status or a part of its result, and cancelling it, each with its query parameters. The
//!   specification is "Operations" of the Snowflake SQL API's reference, version 2.
//! - **Depends on.** `url`, which writes every address, and the identities a request names.
//! - **Must not know.** What a request carries, or what its answer means.
//!
//! Every address keeps the origin the client declares. An address that an answer names is never
//! followed, so the credential goes to that origin alone.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the addresses of the Snowflake SQL API")
)]

use meticulous::ResultExt as _;
use url::Url;
use uuid::Uuid;

use super::StatementHandle;

/// The statements of an account, under the version of the API this layer speaks.
const STATEMENTS: &str = "/api/v2/statements";

/// Whether a request is the first one with its identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Submission {
    First,
    /// The same request again. Snowflake answers with the first one's outcome where it ran the
    /// statement, and runs the statement where it did not.
    Again,
}

/// The SQL API at one HTTPS origin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Endpoint {
    statements: Url,
}

impl Endpoint {
    /// The API at `origin`, of which only the scheme, the host and the port count.
    pub(crate) fn at(mut origin: Url) -> Self {
        origin.set_path(STATEMENTS);
        origin.set_query(None);
        origin.set_fragment(None);
        Self { statements: origin }
    }

    /// Submits the request `id`, and has Snowflake name its statement at once. Snowflake would
    /// otherwise hold the answer back until the statement has ended, for up to 45 seconds, and
    /// nothing could cancel a statement without a name in that time.
    pub(crate) fn submit(&self, id: Uuid, submission: Submission) -> Url {
        let mut address = self.statements.clone();
        {
            let mut query = address.query_pairs_mut();
            query.append_pair("requestId", &id.to_string());
            query.append_pair("async", "true");
            if submission == Submission::Again {
                query.append_pair("retry", "true");
            }
        }
        address
    }

    /// Reads the status of a statement, with the first part of its result once it has finished.
    pub(crate) fn status(&self, handle: &StatementHandle) -> Url {
        self.statement(handle, &[])
    }

    /// Reads the part of a finished statement's result with this number, which counts from 0.
    pub(crate) fn part(&self, handle: &StatementHandle, number: usize) -> Url {
        let mut address = self.statement(handle, &[]);
        address
            .query_pairs_mut()
            .append_pair("partition", &number.to_string());
        address
    }

    /// Asks Snowflake to end a statement.
    pub(crate) fn cancel(&self, handle: &StatementHandle) -> Url {
        self.statement(handle, &["cancel"])
    }

    fn statement(&self, handle: &StatementHandle, operation: &[&str]) -> Url {
        let mut address = self.statements.clone();
        address
            .path_segments_mut()
            .assured("an address with a host has a path")
            .push(handle.as_str())
            .extend(operation);
        address
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    const ID: Uuid = Uuid::from_u128(0x0192_3A4B_5C6D_7E8F_9012_3456_789A_BCDE);

    fn endpoint(origin: &str) -> Endpoint {
        Endpoint::at(Url::parse(origin).expect("the origin is an address"))
    }

    fn handle() -> StatementHandle {
        StatementHandle::parse("e4ce975e-f7ff-4b5e-b15e-bf25f59371ae").expect("the handle is one")
    }

    #[test]
    fn every_operation_has_its_documented_address() {
        let endpoint = endpoint("https://example-test.snowflakecomputing.com");
        let statements = "https://example-test.snowflakecomputing.com/api/v2/statements";
        let submitted =
            format!("{statements}?requestId=01923a4b-5c6d-7e8f-9012-3456789abcde&async=true");
        assert_eq!(endpoint.submit(ID, Submission::First).as_str(), submitted);
        assert_eq!(
            endpoint.submit(ID, Submission::Again).as_str(),
            format!("{submitted}&retry=true")
        );
        let statement = format!("{statements}/e4ce975e-f7ff-4b5e-b15e-bf25f59371ae");
        assert_eq!(endpoint.status(&handle()).as_str(), statement);
        assert_eq!(
            endpoint.part(&handle(), 12).as_str(),
            format!("{statement}?partition=12")
        );
        assert_eq!(
            endpoint.cancel(&handle()).as_str(),
            format!("{statement}/cancel")
        );
    }

    #[test]
    fn only_the_origin_of_the_address_counts() {
        let plain = endpoint("https://localhost:8443");
        assert_eq!(
            plain,
            endpoint("https://localhost:8443/elsewhere?requestId=1#part")
        );
        assert_eq!(
            plain.status(&handle()).as_str(),
            "https://localhost:8443/api/v2/statements/e4ce975e-f7ff-4b5e-b15e-bf25f59371ae"
        );
    }
}

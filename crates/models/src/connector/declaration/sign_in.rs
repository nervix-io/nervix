//! Layer: vocabulary.
//! - **Owns.** The closed set of requests a client signs in with and of the ways one of them ends.
//! - **Depends on.** Enum presentation.
//! - **Must not know.** Metric registries, host handles, identity providers' protocols or tokens.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the sign-in observation vocabulary")
)]

/// One request a client signs in with, for a client whose credential the node obtains itself
/// instead of reading it from the statement or a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::AsRefStr, strum::EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum SignInStep {
    /// The node asks the platform it runs on for the identity of its own machine.
    MachineIdentity,
    /// The node asks, as its machine, for the credential of the account the client names.
    ServiceAccount,
}

/// How one request of a sign-in ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::AsRefStr, strum::EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum SignInOutcome {
    /// The request brought a credential the client can use.
    Succeeded,
    /// The same request can succeed later, and the emitter's own retry repeats it.
    Transient,
    /// The identity or its permissions have to change before the same request can succeed.
    Misconfigured,
}

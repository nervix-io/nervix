//! The kinds of value the server's options take, which help, parse errors and the generated
//! reference show as each option's placeholder, such as `--node-data-directory <PATH>`.
//!
//! Layer: edges.
//!
//! - **Owns.** The one vocabulary of value placeholders the server's command line uses.
//! - **Depends on.** Nothing.
//! - **Must not know.** What any option configures, which its name and help say.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

/// A host or IP address with its port, such as `0.0.0.0:8443`.
pub(super) const ADDR: &str = "ADDR";
/// `true` or `false`.
pub(super) const BOOL: &str = "BOOL";
/// A byte quantity, such as `64MiB`.
pub(super) const BYTES: &str = "BYTES";
/// A whole number of the things the option names.
pub(super) const COUNT: &str = "COUNT";
/// A duration, such as `250ms` or `15m`.
pub(super) const DURATION: &str = "DURATION";
/// A whole multiplier.
pub(super) const FACTOR: &str = "FACTOR";
/// A document written inline as JSON.
pub(super) const JSON: &str = "JSON";
/// Names separated by commas, in order.
pub(super) const LIST: &str = "LIST";
/// One of the choices the option lists.
pub(super) const MODE: &str = "MODE";
/// An identifier or a name.
pub(super) const NAME: &str = "NAME";
/// A password.
pub(super) const PASSWORD: &str = "PASSWORD";
/// A file or directory path.
pub(super) const PATH: &str = "PATH";
/// A whole number of percent.
pub(super) const PERCENT: &str = "PERCENT";
/// A whole number of thousandths.
pub(super) const PERMILLE: &str = "PERMILLE";
/// A fraction from 0 to 1.
pub(super) const RATIO: &str = "RATIO";
/// Tags written as `key=value`, separated by commas or given once each.
pub(super) const TAGS: &str = "TAGS";
/// A URL.
pub(super) const URL: &str = "URL";

/// Every kind: the whole vocabulary, which the command-line tests hold every option to.
#[cfg(test)]
pub(super) const ALL: [&str; 17] = [
    ADDR, BOOL, BYTES, COUNT, DURATION, FACTOR, JSON, LIST, MODE, NAME, PASSWORD, PATH, PERCENT,
    PERMILLE, RATIO, TAGS, URL,
];

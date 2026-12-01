//! The words the Prometheus HTTP API names a refused query with.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The `errorType` values a query ingestor's outcome table declares.
//! - **Depends on.** Declarative string conversion.
//! - **Must not know.** How an answer is read, the outcome an entity declares for a word, or what a
//!   host does with an outcome.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

/// Why the Prometheus HTTP API refused a query, as the `errorType` of its answer names it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    strum::Display,
    strum::EnumIter,
    strum::EnumString,
    strum::IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum PrometheusErrorType {
    /// The query, or another parameter of its request, is not valid.
    BadData,
    /// The query outlasted the time the server gives one.
    Timeout,
    /// The server canceled the query.
    Canceled,
    /// The server answers no queries now.
    Unavailable,
    /// The server failed, such as in its storage.
    Internal,
    /// The query is valid, and its evaluation failed.
    Execution,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use strum::IntoEnumIterator as _;

    use super::*;

    #[test]
    fn an_error_type_is_spelled_as_the_api_spells_it() {
        let expected = [
            (PrometheusErrorType::BadData, "bad_data"),
            (PrometheusErrorType::Timeout, "timeout"),
            (PrometheusErrorType::Canceled, "canceled"),
            (PrometheusErrorType::Unavailable, "unavailable"),
            (PrometheusErrorType::Internal, "internal"),
            (PrometheusErrorType::Execution, "execution"),
        ];
        assert_eq!(
            PrometheusErrorType::iter().count(),
            expected.len(),
            "every error type has its word"
        );
        for (error_type, word) in expected {
            assert_eq!(error_type.to_string(), word);
            assert_eq!(<&'static str>::from(error_type), word);
            assert_eq!(word.parse(), Ok(error_type));
        }
        for other in ["", "Bad_Data", "BAD_DATA", "bad_data ", "cancelled", "422"] {
            assert!(other.parse::<PrometheusErrorType>().is_err(), "'{other}'");
        }
    }
}

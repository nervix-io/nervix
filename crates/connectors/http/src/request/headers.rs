//! The application headers a statement declares for every request an HTTP entity sends.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The fields a polling ingestor's or a request emitter's `HEADERS` write on every
//!   request, once each client secret has the value its resolved client configuration renders,
//!   held to the cluster's captured header bounds and marked sensitive where a secret supplied it.
//! - **Depends on.** The vocabulary's request headers and header bounds, the resolved client
//!   configuration, and the `http` crate's field types.
//! - **Must not know.** Which entity sends the request, how it is sent, or when.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]

use error_stack::{Report, ResultExt as _};
use http::{HeaderMap, HeaderName, HeaderValue};
use nervix_connector::{ClientConfigReader, ClientConfigReaderExt as _};
use nervix_models::{HttpRequestHeader, HttpRequestHeaderValue};
use thiserror::Error;

/// A declared field that no request can carry once its client's secrets are rendered. The value
/// itself is never quoted: it can be a client secret.
#[derive(Debug, Error)]
#[error("invalid HTTP request header")]
pub(super) struct InvalidDeclaredHeader;

/// The fields every request sends, as `declared` writes them. A client secret takes its value
/// from the resolved `reader`, which holds it rendered, and is marked sensitive so that no
/// rendering of a request prints it. Together the fields stay within `limits`, the cluster's
/// captured header bounds.
pub(super) fn declared_headers(
    declared: &[HttpRequestHeader],
    reader: ClientConfigReader<'_>,
    limits: nervix_models::HttpHeaderLimits,
) -> Result<HeaderMap, Report<InvalidDeclaredHeader>> {
    let mut headers = HeaderMap::new();
    let mut checked = nervix_models::HttpApplicationHeaders::with_limits(limits);
    for header in declared {
        let name = HeaderName::from_bytes(header.name.as_bytes())
            .map_err(|source| Report::new(source).change_context(InvalidDeclaredHeader))?;
        let text = match &header.value {
            HttpRequestHeaderValue::Literal(value) => value.as_str(),
            HttpRequestHeaderValue::ClientSecret(key) => reader
                .secret_key_config(key)
                .change_context(InvalidDeclaredHeader)?,
        };
        checked
            .insert(
                nervix_models::HttpHeaderName::parse(&header.name)
                    .change_context(InvalidDeclaredHeader)?,
                nervix_models::HttpHeaderValue::parse(text)
                    .change_context(InvalidDeclaredHeader)?,
            )
            .change_context(InvalidDeclaredHeader)?;
        let mut value = header_value(text)?;
        value.set_sensitive(matches!(
            header.value,
            HttpRequestHeaderValue::ClientSecret(_)
        ));
        headers.insert(name, value);
    }
    checked
        .validate_total()
        .change_context(InvalidDeclaredHeader)?;
    Ok(headers)
}

/// The field `value` writes. It takes the bytes `HttpHeaderValue` admits at `CREATE`, UTF-8
/// included, so a value the registry accepted does not fail here.
fn header_value(value: &str) -> Result<HeaderValue, Report<InvalidDeclaredHeader>> {
    HeaderValue::from_bytes(value.as_bytes())
        .map_err(|source| Report::new(source).change_context(InvalidDeclaredHeader))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector_http_declarations::HttpDeclarations;
    use nervix_models::ClientConfigEntry;

    use super::*;

    fn reader(config: &[ClientConfigEntry]) -> ClientConfigReader<'_> {
        ClientConfigReader::for_connector::<HttpDeclarations>(config)
    }

    /// A client secret reaches the wire as the value its resolved key holds, beside literals, and
    /// nothing that renders the request can print it.
    #[test]
    fn a_client_secret_header_sends_its_resolved_value_and_renders_as_sensitive() {
        let config = vec![ClientConfigEntry {
            key: "secret.api_token".to_string(),
            value: "Bearer fixture-token".to_string(),
        }];
        let headers = declared_headers(
            &[
                HttpRequestHeader {
                    name: "accept".to_string(),
                    value: HttpRequestHeaderValue::Literal("application/json".to_string()),
                },
                HttpRequestHeader {
                    name: "authorization".to_string(),
                    value: HttpRequestHeaderValue::ClientSecret("secret.api_token".to_string()),
                },
            ],
            reader(&config),
            nervix_models::HttpHeaderLimits::default(),
        )
        .expect("both fields are valid");

        assert_eq!(headers["accept"], "application/json");
        assert!(!headers["accept"].is_sensitive());
        assert_eq!(headers["authorization"], "Bearer fixture-token");
        assert!(headers["authorization"].is_sensitive());
        assert!(!format!("{headers:?}").contains("fixture-token"));
    }

    /// The host's captured caps apply to complete fields after resolving client-secret values.
    #[test]
    fn resolved_headers_obey_the_captured_parameter_caps() {
        use nervix_models::{
            ClusterParameterChange, ClusterParameterUpdates, ClusterParameterValues,
        };

        let value = "unpublished-credential";
        let config = vec![ClientConfigEntry {
            key: "secret.payload".to_string(),
            value: value.to_string(),
        }];
        let bytes = u64::try_from("x-key".len() + value.len()).expect("fixture fits");
        let policy = |maximum| {
            let changes = ClusterParameterUpdates::try_from(vec![
                ClusterParameterChange::HttpHeaderBytes(maximum),
                ClusterParameterChange::HttpHeaderFields(1),
            ])
            .expect("distinct settings");
            ClusterParameterValues::default()
                .changed(&changes)
                .expect("positive limits")
                .http_header_limits()
        };
        for source in [
            HttpRequestHeaderValue::Literal(value.to_string()),
            HttpRequestHeaderValue::ClientSecret("secret.payload".to_string()),
        ] {
            let declared = [HttpRequestHeader {
                name: "x-key".to_string(),
                value: source,
            }];
            declared_headers(&declared, reader(&config), policy(bytes))
                .expect("the complete field fits exactly");
            let error = declared_headers(&declared, reader(&config), policy(bytes - 1))
                .expect_err("the resolved value exceeds the captured byte cap");
            assert!(matches!(error.current_context(), InvalidDeclaredHeader));
            assert!(!format!("{error:?}").contains(value));
        }
    }

    /// `CREATE` admits a UTF-8 header value, literal or secret, so open sends its bytes unchanged.
    #[test]
    fn a_utf8_header_value_the_registry_admits_opens() {
        let config = vec![ClientConfigEntry {
            key: "secret.city".to_string(),
            value: "Zürich".to_string(),
        }];
        let headers = declared_headers(
            &[
                HttpRequestHeader {
                    name: "x-literal-city".to_string(),
                    value: HttpRequestHeaderValue::Literal("Zürich".to_string()),
                },
                HttpRequestHeader {
                    name: "x-secret-city".to_string(),
                    value: HttpRequestHeaderValue::ClientSecret("secret.city".to_string()),
                },
            ],
            reader(&config),
            nervix_models::HttpHeaderLimits::default(),
        )
        .expect("the registry admits both values");

        assert_eq!(headers["x-literal-city"].as_bytes(), "Zürich".as_bytes());
        assert_eq!(headers["x-secret-city"].as_bytes(), "Zürich".as_bytes());
    }

    /// What a template-bearing secret renders to is known only at open, and a value that cannot be
    /// a header is refused there without being quoted.
    #[test]
    fn a_client_secret_a_header_cannot_carry_is_refused_without_being_quoted() {
        let config = vec![ClientConfigEntry {
            key: "secret.api_token".to_string(),
            value: "fixture\ntoken".to_string(),
        }];
        let declared = [HttpRequestHeader {
            name: "authorization".to_string(),
            value: HttpRequestHeaderValue::ClientSecret("secret.api_token".to_string()),
        }];
        let error = declared_headers(
            &declared,
            reader(&config),
            nervix_models::HttpHeaderLimits::default(),
        )
        .expect_err("a line break cannot be a header value");
        assert!(matches!(error.current_context(), InvalidDeclaredHeader));
        assert!(!format!("{error:?}").contains("fixture"));
    }

    /// The registry refuses a reference its client does not hold, so a plan that names one is a
    /// failure at open rather than a request without its credential.
    #[test]
    fn a_client_secret_the_resolved_config_lacks_is_refused() {
        let declared = [HttpRequestHeader {
            name: "authorization".to_string(),
            value: HttpRequestHeaderValue::ClientSecret("secret.api_token".to_string()),
        }];
        let error = declared_headers(
            &declared,
            reader(&[]),
            nervix_models::HttpHeaderLimits::default(),
        )
        .expect_err("the configuration holds no such key");
        assert!(matches!(error.current_context(), InvalidDeclaredHeader));
    }
}

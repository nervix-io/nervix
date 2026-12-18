//! The AWS KMS client of one `aws_kms` provider: the Smithy HTTP client with the run's resolver and
//! the provider's trust, the AWS SDK's default credentials chain over that same client, and the
//! provider's region, endpoint and request bound.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading and checking the provider's CA file, and building its HTTP client,
//!   credentials chain and KMS client.
//! - **Depends on.** The node resolver, the crypto boundary's outward TLS choice, rustls's
//!   certificate parser, the AWS SDK's configuration loader and its Smithy HTTP client.
//! - **Must not know.** Documents, command lines or runtime policy.
//!
//! # Connections
//!
//! Every connection the provider opens, to AWS KMS or to a service the credentials chain asks, is
//! one of the Smithy HTTP client this module builds: its host resolves through the run's resolver,
//! TLS runs on AWS-LC, and it trusts the platform's roots or the provider's CA file alone. It takes
//! no proxy. The SDK signs a request for the endpoint before the connection resolves its host, so the
//! signature, the `Host` header and the certificate check all name that host.
//!
//! # Credentials
//!
//! Credentials come from the AWS SDK's default chain, as the AWS CLI finds them: environment
//! variables, the shared config and credentials files with the provider's profile when it names
//! one, web identity, the ECS and EKS container endpoints and EC2 instance metadata. The chain is
//! assembled here from the SDK's own providers, in the order and with the configuration its default
//! chain gives them, because the container provider checks an endpoint named by host with a lookup
//! of its own, which only this assembly can hand the run's resolver. The KMS endpoint never comes
//! from that environment: it is the provider's own, or its region's standard endpoint.
//!
//! # Attempts and deadlines
//!
//! The SDK makes each request once; a failed command is run again by the operator. `timeout_ms`
//! bounds the whole of each request, its lookup and connection included, beside the SDK's connect
//! timeout. Without it a request waits for its answer until Ctrl-C cancels the command.

use std::path::{Path, PathBuf};

use aws_config::{
    BehaviorVersion, ecs::EcsCredentialsProvider,
    environment::EnvironmentVariableCredentialsProvider,
    imds::credentials::ImdsCredentialsProvider, meta::credentials::CredentialsProviderChain,
    profile::ProfileFileCredentialsProvider, provider_config::ProviderConfig, retry::RetryConfig,
    timeout::TimeoutConfig, web_identity_token::WebIdentityTokenCredentialsProvider,
};
use aws_sdk_kms::{
    Client,
    config::{Region, SharedHttpClient},
};
use aws_smithy_http_client::{
    Builder,
    tls::{Provider, TlsContext, TrustStore, rustls_provider::CryptoMode},
};
use error_stack::{Report, Result};
use nervix_dns::DnsResolver;
use rustls::RootCertStore;
use rustls_pki_types::{CertificateDer, pem::PemObject as _};
use thiserror::Error;

use super::declaration::{AwsKmsProvider, AwsTrust};
use crate::{
    provider::Unavailability,
    provisioning::outward::Outward,
    secrets::{DocumentRead, read_document_file},
};

/// The largest CA file a provider's trust reads, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a CA file is a few PEM certificates; the full Mozilla root store is about 220 \
                  KiB of PEM"
    )
)]
const MAX_CA_FILE_BYTES: u64 = 1024 * 1024;

/// Why a provider's client could not be built.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ClientError {
    #[error("the resolver its connections resolve hosts through could not be loaded")]
    Resolver,
    #[error("the CA file {} cannot be read: {class}", path.display())]
    UnreadableCaFile {
        path: PathBuf,
        class: Unavailability,
    },
    #[error("the CA file {} exceeds the {MAX_CA_FILE_BYTES}-byte limit", path.display())]
    CaFileTooLarge { path: PathBuf },
    #[error("the CA file {} holds no certificate a TLS client can trust", path.display())]
    InvalidCaFile { path: PathBuf },
}

impl ClientError {
    /// The class of the key the client was built for.
    #[must_use]
    pub fn class(&self) -> Unavailability {
        match self {
            Self::Resolver => Unavailability::SourceUnreachable,
            Self::UnreadableCaFile { class, .. } => *class,
            Self::CaFileTooLarge { .. } | Self::InvalidCaFile { .. } => {
                Unavailability::InvalidMaterial
            }
        }
    }
}

/// The trust of a client that trusts the PEM certificates of `path` alone.
///
/// Smithy's TLS context parses a CA chain only when it builds a connector, and panics on a section
/// it cannot parse or a certificate rustls does not take as a trust anchor. Every certificate is
/// therefore parsed here first, with the same parser and root store, so a file Smithy would refuse
/// refuses the key instead.
pub(super) async fn ca_trust(path: &Path) -> Result<TlsContext, ClientError> {
    let read = match read_document_file(path, MAX_CA_FILE_BYTES).await {
        Ok(read) => read,
        Err(report) => {
            let class = *report.current_context();
            return Err(report.change_context(ClientError::UnreadableCaFile {
                path: path.to_path_buf(),
                class,
            }));
        }
    };
    let pem = match read {
        DocumentRead::Read(pem) => pem,
        DocumentRead::TooLarge { .. } => {
            return Err(Report::new(ClientError::CaFileTooLarge {
                path: path.to_path_buf(),
            }));
        }
    };
    let invalid = || ClientError::InvalidCaFile {
        path: path.to_path_buf(),
    };
    let mut anchors = RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(&pem) {
        // A malformed section's error can quote the file, so it stays an attachment and is never
        // rendered.
        let certificate = certificate.map_err(|error| Report::new(invalid()).attach(error))?;
        anchors
            .add(certificate)
            .map_err(|error| Report::new(error).change_context(invalid()))?;
    }
    if anchors.is_empty() {
        return Err(Report::new(invalid()));
    }
    let trust_store = TrustStore::empty().with_pem_certificate(pem.to_vec());
    TlsContext::builder()
        .with_trust_store(trust_store)
        .build()
        .map_err(|error| Report::new(error).change_context(invalid()))
}

/// The HTTP client every request of the provider travels over, resolving hosts through `dns`.
async fn http_client(
    provider: &AwsKmsProvider,
    dns: DnsResolver,
) -> Result<SharedHttpClient, ClientError> {
    let mode = match nervix_crypto::tls::outward_tls_provider() {
        nervix_crypto::tls::OutwardTlsProvider::AwsLc => CryptoMode::AwsLc,
    };
    let builder = Builder::new().tls_provider(Provider::Rustls(mode));
    match provider.trust() {
        AwsTrust::Platform => Ok(builder.build_with_resolver(dns)),
        AwsTrust::CaFile(path) => {
            let context = ca_trust(path).await?;
            Ok(builder.tls_context(context).build_with_resolver(dns))
        }
    }
}

/// The AWS SDK's default credentials chain for `provider`, configured by `config`: environment
/// variables, the shared files with the provider's profile, web identity, the container endpoints
/// and instance metadata, in that order. Both container providers, the chain's own and the one a
/// profile names as its `credential_source`, check an endpoint named by host through `dns`.
fn credentials_chain(
    provider: &AwsKmsProvider,
    config: &ProviderConfig,
    dns: &DnsResolver,
) -> CredentialsProviderChain {
    let container = || {
        EcsCredentialsProvider::builder()
            .configure(config)
            .dns(dns.clone())
            .build()
    };
    let mut profile = ProfileFileCredentialsProvider::builder()
        .configure(config)
        .with_custom_provider("EcsContainer", container());
    if let Some(name) = provider.profile() {
        profile = profile.profile_name(name.as_str());
    }
    let web_identity = WebIdentityTokenCredentialsProvider::builder()
        .configure(config)
        .build();
    let instance = ImdsCredentialsProvider::builder().configure(config).build();
    CredentialsProviderChain::first_try(
        "Environment",
        EnvironmentVariableCredentialsProvider::new(),
    )
    .or_else("Profile", profile.build())
    .or_else("WebIdentityToken", web_identity)
    .or_else("EcsContainer", container())
    .or_else("Ec2InstanceMetadata", instance)
}

/// The KMS client of `provider`, whose connections resolve hosts through `outward`'s resolver.
///
/// The credentials chain and the KMS client are handed the region, the HTTP client, the timeouts
/// and the retry policy, so no request of either reaches the network another way.
pub(crate) async fn kms_client(
    provider: &AwsKmsProvider,
    outward: &Outward,
) -> Result<Client, ClientError> {
    // The outward TLS policy does not reach the TLS configuration Smithy builds, a driver-owned
    // gap the cryptography chapter lists; the client takes AWS-LC and the SDK's cipher filtering.
    let (resolver, _policy) = outward
        .network()
        .await
        .map_err(|report| report.change_context(ClientError::Resolver))?;
    let dns = resolver.clone();
    let http = http_client(provider, dns.clone()).await?;
    let region = Region::new(provider.region().as_str().to_owned());
    // The SDK's own timeouts, its connect timeout among them, which `timeout_ms` adds the
    // operation's and its one attempt's to.
    let mut timeouts: TimeoutConfig =
        aws_config::default_provider::timeout_config::default_provider()
            .timeout_config()
            .await;
    if let Some(bound) = provider.timeout() {
        timeouts = timeouts
            .to_builder()
            .operation_timeout(bound)
            .operation_attempt_timeout(bound)
            .build();
    }
    let provider_config = ProviderConfig::without_region()
        .with_region(Some(region.clone()))
        .with_http_client(http.clone())
        .with_retry_config(RetryConfig::disabled())
        .with_timeout_config(timeouts.clone());
    let credentials = credentials_chain(provider, &provider_config, &dns);
    let mut config = aws_sdk_kms::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(region)
        .credentials_provider(credentials)
        .http_client(http)
        .retry_config(RetryConfig::disabled())
        .timeout_config(timeouts);
    if let Some(endpoint) = provider.endpoint() {
        config = config.endpoint_url(endpoint.origin());
    }
    Ok(Client::from_conf(config.build()))
}

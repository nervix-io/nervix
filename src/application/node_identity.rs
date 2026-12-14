//! Who a node is, where it listens and is reached, and the files and directories it uses.
//!
//! Layer: edges.
//!
//! - **Owns.** The node's identity, the tags its operator provisioned it with, its listen and
//!   advertised addresses, its TLS files, its name resolution files, its storage paths and its
//!   storage key document, resolved
//!   from the command line. None of them is a setting: they are what a node is provisioned with,
//!   not policy a class governs.
//! - **Depends on.** The vocabulary's node names and endpoints, and the resolver configuration.
//! - **Must not know.** Settings, or what the node runs once it has started.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{net::SocketAddr, path::PathBuf};

use nervix_dns::DnsConfiguration;
use nervix_models::{ClusterNodeName, NodeEndpoint, NodeTags};
use typed_builder::TypedBuilder;

use super::{InternalTransportMode, authentication::DEFAULT_USER, tracing_setup::TraceCollector};

/// The provisioned native session transport. HTTPS carries every address and TLS file it needs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum GrpcTransport {
    #[default]
    Http,
    Https {
        listen_addr: SocketAddr,
        advertise_addr: NodeEndpoint,
        certificate: PathBuf,
        private_key: PathBuf,
    },
}

impl GrpcTransport {
    pub(in crate::application) fn mode(&self) -> InternalTransportMode {
        match self {
            Self::Http => InternalTransportMode::Http,
            Self::Https { .. } => InternalTransportMode::Https,
        }
    }
}

/// Who a node is, where it listens and is reached, and the files and directories it uses.
#[derive(Debug, Clone, TypedBuilder)]
pub struct NodeIdentity {
    pub addr: SocketAddr,
    #[builder(default)]
    pub grpc_transport: GrpcTransport,
    pub http_listen_addr: SocketAddr,
    pub https_listen_addr: SocketAddr,
    pub observability_listen_addr: SocketAddr,
    /// The collector the node exports its own traces to; a node without one exports none.
    #[builder(default)]
    pub trace_collector: Option<TraceCollector>,
    /// An in-process node a test builds listens on a port the system chooses unless it says
    /// otherwise; the command line's default is a fixed public port.
    #[builder(default = SocketAddr::from(([127, 0, 0, 1], 0)))]
    pub web_console_listen_addr: SocketAddr,
    #[builder(default)]
    pub web_console_advertise_addr: Option<NodeEndpoint>,
    #[builder(default)]
    pub web_console_https_listen_addr: Option<SocketAddr>,
    #[builder(default)]
    pub web_console_tls_cert: Option<PathBuf>,
    #[builder(default)]
    pub web_console_tls_key: Option<PathBuf>,
    pub cluster_id: String,
    pub node_id: ClusterNodeName,
    /// What the operator says this node is for. They are part of the node's record and change
    /// only when the node restarts with other tags.
    #[builder(default)]
    pub tags: NodeTags,
    pub grpc_advertise_addr: NodeEndpoint,
    pub interconnect_listen_addr: SocketAddr,
    pub interconnect_advertise_addr: NodeEndpoint,
    pub interconnect_tls_ca: PathBuf,
    pub interconnect_tls_cert: PathBuf,
    pub interconnect_tls_key: PathBuf,
    pub allow_bootstrap: bool,
    #[builder(default = DEFAULT_USER.to_string())]
    pub default_user: String,
    /// The initial user's password, already inside the password profile.
    #[builder(default)]
    pub init_default_user_password: Option<nervix_models::UserPassword>,
    pub cluster_bootstrap_host: Option<String>,
    #[builder(default = DnsConfiguration::system())]
    pub dns: DnsConfiguration,
    pub db_path: PathBuf,
    #[builder(default = PathBuf::from(crate::runtime::DEFAULT_TEMP_DIR))]
    pub temp_dir: PathBuf,
    /// Where the node's storage key document comes from; a node without one runs without keys.
    #[builder(default)]
    pub storage_keys: super::storage_keys::StorageKeySource,
}

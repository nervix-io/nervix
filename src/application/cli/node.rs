//! The identity, address and path options of the server command line.
//!
//! Layer: edges.
//!
//! - **Owns.** The command-line form of the node's identity, tags, listen and advertised
//!   addresses, session transport mode, TLS files, name resolution files, storage paths, trace
//!   collector, bootstrap permission, initial administrator credential and storage key document,
//!   and their conversion into the node's resolved identity, including the addresses derived from
//!   others when they are not given.
//! - **Depends on.** The vocabulary's node names, tags and endpoints, the resolver's configuration
//!   and the cluster's interconnect address derivation.
//! - **Must not know.** Settings, or what the node runs once it has started.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{net::SocketAddr, path::PathBuf};

use error_stack::{Report, ResultExt as _};
use nervix_dns::{DnsConfiguration, NameServers};
use nervix_models::{ClusterNodeName, NodeEndpoint, NodeTags};

use crate::{
    application::{
        InternalTransportMode,
        authentication::DEFAULT_USER,
        error::AppError,
        node_identity::{GrpcTransport, NodeIdentity},
        storage_keys::StorageKeySource,
        tracing_setup::TraceCollector,
    },
    cluster,
};

/// The option that provisions a node's tags, `--node-tags`.
pub const NODE_TAGS_OPTION: &str = "node-tags";

#[derive(clap::Args, Debug, Clone, PartialEq)]
#[command(next_help_heading = "Identity, addresses and paths")]
pub struct NodeArgs {
    #[arg(
        value_name = super::value_kind::ADDR,
        long = "client-session-grpc-server-http-listen-addr",
        env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_LISTEN_ADDR",
        default_value = "127.0.0.1:47391",
        help = "Plaintext HTTP/2 listen address for native client sessions"
    )]
    pub addr: String,
    #[arg(
        value_name = super::value_kind::MODE,
        long = "client-session-grpc-server-transport-mode",
        env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_TRANSPORT_MODE",
        value_enum,
        default_value_t,
        help = "Transport used by the native client-session gRPC server"
    )]
    pub grpc_mode: InternalTransportMode,
    #[arg(
        value_name = super::value_kind::ADDR,
        long = "client-session-grpc-server-https-listen-addr",
        env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTPS_LISTEN_ADDR",
        help = "HTTPS listen address for native client sessions"
    )]
    pub grpc_https_listen_addr: Option<String>,
    #[arg(
        value_name = super::value_kind::ADDR,
        long = "client-session-grpc-server-https-advertise-addr",
        env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTPS_ADVERTISE_ADDR",
        help = "HTTPS address advertised to native session clients"
    )]
    pub grpc_https_advertise_addr: Option<String>,
    /// PEM certificate chain presented to native session clients in HTTPS mode; read at startup
    /// and again on each SIGHUP file reload.
    #[arg(
        value_name = super::value_kind::PATH,
        long = "client-session-grpc-server-tls-cert",
        env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_CERT"
    )]
    pub grpc_tls_cert: Option<PathBuf>,
    /// Matching PEM private key for the native session certificate; read at startup and again on
    /// each SIGHUP file reload.
    #[arg(
        value_name = super::value_kind::PATH,
        long = "client-session-grpc-server-tls-key",
        env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_KEY"
    )]
    pub grpc_tls_key: Option<PathBuf>,
    #[arg(
        value_name = super::value_kind::ADDR,
        long = "endpoint-http-listen-addr",
        env = "NERVIX_ENDPOINT_HTTP_LISTEN_ADDR",
        default_value = "0.0.0.0:8080",
        help = "Plaintext HTTP listen address for graph endpoints, including WebSocket upgrades"
    )]
    pub http_listen_addr: String,
    #[arg(
        value_name = super::value_kind::ADDR,
        long = "endpoint-https-listen-addr",
        env = "NERVIX_ENDPOINT_HTTPS_LISTEN_ADDR",
        default_value = "0.0.0.0:8443",
        help = "HTTPS listen address for graph endpoints, including secure WebSocket upgrades"
    )]
    pub https_listen_addr: String,
    #[arg(
        value_name = super::value_kind::ADDR,
        long,
        env = "NERVIX_OBSERVABILITY_LISTEN_ADDR",
        default_value = "0.0.0.0:9090"
    )]
    pub observability_listen_addr: String,
    /// The OpenTelemetry collector the node exports its own traces to over OTLP gRPC, such as
    /// `http://collector:4317`. Without it the node exports no traces.
    #[arg(
        value_name = super::value_kind::URL,
        long = "node-trace-export-otlp-endpoint",
        env = "NERVIX_NODE_TRACE_EXPORT_OTLP_ENDPOINT"
    )]
    pub otel_otlp_endpoint: Option<String>,
    /// The OpenTelemetry service name the node's exported traces carry.
    #[arg(
        value_name = super::value_kind::NAME,
        long = "node-trace-export-service-name",
        env = "NERVIX_NODE_TRACE_EXPORT_SERVICE_NAME",
        default_value = "nervix"
    )]
    pub otel_service_name: String,
    #[arg(
        value_name = super::value_kind::ADDR,
        long,
        env = "NERVIX_WEB_CONSOLE_LISTEN_ADDR",
        default_value = "0.0.0.0:47420"
    )]
    pub web_console_listen_addr: String,
    #[arg(value_name = super::value_kind::ADDR, long, env = "NERVIX_WEB_CONSOLE_ADVERTISE_ADDR")]
    pub web_console_advertise_addr: Option<String>,
    #[arg(value_name = super::value_kind::ADDR, long, env = "NERVIX_WEB_CONSOLE_HTTPS_LISTEN_ADDR")]
    pub web_console_https_listen_addr: Option<String>,
    #[arg(
        value_name = super::value_kind::PATH,
        long,
        env = "NERVIX_WEB_CONSOLE_TLS_CERT",
        help = "PEM certificate chain the web console's HTTPS listener presents; read at startup \
                and again on each SIGHUP file reload"
    )]
    pub web_console_tls_cert: Option<PathBuf>,
    #[arg(
        value_name = super::value_kind::PATH,
        long,
        env = "NERVIX_WEB_CONSOLE_TLS_KEY",
        help = "Matching PEM private key for the web console certificate; read at startup and \
                again on each SIGHUP file reload"
    )]
    pub web_console_tls_key: Option<PathBuf>,
    #[arg(value_name = super::value_kind::NAME, long, env = "NERVIX_CLUSTER_ID", default_value = "default")]
    pub cluster_id: String,
    #[arg(value_name = super::value_kind::NAME, long, env = "NERVIX_NODE_ID")]
    pub node_id: ClusterNodeName,
    /// Read as text and validated when the identity is resolved, so a refused tag ends the process
    /// as every other option relationship does.
    #[arg(
        value_name = super::value_kind::TAGS,
        long = NODE_TAGS_OPTION,
        env = "NERVIX_NODE_TAGS",
        value_delimiter = ',',
        help = "A tag this node carries in its record, as key=value; repeatable or comma-separated. \
                A key starts with a lower-case letter or a digit and holds lower-case letters, \
                digits, '.', '_' and '-', at most 63 bytes; a value is 1 to 255 bytes of printable \
                text without a comma; at most 64 tags, each key once"
    )]
    pub node_tags: Vec<String>,
    #[arg(
        value_name = super::value_kind::ADDR,
        long = "client-session-grpc-server-http-advertise-addr",
        env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_ADVERTISE_ADDR",
        help = "Plaintext HTTP/2 address advertised to native session clients"
    )]
    pub grpc_advertise_addr: Option<String>,
    #[arg(value_name = super::value_kind::ADDR, long, env = "NERVIX_INTERCONNECT_LISTEN_ADDR")]
    pub interconnect_listen_addr: Option<String>,
    #[arg(value_name = super::value_kind::ADDR, long, env = "NERVIX_INTERCONNECT_ADVERTISE_ADDR")]
    pub interconnect_advertise_addr: Option<String>,
    #[arg(
        value_name = super::value_kind::PATH,
        long,
        env = "NERVIX_INTERCONNECT_TLS_CA",
        help = "PEM CA certificates the interconnect trusts, for its peers and for this node's \
                own chain; read at startup and again on each SIGHUP file reload"
    )]
    pub interconnect_tls_ca: PathBuf,
    #[arg(
        value_name = super::value_kind::PATH,
        long,
        env = "NERVIX_INTERCONNECT_TLS_CERT",
        help = "PEM certificate of this node on the interconnect, followed by its intermediates; \
                read at startup and again on each SIGHUP file reload"
    )]
    pub interconnect_tls_cert: PathBuf,
    #[arg(
        value_name = super::value_kind::PATH,
        long,
        env = "NERVIX_INTERCONNECT_TLS_KEY",
        help = "PEM private key of this node's interconnect certificate; read at startup and \
                again on each SIGHUP file reload"
    )]
    pub interconnect_tls_key: PathBuf,
    #[arg(long, env = "NERVIX_ALLOW_BOOTSTRAP", default_value_t = false)]
    pub allow_bootstrap: bool,
    /// The user this node creates with `--initial-user-password` when no user of that name exists.
    #[arg(
        value_name = super::value_kind::NAME,
        long = "initial-user-name",
        env = "NERVIX_INITIAL_USER_NAME",
        default_value = DEFAULT_USER
    )]
    pub default_user: String,
    /// The password of the initial user, which this node creates while that user does not exist.
    #[arg(
        value_name = super::value_kind::PASSWORD,
        long = "initial-user-password",
        env = "NERVIX_INITIAL_USER_PASSWORD",
        hide_env_values = true
    )]
    pub init_default_user_password: Option<String>,
    #[arg(value_name = super::value_kind::ADDR, long, env = "NERVIX_CLUSTER_BOOTSTRAP_HOST")]
    pub cluster_bootstrap_host: Option<String>,
    #[arg(
        value_name = super::value_kind::PATH,
        long,
        env = "NERVIX_STORAGE_KEYS_FILE",
        conflicts_with = "storage_keys",
        help = "A storage key document file, read with every secret file it references at \
                startup and again on each SIGHUP file reload; the node runs without storage \
                keys when neither this nor --storage-keys is given"
    )]
    pub storage_keys_file: Option<PathBuf>,
    #[arg(
        value_name = super::value_kind::JSON,
        long,
        env = "NERVIX_STORAGE_KEYS",
        hide_env_values = true,
        help = "A storage key document given inline, fixed until the node restarts, whose secret \
                files each SIGHUP file reload reads again; a command line or environment value \
                may be visible to other processes, so prefer --storage-keys-file"
    )]
    pub storage_keys: Option<String>,
    #[arg(
        value_name = super::value_kind::PATH,
        long,
        env = "NERVIX_DNS_RESOLVER_CONFIG",
        default_value = nervix_dns::SYSTEM_RESOLVER_CONFIGURATION,
        help = "A resolv.conf-format file naming the name servers, search list and options the \
                node's resolver uses for peers, connectors and sessions; read at startup and \
                again on each SIGHUP file reload"
    )]
    pub dns_resolver_config: PathBuf,
    #[arg(
        value_name = super::value_kind::PATH,
        long,
        env = "NERVIX_DNS_HOSTS_FILE",
        default_value = nervix_dns::SYSTEM_HOSTS_FILE,
        help = "A hosts-format file consulted before DNS; read at startup and again on each \
                SIGHUP file reload"
    )]
    pub dns_hosts_file: PathBuf,
    #[arg(
        value_name = super::value_kind::ADDR,
        long = "dns-name-server",
        env = "NERVIX_DNS_NAME_SERVER",
        value_delimiter = ',',
        help = "A name server address with its port, replacing the resolver configuration's name \
                servers; repeatable or comma-separated"
    )]
    pub dns_name_servers: Vec<SocketAddr>,
    /// The directory of this node's stores and resources: its node database, the consensus
    /// database beneath it and its resource versions.
    #[arg(
        value_name = super::value_kind::PATH,
        long = "node-data-directory",
        env = "NERVIX_NODE_DATA_DIRECTORY",
        default_value = "./.nervix-db"
    )]
    pub db_path: String,
    #[arg(
        value_name = super::value_kind::PATH,
        long = "node-temp-directory",
        env = "NERVIX_NODE_TEMP_DIRECTORY",
        default_value = crate::runtime::DEFAULT_TEMP_DIR,
        help = "Directory used for local temporary files such as Iceberg emitter staging"
    )]
    pub temp_dir: PathBuf,
}

/// Where the node's interconnect listens and the endpoint it advertises to its peers.
struct InterconnectAddresses {
    listen_addr: SocketAddr,
    advertise_addr: NodeEndpoint,
}

impl InterconnectAddresses {
    /// The addresses the options give, or those derived from the session's: the interconnect
    /// listens beside the session address and advertises the port after the session's advertised
    /// one.
    fn resolve(
        listen_addr: Option<&str>,
        advertise_addr: Option<&str>,
        session_addr: SocketAddr,
        session_advertise_addr: &NodeEndpoint,
    ) -> Result<Self, Report<AppError>> {
        let listen_addr = match listen_addr {
            Some(addr) => addr
                .parse::<SocketAddr>()
                .change_context(AppError::ParseInterconnectListenAddress)?,
            None => cluster::derive_peer_addr(session_addr)
                .ok_or_else(|| Report::new(AppError::DeriveInterconnectAddress))?,
        };
        let advertise_addr = match advertise_addr {
            Some(addr) => addr.parse::<NodeEndpoint>().map_err(|error| {
                Report::new(AppError::ParseInterconnectAdvertiseAddress).attach_printable(error)
            })?,
            None => {
                let port = session_advertise_addr
                    .port()
                    .checked_add(1)
                    .ok_or_else(|| Report::new(AppError::DeriveInterconnectAddress))?;
                session_advertise_addr.with_port(port)
            }
        };
        Ok(Self {
            listen_addr,
            advertise_addr,
        })
    }
}

impl TryFrom<NodeArgs> for NodeIdentity {
    type Error = Report<AppError>;

    fn try_from(args: NodeArgs) -> Result<Self, Self::Error> {
        let addr = args
            .addr
            .parse::<SocketAddr>()
            .change_context(AppError::ParseAddress)?;
        let grpc_https_listen_addr = args
            .grpc_https_listen_addr
            .as_deref()
            .map(|addr| {
                addr.parse::<SocketAddr>()
                    .change_context(AppError::ParseGrpcHttpsListenAddress)
            })
            .transpose()?;
        let grpc_advertise_addr = match args.grpc_advertise_addr.as_deref() {
            Some(addr) => addr.parse::<NodeEndpoint>().map_err(|error| {
                Report::new(AppError::ParseGrpcAdvertiseAddress).attach_printable(error)
            })?,
            None => addr.into(),
        };
        let grpc_https_advertise_addr = args
            .grpc_https_advertise_addr
            .as_deref()
            .map(|addr| {
                addr.parse::<NodeEndpoint>().map_err(|error| {
                    Report::new(AppError::ParseGrpcHttpsAdvertiseAddress).attach_printable(error)
                })
            })
            .transpose()?;
        let grpc_transport = match args.grpc_mode {
            InternalTransportMode::Http => {
                if args.grpc_tls_cert.is_some() || args.grpc_tls_key.is_some() {
                    return Err(Report::new(AppError::GrpcTlsRequiresHttps));
                }
                GrpcTransport::Http
            }
            InternalTransportMode::Https => GrpcTransport::Https {
                listen_addr: grpc_https_listen_addr
                    .ok_or_else(|| Report::new(AppError::MissingGrpcHttpsListenAddress))?,
                advertise_addr: grpc_https_advertise_addr
                    .ok_or_else(|| Report::new(AppError::MissingGrpcHttpsAdvertiseAddress))?,
                certificate: args
                    .grpc_tls_cert
                    .ok_or_else(|| Report::new(AppError::MissingGrpcTlsCertificate))?,
                private_key: args
                    .grpc_tls_key
                    .ok_or_else(|| Report::new(AppError::MissingGrpcTlsPrivateKey))?,
            },
        };
        let http_listen_addr = args
            .http_listen_addr
            .parse::<SocketAddr>()
            .change_context(AppError::ParseHttpListenAddress)?;
        let https_listen_addr = args
            .https_listen_addr
            .parse::<SocketAddr>()
            .change_context(AppError::ParseHttpsListenAddress)?;
        let observability_listen_addr = args
            .observability_listen_addr
            .parse::<SocketAddr>()
            .change_context(AppError::ParseObservabilityListenAddress)?;
        let trace_collector = match args.otel_otlp_endpoint.as_deref() {
            Some(endpoint) => Some(TraceCollector::new(endpoint, args.otel_service_name)?),
            None => None,
        };
        let web_console_listen_addr = args
            .web_console_listen_addr
            .parse::<SocketAddr>()
            .change_context(AppError::ParseWebConsoleListenAddress)?;
        let web_console_advertise_addr = args
            .web_console_advertise_addr
            .as_deref()
            .map(|addr| {
                addr.parse::<NodeEndpoint>().map_err(|error| {
                    Report::new(AppError::ParseWebConsoleAdvertiseAddress).attach_printable(error)
                })
            })
            .transpose()?;
        let web_console_https_listen_addr = args
            .web_console_https_listen_addr
            .as_deref()
            .map(|addr| {
                addr.parse::<SocketAddr>()
                    .change_context(AppError::ParseWebConsoleHttpsListenAddress)
            })
            .transpose()?;
        let interconnect = InterconnectAddresses::resolve(
            args.interconnect_listen_addr.as_deref(),
            args.interconnect_advertise_addr.as_deref(),
            addr,
            &grpc_advertise_addr,
        )?;
        // An empty list is how the command line says no server was named, so the resolver
        // configuration's own servers apply.
        let name_servers = if args.dns_name_servers.is_empty() {
            NameServers::ResolverConfiguration
        } else {
            NameServers::Explicit(args.dns_name_servers)
        };
        let dns = DnsConfiguration {
            resolver_configuration: args.dns_resolver_config,
            hosts_file: args.dns_hosts_file,
            name_servers,
        };
        let storage_keys =
            StorageKeySource::from_options(args.storage_keys_file, args.storage_keys);
        let tags = NodeTags::from_assignments(args.node_tags.iter().map(String::as_str))
            .change_context(AppError::InvalidNodeTags)?;
        nervix_interconnect::validate_cluster_id(&args.cluster_id)
            .change_context(AppError::InvalidClusterId)?;
        let init_default_user_password = args
            .init_default_user_password
            .map(nervix_models::UserPassword::try_from)
            .transpose()
            .change_context(AppError::InvalidInitialUserPassword)?;
        Ok(Self::builder()
            .addr(addr)
            .grpc_transport(grpc_transport)
            .http_listen_addr(http_listen_addr)
            .https_listen_addr(https_listen_addr)
            .observability_listen_addr(observability_listen_addr)
            .trace_collector(trace_collector)
            .web_console_listen_addr(web_console_listen_addr)
            .web_console_advertise_addr(web_console_advertise_addr)
            .web_console_https_listen_addr(web_console_https_listen_addr)
            .web_console_tls_cert(args.web_console_tls_cert)
            .web_console_tls_key(args.web_console_tls_key)
            .cluster_id(args.cluster_id)
            .node_id(args.node_id)
            .tags(tags)
            .grpc_advertise_addr(grpc_advertise_addr)
            .interconnect_listen_addr(interconnect.listen_addr)
            .interconnect_advertise_addr(interconnect.advertise_addr)
            .interconnect_tls_ca(args.interconnect_tls_ca)
            .interconnect_tls_cert(args.interconnect_tls_cert)
            .interconnect_tls_key(args.interconnect_tls_key)
            .allow_bootstrap(args.allow_bootstrap)
            .default_user(args.default_user)
            .init_default_user_password(init_default_user_password)
            .cluster_bootstrap_host(args.cluster_bootstrap_host)
            .dns(dns)
            .db_path(PathBuf::from(args.db_path))
            .temp_dir(args.temp_dir)
            .storage_keys(storage_keys)
            .build())
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;

    use super::*;

    fn session() -> (SocketAddr, NodeEndpoint) {
        let addr = "127.0.0.1:47391"
            .parse::<SocketAddr>()
            .expect("a literal socket address");
        (addr, NodeEndpoint::new("node-1.internal", 47391))
    }

    fn refusal(resolved: Result<InterconnectAddresses, Report<AppError>>) -> Report<AppError> {
        match resolved {
            Ok(_) => panic!("the interconnect addresses resolved"),
            Err(report) => report,
        }
    }

    #[test]
    fn the_interconnect_takes_the_addresses_it_is_given() {
        let (addr, advertised) = session();
        let resolved = InterconnectAddresses::resolve(
            Some("0.0.0.0:7000"),
            Some("peer.example:7001"),
            addr,
            &advertised,
        )
        .expect("given addresses resolve");
        assert_eq!(
            resolved.listen_addr,
            "0.0.0.0:7000".parse::<SocketAddr>().expect("a literal")
        );
        assert_eq!(
            resolved.advertise_addr,
            NodeEndpoint::new("peer.example", 7001)
        );
    }

    #[test]
    fn the_interconnect_listens_and_advertises_the_port_after_the_session_s() {
        let (addr, advertised) = session();
        let resolved = InterconnectAddresses::resolve(None, None, addr, &advertised)
            .expect("derived addresses resolve");
        assert_eq!(
            resolved.listen_addr,
            "127.0.0.1:47392".parse::<SocketAddr>().expect("a literal")
        );
        assert_eq!(
            resolved.advertise_addr,
            NodeEndpoint::new("node-1.internal", 47392)
        );
    }

    #[test]
    fn each_interconnect_address_that_cannot_be_read_or_derived_is_refused() {
        let (addr, advertised) = session();
        assert!(matches!(
            refusal(InterconnectAddresses::resolve(
                Some("not an address"),
                None,
                addr,
                &advertised
            ))
            .current_context(),
            AppError::ParseInterconnectListenAddress
        ));
        assert!(matches!(
            refusal(InterconnectAddresses::resolve(
                None,
                Some("no port"),
                addr,
                &advertised
            ))
            .current_context(),
            AppError::ParseInterconnectAdvertiseAddress
        ));
        let last_port = "127.0.0.1:65535"
            .parse::<SocketAddr>()
            .expect("a literal socket address");
        assert!(matches!(
            refusal(InterconnectAddresses::resolve(
                None,
                Some("peer.example:7001"),
                last_port,
                &advertised
            ))
            .current_context(),
            AppError::DeriveInterconnectAddress
        ));
        assert!(matches!(
            refusal(InterconnectAddresses::resolve(
                Some("0.0.0.0:7000"),
                None,
                addr,
                &NodeEndpoint::new("node-1.internal", u16::MAX)
            ))
            .current_context(),
            AppError::DeriveInterconnectAddress
        ));
    }

    /// The command-line form of a node, as a server's start reads it.
    #[derive(clap::Parser)]
    struct TestCommandLine {
        #[command(flatten)]
        node: NodeArgs,
    }

    fn node_identity_of(cluster_id: &str) -> Result<NodeIdentity, Report<AppError>> {
        let command_line = TestCommandLine::try_parse_from([
            "nervix",
            "--node-id=node-1",
            "--interconnect-tls-ca=ca.pem",
            "--interconnect-tls-cert=cert.pem",
            "--interconnect-tls-key=key.pem",
            &format!("--cluster-id={cluster_id}"),
        ])
        .expect("the command line parses");
        NodeIdentity::try_from(command_line.node)
    }

    #[test]
    fn a_cluster_identifier_of_up_to_128_bytes_is_accepted() {
        for cluster_id in ["default", "c", &"x".repeat(128)] {
            let identity = node_identity_of(cluster_id).expect("the identifier is accepted");
            assert_eq!(identity.cluster_id, cluster_id);
        }
    }

    #[test]
    fn a_cluster_identifier_that_is_empty_or_longer_is_refused_before_anything_starts() {
        for (cluster_id, reason) in [
            (String::new(), "cluster identifier must not be empty"),
            (
                "x".repeat(129),
                "cluster identifier is 129 bytes, above the 128 bytes it may have",
            ),
        ] {
            let error = node_identity_of(&cluster_id).expect_err("the identifier is refused");
            assert!(matches!(
                error.current_context(),
                AppError::InvalidClusterId
            ));
            assert!(format!("{error:?}").contains(reason));
        }
    }

    fn storage_key_source_of(extra: &[&str]) -> Result<StorageKeySource, clap::Error> {
        let mut arguments = vec![
            "nervix",
            "--node-id=node-1",
            "--interconnect-tls-ca=ca.pem",
            "--interconnect-tls-cert=cert.pem",
            "--interconnect-tls-key=key.pem",
        ];
        arguments.extend_from_slice(extra);
        let command_line = TestCommandLine::try_parse_from(arguments)?;
        let identity =
            NodeIdentity::try_from(command_line.node).expect("the remaining options are valid");
        Ok(identity.storage_keys)
    }

    #[test]
    fn a_node_reads_its_storage_keys_from_one_source_and_never_prints_an_inline_document() {
        assert!(matches!(
            storage_key_source_of(&[]),
            Ok(StorageKeySource::None)
        ));
        let file = storage_key_source_of(&["--storage-keys-file=/etc/nervix/keys.json"])
            .expect("a document file is accepted");
        assert_eq!(format!("{file:?}"), "File(\"/etc/nervix/keys.json\")");
        let inline = storage_key_source_of(&["--storage-keys={\"scope\": \"secret-scope\"}"])
            .expect("an inline document is accepted");
        assert!(matches!(inline, StorageKeySource::Inline(_)));
        assert_eq!(format!("{inline:?}"), "Inline(redacted)");
        assert_eq!(inline.described(), "inline (redacted)");
        let both = storage_key_source_of(&[
            "--storage-keys-file=/etc/nervix/keys.json",
            "--storage-keys={}",
        ]);
        assert!(both.is_err(), "the two sources exclude each other");
    }
}

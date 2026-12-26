//! The conversion of a Redis client and subscription to what the connector opens and runs.
//!
//! Outside the layer order: a test harness.
//!
//! - **Owns.** Generated clients and subscriptions, the entries that declare them, and the complete
//!   settings their conversion must yield.
//! - **Depends on.** Bolero, the `url` crate, the driver's connection settings, and the connector's
//!   production readers.
//! - **Must not know.** A server, a host, or the statements the entries come from.

use std::{
    net::{Ipv4Addr, Ipv6Addr},
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

use meticulous::ResultExt as _;
use nervix_connector::ClientConfigReader;
use nervix_connector_redis_declarations::RedisDeclarations;
use nervix_models::{
    ClientConfigEntry, DEFAULT_CONNECT_TIMEOUT, RedisChannelName, RedisChannelPattern,
    RedisSubscriptionTarget,
};
use redis::{ConnectionAddr, ProtocolVersion};
use url::Url;

use super::{RedisPubSubIngestorPlan, SubscriptionBounds};
use crate::{
    connection::{DeclaredServer, tests::entry},
    pubsub::RedisPoolLifetimes,
    validate_client_configuration,
};

/// The characters generated credentials, channels and patterns are written from. Percent signs are
/// left out, because the URL writer takes one to begin an encoded byte.
const TEXT: [char; 16] = [
    'a', 'Z', '0', '.', '*', '{', '}', '/', '@', ':', '#', '?', ' ', '&', 'é', '☃',
];

/// The characters a generated host label is written from.
const LABEL: [char; 5] = ['a', 'z', '0', '7', '-'];

/// The port a Redis address names when it writes none.
const DEFAULT_PORT: u16 = 6379;

/// Text of one to eight characters.
#[derive(Debug, bolero::TypeGenerator)]
struct Text(#[generator(bolero::generator::produce_with::<Vec<u8>>().len(1_usize..=8))] Vec<u8>);

impl Text {
    fn drawn(&self, alphabet: &[char]) -> String {
        let mut drawn = String::new();
        for byte in &self.0 {
            let index = usize::from(*byte) % alphabet.len();
            drawn.push(alphabet[index]);
        }
        drawn
    }
}

#[derive(Clone, Copy, Debug, bolero::TypeGenerator)]
enum Scheme {
    Redis,
    Valkey,
    Rediss,
    Valkeys,
}

impl Scheme {
    fn name(self) -> &'static str {
        match self {
            Self::Redis => "redis",
            Self::Valkey => "valkey",
            Self::Rediss => "rediss",
            Self::Valkeys => "valkeys",
        }
    }

    fn is_secure(self) -> bool {
        match self {
            Self::Redis | Self::Valkey => false,
            Self::Rediss | Self::Valkeys => true,
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
enum Host {
    Name { label: Text, parent: Option<Text> },
    Ipv4(u32),
    Ipv6(u128),
}

impl Host {
    /// The host as the connection names it.
    fn named(&self) -> String {
        match self {
            Self::Name { label, parent } => {
                let label = label.drawn(&LABEL);
                match parent {
                    Some(parent) => format!("{label}.{}", parent.drawn(&LABEL)),
                    None => label,
                }
            }
            Self::Ipv4(address) => Ipv4Addr::from(*address).to_string(),
            Self::Ipv6(address) => Ipv6Addr::from(*address).to_string(),
        }
    }

    /// The host as an address writes it.
    fn written(&self) -> String {
        match self {
            Self::Name { .. } | Self::Ipv4(_) => self.named(),
            Self::Ipv6(_) => format!("[{}]", self.named()),
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
enum Target {
    Channel(Text),
    Pattern(Text),
}

impl Target {
    fn subscription(&self) -> RedisSubscriptionTarget {
        match self {
            Self::Channel(name) => RedisSubscriptionTarget::Channel(
                RedisChannelName::parse(&name.drawn(&TEXT))
                    .assured("a short nonempty text is a channel name"),
            ),
            Self::Pattern(pattern) => RedisSubscriptionTarget::Pattern(
                RedisChannelPattern::parse(&pattern.drawn(&TEXT))
                    .assured("a short nonempty text is a channel pattern"),
            ),
        }
    }
}

/// One Redis client and one subscription through it, as their statements declare them.
#[derive(Debug, bolero::TypeGenerator)]
struct Declaration {
    scheme: Scheme,
    host: Host,
    port: Option<NonZeroU16>,
    username: Option<Text>,
    password: Option<Text>,
    database: Option<u16>,
    resp3: Option<bool>,
    tls_ca_file: Option<Text>,
    connect_timeout_ms: Option<NonZeroU32>,
    idle_timeout_ms: NonZeroU32,
    max_message_size: NonZeroU32,
    pool_idle_timeout_ms: Option<NonZeroU32>,
    pool_max_lifetime_ms: Option<NonZeroU32>,
    target: Target,
}

/// The duration a client's key states in milliseconds, or `omitted` without the key.
fn milliseconds(declared: Option<NonZeroU32>, omitted: Duration) -> Duration {
    match declared {
        Some(count) => Duration::from_millis(u64::from(count.get())),
        None => omitted,
    }
}

impl Declaration {
    fn addr(&self) -> String {
        let written = format!("{}://{}", self.scheme.name(), self.host.written());
        let mut addr = Url::parse(&written).assured("a scheme and a host are a URL");
        addr.set_port(self.port.map(NonZeroU16::get))
            .assured("a URL with a host takes a port");
        if let Some(username) = &self.username {
            addr.set_username(&username.drawn(&TEXT))
                .assured("a URL with a host takes a username");
        }
        if let Some(password) = &self.password {
            addr.set_password(Some(&password.drawn(&TEXT)))
                .assured("a URL with a host takes a password");
        }
        if let Some(database) = self.database {
            addr.set_path(&format!("/{database}"));
        }
        if let Some(resp3) = self.resp3 {
            let protocol = if resp3 { "resp3" } else { "resp2" };
            addr.query_pairs_mut().append_pair("protocol", protocol);
        }
        addr.to_string()
    }

    fn entries(&self) -> Vec<ClientConfigEntry> {
        let mut entries = vec![
            entry("addr", &self.addr()),
            entry("idle_timeout_ms", &self.idle_timeout_ms.to_string()),
            entry("max_message_size", &self.max_message_size.to_string()),
        ];
        if let Some(file) = &self.tls_ca_file {
            entries.push(entry("tls_ca_file", &file.drawn(&TEXT)));
        }
        for (key, declared) in [
            ("connect_timeout_ms", self.connect_timeout_ms),
            ("pool_idle_timeout_ms", self.pool_idle_timeout_ms),
            ("pool_max_lifetime_ms", self.pool_max_lifetime_ms),
        ] {
            if let Some(count) = declared {
                entries.push(entry(key, &count.to_string()));
            }
        }
        entries
    }

    /// The address every connection of the client reaches.
    fn address(&self) -> ConnectionAddr {
        let host = self.host.named();
        let port = match self.port {
            Some(port) => port.get(),
            None => DEFAULT_PORT,
        };
        if self.scheme.is_secure() {
            ConnectionAddr::TcpTls {
                host,
                port,
                insecure: false,
                tls_params: None,
            }
        } else {
            ConnectionAddr::Tcp(host, port)
        }
    }

    /// The plan keeps the declared entries and subscription whole, and both directions read exactly
    /// the declared client from them.
    fn check(&self) {
        let entries = self.entries();
        let subscription = self.target.subscription();
        validate_client_configuration(&entries).assured("the generated client is valid");

        let plan = RedisPubSubIngestorPlan::new(entries.clone(), subscription.clone());
        assert_eq!(plan.config, entries);
        assert_eq!(plan.subscription, subscription);

        let server = DeclaredServer::read(&plan.config).assured("the generated client is valid");
        assert_eq!(server.connection.addr(), &self.address());
        let settings = server.connection.redis_settings();
        let username = self.username.as_ref().map(|text| text.drawn(&TEXT));
        assert_eq!(settings.username(), username.as_deref());
        let password = self.password.as_ref().map(|text| text.drawn(&TEXT));
        assert_eq!(settings.password(), password.as_deref());
        let database = match self.database {
            Some(database) => i64::from(database),
            None => 0,
        };
        assert_eq!(settings.db(), database);
        let protocol = match self.resp3 {
            Some(true) => ProtocolVersion::RESP3,
            Some(false) | None => ProtocolVersion::RESP2,
        };
        assert_eq!(settings.protocol(), protocol);
        assert_eq!(
            server.connect_timeout.bound(),
            milliseconds(self.connect_timeout_ms, DEFAULT_CONNECT_TIMEOUT)
        );

        let bounds =
            SubscriptionBounds::read(&plan.config).assured("the generated bounds are valid");
        assert_eq!(
            bounds.idle_timeout.bound(),
            milliseconds(Some(self.idle_timeout_ms), Duration::ZERO)
        );
        assert_eq!(
            bounds.max_message_size.to_string(),
            self.max_message_size.to_string()
        );

        let lifetimes = RedisPoolLifetimes::read(ClientConfigReader::for_connector::<
            RedisDeclarations,
        >(&entries))
        .assured("the generated lifetimes are valid");
        assert_eq!(
            lifetimes.idle,
            milliseconds(self.pool_idle_timeout_ms, Duration::from_secs(10 * 60))
        );
        assert_eq!(
            lifetimes.maximum,
            milliseconds(self.pool_max_lifetime_ms, Duration::from_secs(30 * 60))
        );
    }
}

#[test]
fn bolero_a_client_and_its_subscription_convert_to_exactly_what_they_declare() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .with_type::<Declaration>()
        .for_each(Declaration::check);
}

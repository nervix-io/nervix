//! Names, string literals, durations and byte sizes as Plexus and the vocabulary hold them.

use std::{fmt::Debug, num::NonZeroU64, str::FromStr};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BuiltinFunctionName, ClientName, ClusterNodeName, CodecName, CorrelatorName, DeduplicatorName,
    DomainClockPeriod, DomainClockSkew, DomainName, DotPolicy, EmitterName, EndpointName,
    FieldName, GeneratorName, InferencerName, IngestorName, JunctionName, LookupName, ModelName,
    ParametrizerName, PlacementName, ReingestorName, RelayName, ReordererName,
    RequestedResourceVersion, ResourceName, SchemaName, SignalingProtocolName, SubscriptionName,
    UdfName, UserName, VhostName, WasmProcessorName, WindowProcessorName, WireSchemaName,
};

use crate::{Arbitrary, Domain};

/// The longest name the vocabulary accepts, in bytes. It mirrors the bound every name type
/// enforces; a generated name past it fails to parse, loudly, the moment the two disagree.
const NAME_BYTES: u64 = 128;

/// The characters a generated name continues with after its keyword-proof head.
const NAME_TAIL: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789_";

/// Every character the name rule admits once a name is parsed, apart from a dot, which only some
/// kinds of name admit.
const RULE_CHARACTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-_~";

/// Whole names that meet the separators, prefixes and path segments a stored key or a resource
/// directory writes them between: dot-only segments, a staging directory's spelling, and names
/// that are nothing but a delimiter or a digit. Those holding a dot are skipped for a kind of name
/// that refuses one.
const DELIMITER_NAMES: [&str; 12] = [
    ".",
    "..",
    "...",
    ".1.staging",
    ".staging",
    "a.",
    ".a",
    "-",
    "~",
    "_",
    "0",
    "9-",
];

/// Every keyword Plexus reads, statement and expression keywords alike, spelled as a name spells it:
/// in lower case. `nervix-plexus` checks this list against the one lexer's keyword set, so a keyword
/// the language adds is generated as a name as soon as it exists.
pub const KEYWORDS: [&str; 620] = [
    "disable",
    "enable",
    "severity_text",
    "severity_number",
    "trace_id",
    "span_id",
    "parent_span_id",
    "name",
    "kind",
    "start_time",
    "end_time",
    "status_code",
    "status_message",
    "value",
    "count",
    "bucket_counts",
    "explicit_bounds",
    "headers",
    "secret",
    "exposition",
    "help",
    "counter",
    "series",
    "buckets",
    "create",
    "delete",
    "add",
    "alter",
    "drop",
    "rename",
    "cordon",
    "uncordon",
    "drain",
    "rebind",
    "relocate",
    "relocation",
    "use",
    "list",
    "attach",
    "detach",
    "begin",
    "start",
    "stop",
    "sync",
    "durable",
    "owner",
    "replicas",
    "enforce",
    "cancel",
    "describe",
    "lookup",
    "upload",
    "backup",
    "restore",
    "resume",
    "respond",
    "existing",
    "dry",
    "run",
    "resource",
    "resources",
    "show",
    "if",
    "exists",
    "cluster",
    "license",
    "status",
    "node",
    "nodes",
    "version",
    "paced",
    "unpaced",
    "domain",
    "domains",
    "clock",
    "transaction",
    "transactions",
    "operations",
    "operation",
    "placement",
    "placements",
    "rank",
    "require",
    "prefer",
    "suggest",
    "preferences",
    "follow",
    "onto",
    "colocation",
    "separation",
    "neutral",
    "any",
    "user",
    "password",
    "user_password_pbkdf2_iterations",
    "period",
    "skew",
    "intersection",
    "at",
    "now",
    "time",
    "rate",
    "burst",
    "timestamp",
    "session",
    "subscription",
    "owned",
    "provisioned",
    "shared",
    "key_shared",
    "failover",
    "exclusive",
    "vhost",
    "endpoint",
    "signaling",
    "protocol",
    "generator",
    "inferencer",
    "wasm",
    "reingestor",
    "reorderer",
    "on",
    "connect",
    "message",
    "input",
    "branch",
    "branches",
    "parametrizer",
    "error",
    "ignore",
    "log",
    "rethrow",
    "rejected",
    "validation",
    "evaluation",
    "destination",
    "refused",
    "failed",
    "unavailable",
    "throttled",
    "interrupted",
    "internal",
    "preserve",
    "reset",
    "in",
    "sensitive",
    "parametrized",
    "unparametrized",
    "path",
    "method",
    "without",
    "body",
    "http",
    "websockets",
    "kafka_broker",
    "addresses",
    "with",
    "materialized",
    "state",
    "source",
    "last",
    "tls",
    "outward_tls_cipher_suites",
    "outward_tls_key_exchange_groups",
    "jaq",
    "transformations",
    "ingestion",
    "emitting",
    "strict",
    "loose",
    "json",
    "jsonl",
    "yaml",
    "toml",
    "xml",
    "avro",
    "cbor",
    "raw",
    "protobuf",
    "wire",
    "schema",
    "field",
    "codec",
    "ingestor",
    "ingestors",
    "into",
    "relay",
    "route",
    "processor",
    "window",
    "junction",
    "deduplicator",
    "correlator",
    "decode",
    "using",
    "from",
    "left",
    "right",
    "rfc3339",
    "base64",
    "iso8601",
    "nanos",
    "micros",
    "millis",
    "seconds",
    "round",
    "ceil",
    "floor",
    "fixed",
    "point",
    "file",
    "files",
    "include",
    "includes",
    "working",
    "released",
    "retained",
    "inputs",
    "inner_input",
    "inner_output",
    "dense",
    "tensor",
    "hash",
    "key",
    "kafka",
    "pulsar",
    "clickhouse",
    "bigquery",
    "dataset",
    "project",
    "write_endpoint",
    "elasticsearch",
    "index",
    "document",
    "postgres",
    "mysql",
    "mongodb",
    "snowflake",
    "s3",
    "gcs",
    "azure_blob",
    "iceberg",
    "iceberg_rest",
    "prometheus",
    "mqtt",
    "nats",
    "rabbitmq",
    "redis",
    "pubsub",
    "zeromq",
    "sqs",
    "sentry",
    "platform",
    "syslog",
    "otel",
    "logs",
    "traces",
    "metric",
    "attributes",
    "scope",
    "gauge",
    "sum",
    "histogram",
    "unit",
    "description",
    "monotonic",
    "delta",
    "cumulative",
    "collect",
    "collector",
    "event",
    "metrics",
    "push",
    "collection",
    "broker",
    "capacity",
    "ttl",
    "topic",
    "subject",
    "stream",
    "queue",
    "channel",
    "pattern",
    "request",
    "requests",
    "connection",
    "listener",
    "producer",
    "pull",
    "offset",
    "offsets",
    "limit",
    "consumer",
    "group",
    "instance",
    "instances",
    "partitions",
    "inherited",
    "evict",
    "lru",
    "clean",
    "persistent",
    "mandatory",
    "exchange",
    "routing",
    "retain",
    "qos",
    "mode",
    "quiesce",
    "pause",
    "suspend",
    "buffer",
    "overflow",
    "oldest",
    "newest",
    "reject",
    "after",
    "deliver",
    "delay",
    "reply",
    "id",
    "deduplication",
    "properties",
    "content_type",
    "content_encoding",
    "message_id",
    "correlation_id",
    "reply_to",
    "expiration",
    "priority",
    "app_id",
    "user_id",
    "message_expiry",
    "response_topic",
    "correlation_data",
    "ack",
    "no",
    "jetstream",
    "parallel",
    "sequential",
    "single",
    "batch",
    "fifo",
    "dynamic",
    "sample",
    "blocking",
    "dropping",
    "flush",
    "commit",
    "revert",
    "immediate",
    "retry",
    "response",
    "ok",
    "misconfigured",
    "xx",
    "policy",
    "backoff",
    "max",
    "fuel",
    "memory",
    "min",
    "query",
    "every",
    "each",
    "for",
    "set",
    "replace",
    "inherit",
    "except",
    "leak",
    "invoke",
    "output",
    "attached",
    "detached",
    "processed",
    "by",
    "sliding_window",
    "size",
    "pool",
    "step",
    "wide",
    "width",
    "duration",
    "filter",
    "where",
    "and",
    "or",
    "not",
    "true",
    "false",
    "case",
    "when",
    "then",
    "else",
    "end",
    "between",
    "is",
    "distinct",
    "cast",
    "try_cast",
    "try_parse",
    "json_value",
    "try_json_value",
    "json_exists",
    "avg",
    "mean",
    "deduplicate",
    "match",
    "correlate",
    "first",
    "all",
    "earliest",
    "latest",
    "correlation",
    "conflict",
    "send",
    "wait",
    "fail",
    "capture",
    "accept",
    "data",
    "format",
    "text",
    "required",
    "skip",
    "default",
    "emitter",
    "emitters",
    "encode",
    "emit",
    "to",
    "do",
    "update",
    "nothing",
    "timeout",
    "parse",
    "as",
    "messages",
    "oneof",
    "client",
    "type",
    "mount",
    "config",
    "table",
    "elements",
    "catalog",
    "namespace",
    "same",
    "location",
    "values",
    "optional",
    "string",
    "number",
    "integer",
    "array",
    "vec",
    "boolean",
    "null",
    "int",
    "long",
    "float",
    "double",
    "bytes",
    "map",
    "u8",
    "i8",
    "u16",
    "i16",
    "u32",
    "i32",
    "u64",
    "i64",
    "bool",
    "datetime",
    "decimal",
    "f32",
    "f64",
    "udf",
    "udfs",
    "args",
    "returns",
    "volatile",
    "code",
    "roto_0_13",
    "ownership_forced_recovery_budget",
    "ownership_handoff_poll_interval",
    "runtime_readiness_propagation_bound",
    "node_unavailability_timeout",
    "domain_drain_timeout",
    "entity_gate_deadline",
    "transaction_idle_timeout",
    "transaction_tombstone_retention",
    "transaction_max_statements",
    "transaction_max_source_bytes",
    "transaction_max_open",
    "command_retry_validity",
    "command_outcome_retention_capacity",
    "runtime_state_replica_count",
    "runtime_state_snapshot_interval",
    "resource_max_archive_bytes",
    "resource_max_extracted_bytes",
    "resource_max_file_count",
    "emitter_batch_max_messages",
    "client_producer_session_bytes",
    "client_consumer_session_bytes",
    "udf_code_bytes",
    "udf_compile_budget",
    "labels",
    "entity_labels_max_count",
    "entity_labels_max_key_bytes",
    "entity_labels_max_value_bytes",
    "entity_labels_max_bytes",
    "connector_http_request_max_header_bytes",
    "connector_http_request_max_header_fields",
    "endpoint_websocket_max_message_bytes",
    "endpoint_websocket_max_frame_bytes",
    "client_batch_rows",
    "metadata",
    "payload",
    "initialize",
    "save",
    "zeros",
    "per",
    "of",
    "partition",
    "transport",
    "activate",
    "refresh",
    "release",
    "rotate",
    "continuation",
    "ephemeral",
    "licensing_request_timeout",
    "licensing_retry_backoff_max",
    "licensing_stream_idle_timeout",
    "remote_ack_alive_interval",
    "remote_ack_sweep_interval",
    "remote_relay_total_timeout",
    "give",
    "up",
    "lost",
    "flight",
    "resend",
    "assume",
    "delivered",
    "access_key_id",
    "account",
    "account_key",
    "account_name",
    "addr",
    "allow_anonymous",
    "api_key_file",
    "auth_token",
    "authority_host",
    "bearer_token_file",
    "bind",
    "client_id",
    "client_region",
    "client_secret",
    "compression",
    "connect_timeout_ms",
    "credentials_file",
    "credentials_json",
    "database",
    "disable_config_load",
    "disable_ec2_metadata",
    "disable_vm_metadata",
    "dsn",
    "follow_redirects",
    "framing",
    "handshake_buffer_capacity",
    "handshake_timeout_ms",
    "http2_connection_window_bytes",
    "http2_stream_window_bytes",
    "idle_timeout_ms",
    "keep_alive_ms",
    "max_connections",
    "max_frame_size",
    "max_message_size",
    "max_packet_size",
    "max_pull_bytes",
    "nkey_seed",
    "no_ack_buffer_messages",
    "no_auth",
    "password_file",
    "path_style_access",
    "ping_interval_ms",
    "pool_acquire_timeout_ms",
    "pool_idle_timeout_ms",
    "pool_maintenance_interval_ms",
    "pool_max_lifetime_ms",
    "pool_test_before_acquire",
    "private_key_file",
    "proxy",
    "region",
    "role",
    "sas_token",
    "secret_access_key",
    "service_path",
    "session_token",
    "status_interval_ms",
    "tcp_keepalive_ms",
    "tenant_id",
    "timeout_ms",
    "tls_allow_insecure_connection",
    "tls_ca_file",
    "tls_cert_file",
    "tls_client_ca_file",
    "tls_hostname_verification_enabled",
    "tls_key_file",
    "token",
    "token_file",
    "uri",
    "username",
    "warehouse",
    "workload_service_account",
    "write_buffer_size",
    "users",
    "current",
];

/// The words Plexus reserves wherever it reads a relay, so a relay is never named by one.
const RESERVED_RELAY_WORDS: [&str; 2] = ["message", "branch"];

/// A kind of name the generators build, and the keyword spellings Plexus refuses for that kind.
pub trait GeneratedName: FromStr<Err: Debug> {
    /// The keywords Plexus refuses as a name of this kind. A name in the Plexus domain never spells one;
    /// the vocabulary holds them, and so does the vocabulary domain. Every such list holds at most
    /// a handful of words.
    const REFUSED_IN_PLEXUS: &'static [&'static str] = &[];

    /// Whether this kind of name may hold a dot, as the vocabulary declares it.
    const DOTS: DotPolicy;
}

/// Declares name kinds Plexus writes in every spelling a generated name takes, keywords included.
macro_rules! spelled_like_any_word {
    ($($name:ident),+ $(,)?) => {
        $(impl GeneratedName for $name {
            const DOTS: DotPolicy = $name::DOTS;
        })+
    };
}

spelled_like_any_word!(
    ParametrizerName,
    BuiltinFunctionName,
    ClientName,
    ClusterNodeName,
    CodecName,
    CorrelatorName,
    DeduplicatorName,
    DomainName,
    EmitterName,
    EndpointName,
    FieldName,
    GeneratorName,
    InferencerName,
    IngestorName,
    JunctionName,
    LookupName,
    ModelName,
    PlacementName,
    ReingestorName,
    ReordererName,
    ResourceName,
    SchemaName,
    SignalingProtocolName,
    SubscriptionName,
    UdfName,
    UserName,
    VhostName,
    WasmProcessorName,
    WindowProcessorName,
    WireSchemaName,
);

/// Plexus reads `message` and `branch` as the keywords of its scopes and clauses wherever it reads a
/// relay, so it refuses them as a relay's name.
impl GeneratedName for RelayName {
    const REFUSED_IN_PLEXUS: &'static [&'static str] = &RESERVED_RELAY_WORDS;
    const DOTS: DotPolicy = RelayName::DOTS;
}

/// Pieces a generated string is assembled from. Beside plain text they hold every character the
/// Plexus lexer treats specially: both quote styles, the dollar-quote delimiters a renderer picks
/// and prefixes of them, backslashes and the escapes they could start, line breaks, a comma and
/// braces that separate configuration entries, and text outside ASCII, including a combining mark
/// and characters Unicode classes as whitespace.
const STRING_PIECES: [&str; 40] = [
    "a", "Z", "0", "9", " ", "  ", "_", "-", ".", "/", "'", "\"", "'\"", "$", "$s", "$s$", "s$",
    "$s_1$", "$roto", "$roto$", "\\", "\\n", "\\t", "\\\\", "\n", "\r", "\r\n", "\t", "\0", ",",
    "{", "}", "=", ";", "//", "é", "中文", "🎉", "e\u{301}", "\u{2028}",
];

/// Units a duration is written with, as Plexus keeps the spelling it was given.
const DURATION_UNITS: [&str; 14] = [
    "ns", "us", "ms", "s", "sec", "m", "min", "h", "hr", "d", "days", "w", "M", "y",
];

/// Units a byte size is written with.
const BYTE_SIZE_UNITS: [&str; 9] = ["B", "KB", "KiB", "MB", "MiB", "GB", "GiB", "TB", "TiB"];

impl Arbitrary<'_> {
    /// A name of kind `N`: one lower-case ASCII identifier, which may spell any Plexus keyword. In the
    /// Plexus domain it never spells a keyword Plexus refuses for that kind of name.
    pub fn name<N: GeneratedName>(&mut self) -> N {
        self.name_refusing(N::REFUSED_IN_PLEXUS)
    }

    /// A name of kind `N` that, in the Plexus domain, spells none of `refused` either, for a position
    /// that refuses more words than the kind does. `refused` holds at most a handful of words.
    pub fn name_refusing<N: GeneratedName>(&mut self, refused: &[&str]) -> N {
        let text = self.name_text_refusing::<N>(refused);
        N::from_str(&text).assured("a generated name is a lower-case identifier within the bound")
    }

    /// The text of a name [`Self::name_refusing`] would build. A refused keyword gains a trailing
    /// underscore, which no keyword ends with.
    pub(crate) fn name_text_refusing<N: GeneratedName>(&mut self, refused: &[&str]) -> String {
        let mut text = self.name_text();
        if self.domain == Domain::Plexus
            && (refused.contains(&text.as_str()) || N::REFUSED_IN_PLEXUS.contains(&text.as_str()))
        {
            text.push('_');
        }
        text
    }

    /// A name of kind `N` as an expression or a route construction writes it. Besides any name
    /// [`Self::name`] builds, it may hold what only its spelling between backticks can: a `-`, a `~`
    /// or a `.`, or a leading digit.
    pub fn expression_name<N: GeneratedName>(&mut self) -> N {
        let text = self.expression_name_text::<N>();
        N::from_str(&text).assured("a generated name holds only name characters within the bound")
    }

    /// The text of a name [`Self::expression_name`] would build.
    ///
    /// Holding such a character is one choice among eight and never the first, so a name read from
    /// bytes that ran out is still a plain identifier.
    pub(crate) fn expression_name_text<N: GeneratedName>(&mut self) -> String {
        let mut text = self.name_text_refusing::<N>(&[]);
        if self.entropy.byte() % 8 != 7 {
            return text;
        }
        let length = u64::try_from(text.len()).assured("a name's length fits in u64");
        if length >= NAME_BYTES {
            text.pop();
        }
        match self.entropy.byte() % 4 {
            0 => {
                let digit = char::from(
                    b'0'.checked_add(self.entropy.byte() % 10)
                        .assured("a digit offset below ten stays inside the ASCII digits"),
                );
                text.insert(0, digit);
            }
            1 => text.push('-'),
            2 => text.insert(0, '~'),
            _ => text.push('.'),
        }
        text
    }

    /// The text of a name [`Self::name`] would build: a Plexus keyword, one letter, a letter and an
    /// underscore followed by more, or an underscore followed by more, so the length reaches the
    /// vocabulary's bound.
    ///
    /// A keyword is one choice among four and never the first, so a name read from bytes that ran
    /// out is a single letter, the smallest name there is.
    pub fn name_text(&mut self) -> String {
        if self.entropy.byte() % 4 == 3 {
            return self.entropy.pick(KEYWORDS).to_string();
        }
        let letter = char::from(
            b'a'.checked_add(self.entropy.byte() % 26)
                .assured("a letter offset below 26 stays inside the ASCII lower-case range"),
        );
        let mut text = String::new();
        match self.entropy.byte() % 3 {
            0 => {
                text.push(letter);
                return text;
            }
            1 => {
                text.push(letter);
                text.push('_');
            }
            _ => text.push('_'),
        }
        let head = u64::try_from(text.len()).assured("a two-byte head fits in u64");
        let room = NAME_BYTES
            .checked_sub(head)
            .verified("the head is shorter than the name bound");
        let tail = self.entropy.boundary_biased(0..=room);
        for _ in 0..tail {
            let tail_count = u64::try_from(NAME_TAIL.len()).assured("a small table fits in u64");
            let chosen = self.entropy.up_to(
                tail_count
                    .checked_sub(1)
                    .assured("the tail alphabet is not empty"),
            );
            let chosen = usize::try_from(chosen).verified("an index below the table length");
            text.push(char::from(NAME_TAIL[chosen]));
        }
        text
    }

    /// A name of kind `N` drawn from the whole name rule rather than only the identifiers Plexus
    /// writes bare: besides any name [`Self::name`] builds, 1 through 128 bytes of lower-case
    /// letters, digits, `-`, `_` and `~`, with a `.` where `N` admits one, or a whole name made of
    /// delimiters. Stored keys and resource directories hold a name as its text, so these are the
    /// spellings that meet their separators and path segments.
    ///
    /// Either spelling is a choice among eight and never the first, so a name read from bytes that
    /// ran out is still a single letter.
    pub fn rule_name<N: GeneratedName>(&mut self) -> N {
        let text = match self.entropy.byte() % 8 {
            0..=3 => self.name_text(),
            4 => self.delimiter_name_text(N::DOTS),
            _ => self.rule_name_text(N::DOTS),
        };
        N::from_str(&text).assured("a generated name holds only name characters within the bound")
    }

    /// One of the whole names made of delimiters, with any dot replaced by an underscore for a
    /// kind of name that refuses one.
    fn delimiter_name_text(&mut self, dots: DotPolicy) -> String {
        let name = self.entropy.pick(DELIMITER_NAMES);
        match dots {
            DotPolicy::Allowed => name.to_string(),
            DotPolicy::Rejected => name.replace('.', "_"),
        }
    }

    /// Name text of 1 through 128 characters, each drawn from the name rule's characters and, when
    /// `dots` admits one, a dot.
    fn rule_name_text(&mut self, dots: DotPolicy) -> String {
        let characters = u64::try_from(RULE_CHARACTERS.len()).assured("a small table fits in u64");
        let last = match dots {
            DotPolicy::Allowed => characters,
            DotPolicy::Rejected => characters
                .checked_sub(1)
                .assured("the rule's characters are not empty"),
        };
        let length = self.entropy.boundary_biased(1..=NAME_BYTES);
        let mut text = String::new();
        for _ in 0..length {
            let chosen = self.entropy.up_to(last);
            let chosen = usize::try_from(chosen).verified("an index at most the table length");
            match RULE_CHARACTERS.get(chosen) {
                Some(character) => text.push(char::from(*character)),
                None => text.push('.'),
            }
        }
        text
    }

    /// Any string, assembled from pieces that stress every quoting and escaping rule and from code
    /// points drawn across the whole Unicode range.
    pub fn string(&mut self) -> String {
        let pieces = self.entropy.count(10);
        let mut text = String::new();
        for _ in 0..pieces {
            if self.entropy.flag() {
                let piece = self.entropy.pick(STRING_PIECES);
                text.push_str(piece);
            } else {
                text.push(self.code_point());
            }
        }
        text
    }

    /// A string holding at least one character.
    pub fn non_empty_string(&mut self) -> String {
        let mut text = self.string();
        if text.is_empty() {
            text.push(self.code_point());
        }
        text
    }

    /// One Unicode scalar value. Surrogate code points are not characters, so a choice among them
    /// takes the replacement character instead.
    fn code_point(&mut self) -> char {
        let value = self.entropy.between(0..=0x10_FFFF);
        let value = u32::try_from(value).verified("the range above ends below u32::MAX");
        match char::from_u32(value) {
            Some(character) => character,
            None => char::REPLACEMENT_CHARACTER,
        }
    }

    /// A duration as Plexus keeps it: a whole number and a unit, spelled as written.
    pub fn duration(&mut self) -> String {
        let count = self.entropy.boundary_biased(0..=u64::from(u32::MAX));
        let unit = self.entropy.pick(DURATION_UNITS);
        format!("{count}{unit}")
    }

    /// A duration longer than zero as Plexus keeps it: a positive whole number and a unit.
    pub fn positive_duration(&mut self) -> String {
        let count = self.entropy.boundary_biased(1..=u64::from(u32::MAX));
        let unit = self.entropy.pick(DURATION_UNITS);
        format!("{count}{unit}")
    }

    /// A byte size as Plexus keeps it: a whole number and a unit, spelled as written.
    pub fn byte_size(&mut self) -> String {
        let count = self.entropy.boundary_biased(0..=u64::from(u16::MAX));
        let unit = self.entropy.pick(BYTE_SIZE_UNITS);
        format!("{count}{unit}")
    }

    /// A byte size of at least one byte, for a bound where zero would hold nothing.
    pub fn positive_byte_size(&mut self) -> String {
        let count = self.entropy.boundary_biased(1..=u64::from(u16::MAX));
        let unit = self.entropy.pick(BYTE_SIZE_UNITS);
        format!("{count}{unit}")
    }

    /// A positive domain-clock period: any number of nanoseconds a `u64` holds.
    pub fn clock_period(&mut self) -> DomainClockPeriod {
        let nanos = self.entropy.boundary_biased(1..=u64::MAX);
        DomainClockPeriod::from_nanos(
            NonZeroU64::new(nanos).verified("the range above starts at one"),
        )
    }

    /// A domain-clock skew: any number of nanoseconds a `u64` holds, zero included.
    pub fn clock_skew(&mut self) -> DomainClockSkew {
        DomainClockSkew::from_nanos(self.entropy.any_u64())
    }

    /// A positive count a `u64` holds.
    pub fn positive_u64(&mut self) -> NonZeroU64 {
        let value = self.entropy.boundary_biased(1..=u64::MAX);
        NonZeroU64::new(value).verified("the range above starts at one")
    }

    /// A resource version a statement asks for: a number, or the latest completed version.
    pub fn requested_version(&mut self) -> RequestedResourceVersion {
        if self.entropy.flag() {
            RequestedResourceVersion::Latest
        } else {
            RequestedResourceVersion::Number(self.entropy.any_u64())
        }
    }
}

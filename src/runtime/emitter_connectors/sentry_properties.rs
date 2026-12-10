//! What a Sentry emitter's connector opens with, against what its statement and its client declare.
//!
//! Layer: test harness.
//!
//! - **Owns.** The property that the plan a connector opens with, read back, is the declaration it
//!   was decided from.
//! - **Depends on.** Generated statements and client settings, the emitter decision and the plan's
//!   conversion at the composition root.
//! - **Must not know.** Connectors at work, Sentry projects, tasks, or how a client's mounts are
//!   resolved.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::convert::Infallible;

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_connector::ResolvedClientConfig;
use nervix_models::{
    ClientConfigEntry, CreateClientSentry, EmitterEntity, EmitterEntityKind, EmitterRetryPolicy,
    Model, RetryPolicy, SENTRY_DEFAULT_PLATFORM, SentryEmitter, SentryEmitterEntity,
    SentryEventPublishingMode,
};

use super::{super::super::*, SentryEventEmitterConfig};

/// The bytes one case reads its statement and its client from.
const CASE_BYTES: usize = 1024;

/// The characters a generated DSN's keys, hosts, path and project are written with. None of them
/// is one a URL escapes, so a generated part reads back as it is written.
const KEY_CHARACTERS: [char; 36] = [
    'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o', 'p', 'q', 'r', 's',
    't', 'u', 'v', 'w', 'x', 'y', 'z', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
];

/// The most characters of one generated part of a DSN.
const PART_CHARACTERS: u64 = 12;

/// A Sentry project as a generated DSN writes it.
struct Project {
    scheme: &'static str,
    key: String,
    secret: Option<String>,
    host: String,
    port: Option<u16>,
    path: Vec<String>,
    id: String,
}

impl Project {
    fn draw(arbitrary: &mut Arbitrary<'_>) -> Self {
        let scheme = arbitrary.entropy().pick(["https", "http"]);
        let key = part(arbitrary);
        let secret = arbitrary.entropy().flag().then(|| part(arbitrary));
        let host = format!("{}.test", part(arbitrary));
        let port = arbitrary.entropy().flag().then(|| {
            let port = arbitrary.entropy().boundary_biased(1..=u64::from(u16::MAX));
            u16::try_from(port).assured("the range above ends at u16::MAX")
        });
        let mut path = Vec::new();
        for _ in 0..arbitrary.entropy().up_to(2) {
            path.push(part(arbitrary));
        }
        Self {
            scheme,
            key,
            secret,
            host,
            port,
            path,
            id: part(arbitrary),
        }
    }

    /// The DSN an operator writes for this project.
    fn dsn(&self) -> String {
        let secret = match &self.secret {
            Some(secret) => format!(":{secret}"),
            None => String::new(),
        };
        let port = match self.port {
            Some(port) => format!(":{port}"),
            None => String::new(),
        };
        let path: String = self
            .path
            .iter()
            .map(|segment| format!("{segment}/"))
            .collect();
        format!(
            "{}://{}{secret}@{}{port}/{path}{}",
            self.scheme, self.key, self.host, self.id
        )
    }

    /// The port the envelope goes to, where the DSN names none.
    fn effective_port(&self) -> u16 {
        match (self.port, self.scheme) {
            (Some(port), _) => port,
            (None, "https") => 443,
            (None, _) => 80,
        }
    }

    /// The prefix its envelope endpoint is under, from the DSN's path before its project.
    fn prefix(&self) -> String {
        let mut prefix = String::from("/");
        for segment in &self.path {
            prefix.push_str(segment);
            prefix.push('/');
        }
        prefix
    }
}

/// One short run of the characters above, at least one character long.
fn part(arbitrary: &mut Arbitrary<'_>) -> String {
    let characters = arbitrary.entropy().between(1..=PART_CHARACTERS);
    let mut part = String::new();
    for _ in 0..characters {
        part.push(arbitrary.entropy().pick(KEY_CHARACTERS));
    }
    part
}

/// What a statement and its client declare of the plan the connector opens with.
#[derive(Debug, PartialEq, Eq)]
struct Declared {
    project: ReadBack,
    platform: String,
    /// Everything of the client's settings but its DSN, in their order.
    settings: Vec<ClientConfigEntry>,
}

/// The project a plan holds, as its parts read back.
#[derive(Debug, PartialEq, Eq)]
struct ReadBack {
    scheme: String,
    key: String,
    secret: Option<String>,
    host: String,
    port: u16,
    prefix: String,
    id: String,
}

impl ReadBack {
    fn of(config: &SentryEventEmitterConfig) -> Self {
        let dsn = config.dsn();
        Self {
            scheme: dsn.scheme().to_string(),
            key: dsn.public_key().to_owned(),
            secret: dsn.secret_key().map(str::to_owned),
            host: dsn.host().to_owned(),
            port: dsn.port(),
            prefix: dsn.path().to_owned(),
            id: dsn.project_id().value().to_owned(),
        }
    }

    fn declared(project: &Project) -> Self {
        Self {
            scheme: project.scheme.to_owned(),
            key: project.key.clone(),
            secret: project.secret.clone(),
            host: project.host.clone(),
            port: project.effective_port(),
            prefix: project.prefix(),
            id: project.id.clone(),
        }
    }
}

/// The plan a connector opens with, read back, is what its statement and its client declare: the
/// project the client's `dsn` names, its other settings in their order, and the platform, the
/// declared one or the default.
#[test]
fn bolero_the_plan_a_sentry_connector_opens_with_reads_back_as_its_declaration() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            // What the property compares is read before the rest of the statement, which takes the
            // bytes an ordinary run has few of.
            let project = Project::draw(&mut arbitrary);
            let platform = arbitrary.entropy().flag().then(|| part(&mut arbitrary));
            // A client's DSN is one of its settings, wherever among them the client writes it. The
            // key is written as the vocabulary declares it and as an operator may capitalize it.
            let dsn = ClientConfigEntry {
                key: arbitrary.entropy().pick(["dsn", "DSN"]).to_owned(),
                value: project.dsn(),
            };
            let mut config = arbitrary.config_entries();
            config.retain(|entry| !entry.key.eq_ignore_ascii_case("dsn"));
            let settings = config.clone();
            let position = arbitrary.entropy().up_to(
                u64::try_from(config.len())
                    .assured("a generated client has a bounded number of settings"),
            );
            let position = usize::try_from(position)
                .assured("the position is at most the settings it precedes");
            config.insert(position, dsn);
            let mut emitter =
                arbitrary.create_emitter_to(EmitterEntityKind::Sentry(SentryEmitterEntity::Event));
            let EmitterEntity::Sentry(SentryEmitter::Event(declared)) = emitter.connector.as_mut()
            else {
                panic!("the generator was asked for a Sentry event emitter");
            };
            declared.platform = platform.clone();
            // A retry policy is not part of what the property compares, and a generated one may be
            // one a statement is refused for.
            declared.mode = SentryEventPublishingMode::Ack {
                retry_policy: EmitterRetryPolicy {
                    pacing: RetryPolicy {
                        backoff: "1ms".to_owned(),
                        max_backoff: "1s".to_owned(),
                    },
                    give_up_after: None,
                    lost_in_flight: None,
                },
            };
            let expected = Declared {
                project: ReadBack::declared(&project),
                platform: match platform {
                    Some(platform) => platform,
                    None => SENTRY_DEFAULT_PLATFORM.to_owned(),
                },
                settings,
            };
            let client = Model::ClientSentry(CreateClientSentry {
                labels: Default::default(),
                name: declared.client.clone(),
                mount: None,
                config: config.into(),
            });

            let plan = EmitterStartPlan::decide(
                &emitter,
                EmitterClientModels {
                    client: Some(&client),
                    catalog_client: None,
                },
            )
            .assured("a statement with usable durations over its own client is planned")
            .resolve_clients(|client| {
                Ok::<_, Infallible>(ResolvedClientConfig {
                    entries: client.config.entries.clone(),
                    mounts: None,
                })
            })
            .assured("the resolution above cannot fail");
            let EmitterConnectorPlan::Sentry(SentryEmitterPlan::Event(plan)) = plan.connector
            else {
                panic!("a Sentry event emitter is planned as one");
            };

            let config = match plan.connector_config() {
                Ok(config) => config,
                Err(error) => panic!("a generated DSN names its project: {error:#}"),
            };
            assert_eq!(
                Declared {
                    project: ReadBack::of(&config),
                    platform: config.platform().to_owned(),
                    settings: config.settings().to_vec(),
                },
                expected
            );
        });
}

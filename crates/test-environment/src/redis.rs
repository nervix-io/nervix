//! Outside the layer order: the Redis brokers used by the test environment.
//!
//! - **Owns.** The Redis image configuration, the instances the environment runs, and the plain and
//!   TLS endpoints each instance publishes its listeners under.
//! - **Depends on.** The environment's container startup and TLS material, Testcontainers, and
//!   `strum`'s derives.
//! - **Must not know.** Nervix connector behavior or which tests use which instance.

use std::io;

use strum::IntoStaticStr;
use testcontainers::{
    CopyTargetOptions, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
};

use crate::{
    DependencyEnvironment, REDIS_ADDR, REDIS_REQUIRED_PASSWORD_ADDR, REDIS_SMALL_BULK_LIMIT_ADDR,
    REDIS_TLS_ADDR, RunningContainer, STARTUP_TIMEOUT, mapped_port,
};

/// The endpoints one instance publishes its listeners under.
#[derive(Clone, Copy)]
struct RedisAddresses {
    plain: &'static str,
    tls: Option<&'static str>,
}

/// The password of the instance that requires one.
const REDIS_REQUIRED_PASSWORD: &str = "required-password";

/// A Redis instance the environment runs, named by the service it starts as.
///
/// The environment starts each instance once per run and keeps the endpoints it publishes for the
/// rest of the run, and the scenarios running together all read those same endpoints. Each instance
/// answers differently, so each publishes its listeners under endpoints of its own: one that
/// published under another instance's endpoints would replace that instance's address for every
/// scenario that reads them after it started.
#[derive(Clone, Copy, Debug, IntoStaticStr)]
#[cfg_attr(test, derive(strum::EnumIter))]
enum RedisInstance {
    /// The instance the scenarios share as their Redis server.
    #[strum(serialize = "redis")]
    Shared,
    /// An instance that refuses a bulk string longer than one MiB.
    #[strum(serialize = "redis-small-bulk-limit")]
    SmallBulkLimit,
    /// An instance that answers no command before a login with [`REDIS_REQUIRED_PASSWORD`].
    #[strum(serialize = "redis-required-password")]
    RequiredPassword,
}

impl RedisInstance {
    /// The dependency this instance starts as, which the environment starts once per run.
    fn service(self) -> &'static str {
        self.into()
    }

    /// The server options this instance adds to the image's configuration file.
    fn settings(self) -> &'static [&'static str] {
        match self {
            Self::Shared => &[],
            Self::SmallBulkLimit => &["--proto-max-bulk-len", "1mb"],
            Self::RequiredPassword => &["--requirepass", REDIS_REQUIRED_PASSWORD],
        }
    }

    /// The endpoints this instance publishes its listeners under.
    fn addresses(self) -> RedisAddresses {
        match self {
            Self::Shared => RedisAddresses {
                plain: REDIS_ADDR,
                tls: Some(REDIS_TLS_ADDR),
            },
            Self::SmallBulkLimit => RedisAddresses {
                plain: REDIS_SMALL_BULK_LIMIT_ADDR,
                tls: None,
            },
            Self::RequiredPassword => RedisAddresses {
                plain: REDIS_REQUIRED_PASSWORD_ADDR,
                tls: None,
            },
        }
    }
}

impl DependencyEnvironment {
    pub async fn start_redis(&mut self) -> io::Result<()> {
        self.start_redis_instance(RedisInstance::Shared).await
    }

    /// A separate Redis instance for testing payloads above its one-MiB bulk limit, published
    /// under [`REDIS_SMALL_BULK_LIMIT_ADDR`].
    pub async fn start_redis_with_small_bulk_limit(&mut self) -> io::Result<()> {
        self.start_redis_instance(RedisInstance::SmallBulkLimit)
            .await
    }

    /// A separate Redis instance that answers no command before a login with
    /// [`REDIS_REQUIRED_PASSWORD`], published under [`REDIS_REQUIRED_PASSWORD_ADDR`].
    pub async fn start_redis_that_requires_a_password(&mut self) -> io::Result<()> {
        self.start_redis_instance(RedisInstance::RequiredPassword)
            .await
    }

    async fn start_redis_instance(&mut self, instance: RedisInstance) -> io::Result<()> {
        let service = instance.service();
        if !self.mark_starting(service).await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let settings = instance.settings();
        let container = self
            .start_container(service, 6379.tcp(), "Redis", || {
                GenericImage::new("redis", "7")
                    .with_exposed_port(6379.tcp())
                    .with_exposed_port(6380.tcp())
                    .with_wait_for(WaitFor::message_on_either_std(
                        "Ready to accept connections",
                    ))
                    .with_copy_to(
                        "/usr/local/etc/redis/redis.conf",
                        include_bytes!("../../../docker/redis/redis.conf").to_vec(),
                    )
                    .with_copy_to("/etc/redis/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/etc/redis/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/etc/redis/certs/node-key.pem").with_mode(0o644),
                        tls.node_key_pem.clone(),
                    )
                    .with_cmd(
                        ["redis-server", "/usr/local/etc/redis/redis.conf"]
                            .into_iter()
                            .chain(settings.iter().copied()),
                    )
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 6379, "Redis").await?;
        let tls_port = mapped_port(&container, 6380, "Redis TLS").await?;
        let addresses = instance.addresses();
        self.endpoints
            .insert(addresses.plain, format!("redis://127.0.0.1:{port}/"));
        if let Some(tls) = addresses.tls {
            self.endpoints
                .insert(tls, format!("rediss://127.0.0.1:{tls_port}/"));
        }
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use strum::IntoEnumIterator as _;

    use super::RedisInstance;

    /// The environment starts each service once, so two instances that started as one service would
    /// share the first one's container, and the second would publish nothing.
    #[test]
    fn every_redis_instance_starts_as_a_service_no_other_instance_starts_as() {
        let mut instances: BTreeMap<&'static str, RedisInstance> = BTreeMap::new();
        for instance in RedisInstance::iter() {
            let service = instance.service();
            if let Some(earlier) = instances.insert(service, instance) {
                panic!("{instance:?} and {earlier:?} both start as the service '{service}'");
            }
        }
    }

    #[test]
    fn every_redis_instance_publishes_its_listeners_under_endpoints_no_other_instance_publishes() {
        let mut publishers: BTreeMap<&'static str, RedisInstance> = BTreeMap::new();
        for instance in RedisInstance::iter() {
            let addresses = instance.addresses();
            let endpoints = [Some(addresses.plain), addresses.tls];
            for endpoint in endpoints.into_iter().flatten() {
                if let Some(earlier) = publishers.insert(endpoint, instance) {
                    panic!(
                        "the {} instance publishes '{endpoint}', which the {} instance publishes \
                         too, so whichever starts last answers for both",
                        instance.service(),
                        earlier.service(),
                    );
                }
            }
        }
    }
}

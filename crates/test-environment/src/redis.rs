//! Outside the layer order: the Redis brokers used by the test environment.
//!
//! - **Owns.** The Redis image configuration, plain and TLS endpoints, and the small bulk limit
//!   and required password fixtures.
//! - **Depends on.** The environment's container startup and TLS material, and Testcontainers.
//! - **Must not know.** Nervix connector behavior or which tests use either broker.

use std::io;

use testcontainers::{
    CopyTargetOptions, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
};

use crate::{
    DependencyEnvironment, REDIS_ADDR, REDIS_REQUIRED_PASSWORD_ADDR, REDIS_TLS_ADDR,
    RunningContainer, STARTUP_TIMEOUT, mapped_port,
};

/// The endpoints one instance publishes its listeners under. Scenarios that run together read the
/// same endpoints, so an instance that answers differently publishes its own.
#[derive(Clone, Copy)]
struct RedisAddresses {
    plain: &'static str,
    tls: Option<&'static str>,
}

const SHARED_ADDRESSES: RedisAddresses = RedisAddresses {
    plain: REDIS_ADDR,
    tls: Some(REDIS_TLS_ADDR),
};

/// The password of the instance that requires one.
const REDIS_REQUIRED_PASSWORD: &str = "required-password";

impl DependencyEnvironment {
    pub async fn start_redis(&mut self) -> io::Result<()> {
        self.start_redis_service("redis", &[], SHARED_ADDRESSES)
            .await
    }

    /// A separate Redis instance for testing payloads above its one-MiB bulk limit.
    pub async fn start_redis_with_small_bulk_limit(&mut self) -> io::Result<()> {
        self.start_redis_service(
            "redis-small-bulk-limit",
            &["--proto-max-bulk-len", "1mb"],
            SHARED_ADDRESSES,
        )
        .await
    }

    /// A separate Redis instance that answers no command before a login with
    /// [`REDIS_REQUIRED_PASSWORD`].
    pub async fn start_redis_that_requires_a_password(&mut self) -> io::Result<()> {
        self.start_redis_service(
            "redis-required-password",
            &["--requirepass", REDIS_REQUIRED_PASSWORD],
            RedisAddresses {
                plain: REDIS_REQUIRED_PASSWORD_ADDR,
                tls: None,
            },
        )
        .await
    }

    async fn start_redis_service(
        &mut self,
        service: &'static str,
        settings: &[&str],
        addresses: RedisAddresses,
    ) -> io::Result<()> {
        if !self.mark_starting(service).await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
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

//! The node a Redis connector test runs on: its resolver, its host handles, and its file workers.
//!
//! Outside the layer order: a test harness.
//!
//! - **Owns.** Temporary resolver files, one loopback DNS authority, the host handles of a node
//!   that resolves through it, and a hold on the file workers of a node's executor.
//! - **Depends on.** The DNS engine, the bounded executor, the connector contract's handles, the
//!   scripted ingestor host and test environment, and the primitives boundary's channels and tasks.
//! - **Must not know.** The server's graph, a Redis server, or the runtime host.

use std::{fmt::Display, net::IpAddr, time::Duration};

use meticulous::ResultExt as _;
use nervix_connector::{IngestorHost, OutwardTlsPolicy, PooledClientHost};
use nervix_connector_fake::FakeIngestorHost;
use nervix_dns::{DnsConfiguration, DnsResolver, DnsSettingValues, DnsSettings, NameServers};
use nervix_execution::{Executor, MemoryClass, StorageClass};
use nervix_primitives::{
    sync::{blocking::mpsc, oneshot},
    task::{AbortOnDropHandle, consume_budget, spawn},
};
use nervix_test_environment::dns_authority::{DnsAnswer, DnsAuthority};
use tempfile::TempDir;

pub(crate) struct Fixture {
    pub(crate) authority: DnsAuthority,
    pub(crate) dns: DnsResolver,
    _files: TempDir,
}

impl Fixture {
    pub(crate) async fn start() -> Self {
        Self::start_with(DnsSettingValues::default()).await
    }

    /// A fixture whose resolver works under `settings`.
    pub(crate) async fn start_with(settings: DnsSettingValues) -> Self {
        let settings = match DnsSettings::resolve(settings) {
            Ok(settings) => settings,
            Err(error) => panic!("the fixture's resolver settings are valid: {error:?}"),
        };
        let authority = required(
            DnsAuthority::start_on_loopback().await,
            "a loopback DNS port is available",
        );
        let files = required(
            tempfile::tempdir(),
            "temporary resolver files can be created",
        );
        let resolver_configuration = files.path().join("resolv.conf");
        let hosts_file = files.path().join("hosts");
        required(
            std::fs::write(
                &resolver_configuration,
                "search --\noptions ndots:1 timeout:1 attempts:1\n",
            ),
            "the resolver configuration can be written",
        );
        required(
            std::fs::write(&hosts_file, ""),
            "the hosts file can be written",
        );
        let dns = required(
            DnsResolver::load(
                DnsConfiguration {
                    resolver_configuration,
                    hosts_file,
                    name_servers: NameServers::Explicit(vec![authority.address()]),
                },
                settings,
            )
            .await,
            "the DNS fixture configuration loads",
        );
        Self {
            authority,
            dns,
            _files: files,
        }
    }

    /// The handle a pool is opened with on a node that resolves through this fixture, under the
    /// default outward TLS policy.
    pub(crate) fn pooled_client_host(&self) -> PooledClientHost {
        self.pooled_client_host_on(Executor::default())
    }

    /// That handle on a node whose bounded executor is `executor`.
    pub(crate) fn pooled_client_host_on(&self, executor: Executor) -> PooledClientHost {
        PooledClientHost::new(
            Some(self.dns.clone()),
            executor,
            OutwardTlsPolicy::default(),
        )
    }

    /// The handle an ingestor is opened and resumed with on a node that resolves through this
    /// fixture.
    pub(crate) fn ingestor_host(&self) -> IngestorHost {
        self.ingestor_host_on(Executor::default())
    }

    /// That handle on a node whose bounded executor is `executor`.
    pub(crate) fn ingestor_host_on(&self, executor: Executor) -> IngestorHost {
        FakeIngestorHost::on(executor)
            .with_dns(self.dns.clone())
            .host()
    }

    pub(crate) fn answer(&self, name: &str, addresses: Vec<IpAddr>) {
        self.authority.set(
            name,
            DnsAnswer::Addresses {
                addresses,
                ttl: Duration::from_secs(1),
            },
        );
    }
}

/// Every file worker of one executor, held until this is dropped.
pub(crate) struct HeldFileWorkers {
    _releases: Vec<mpsc::Sender<()>>,
    _holding: Vec<AbortOnDropHandle<()>>,
}

impl HeldFileWorkers {
    /// Takes every file worker of `executor`, which runs nothing else there meanwhile.
    pub(crate) async fn take(executor: &Executor) -> Self {
        let mut releases = Vec::new();
        let mut holding = Vec::new();
        for _ in 0..executor.snapshot().filesystem_storage.workers {
            consume_budget().await;
            let (release, held) = mpsc::channel();
            let (started, has_started) = oneshot::channel();
            let holder = executor.clone();
            let job = async move {
                let charge = holder.charge_nothing(MemoryClass::Management);
                holder
                    .run_storage(StorageClass::Filesystem, charge, move |_, _| {
                        started
                            .send(())
                            .assured("the fixture awaits the job's start");
                        match held.recv() {
                            Ok(()) | Err(mpsc::RecvError) => {}
                        }
                    })
                    .await
                    .assured("the fixture's executor admits work for as long as the test runs");
            };
            holding.push(AbortOnDropHandle::new(spawn(job)));
            has_started
                .await
                .assured("a job that holds nothing starts on a free worker");
            releases.push(release);
        }
        Self {
            _releases: releases,
            _holding: holding,
        }
    }
}

fn required<T, E: Display>(result: Result<T, E>, context: &str) -> T {
    match result {
        Ok(value) => value,
        Err(error) => panic!("{context}: {error}"),
    }
}

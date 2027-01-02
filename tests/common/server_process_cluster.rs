//! One or three real `nervix-server` processes with separate durable stores and shared membership.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** Starting every persisted voter with the options the members share and the ones
//!   named for a single member, killing and restarting all of them, signalling, freezing and
//!   restarting one of them, holding the first registry view build of one member's next start, the
//!   address joining members dial the bootstrap member on, having another socket hold a member's
//!   ports, the budget its members have to converge before a scenario sends commands, and, in a
//!   diagnostic build, retaining the members' deadlock evidence and logs, whether the cluster
//!   started or its start failed.
//! - **Depends on.** The single-process fixture, its test certificate authority, bounded public
//!   cluster-status requests, and the convergence its members report.
//! - **Must not know.** Server state beyond the command and status surfaces each process exposes.
//!
//! A member stopped by SIGSTOP keeps its sockets open and answers nothing, so the cluster asks
//! only the members it has not frozen which node leads.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    os::unix::process::ExitStatusExt as _,
    process::ExitStatus,
    time::Duration,
};

#[cfg(feature = "deloxide")]
use arch_into::ArchInto as _;
use error_stack::Report;
use futures_util::future::try_join_all;
#[cfg(feature = "deloxide")]
use meticulous::OptionExt as _;
use nix::sys::signal::Signal;
use tempfile::TempDir;

use super::{
    cluster::{AcknowledgedHttpPublisher, InterconnectTestCa, TestSession},
    http_intake::HttpIntake,
    node_startup::StartupPorts,
    phase_deadline::PhaseDeadline,
    process_cluster_convergence::{ClusterConvergence, ConvergenceError},
    server_process::{ServerProcess, ServerProcessLaunch, ServerProcessOption, describe_exit},
    status_request::STATUS_REQUEST_TIMEOUT,
};

const NODE_COUNT: usize = 3;
/// The directory, under a diagnostic cluster's root, its members record deadlock evidence in.
#[cfg(feature = "deloxide")]
const DEADLOCK_EVIDENCE_DIRECTORY: &str = "deadlock-evidence";
const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(120);
/// How long an endpoint that answers once the graph completed a payload may take to answer.
const ACKNOWLEDGEMENT_TIMEOUT: Duration = Duration::from_secs(30);

/// What the members of a cluster start with.
#[derive(Debug, Default)]
pub(crate) struct ProcessClusterStart {
    /// What every member starts with.
    pub(crate) options: Vec<ServerProcessOption>,
    /// What a single member starts with beside that, by the member's name.
    pub(crate) member_options: BTreeMap<String, Vec<ServerProcessOption>>,
    /// The listeners of the bootstrap member whose ports another socket holds from the moment
    /// they are drawn, before that member can bind them.
    pub(crate) bootstrap_held: Option<StartupPorts>,
}

impl ProcessClusterStart {
    /// What member `node_id` starts with, at its first launch and at every restart.
    fn options_of(&self, node_id: &str) -> Vec<ServerProcessOption> {
        let mut options = self.options.clone();
        if let Some(own) = self.member_options.get(node_id) {
            options.extend_from_slice(own);
        }
        options
    }
}

/// A whole real-process cluster. Each member retains its ports and database across a restart.
#[derive(Debug)]
pub(crate) struct ServerProcessCluster {
    nodes: BTreeMap<String, ServerProcess>,
    /// Members stopped by SIGSTOP and not continued since.
    frozen: BTreeSet<String>,
    /// The authority that issued every member's interconnect certificate, which renews them.
    certificate_authority: InterconnectTestCa,
    _root: TempDir,
}

impl ServerProcessCluster {
    pub(crate) async fn start(options: &[ServerProcessOption]) -> io::Result<Self> {
        Self::start_sized(NODE_COUNT, options).await
    }

    pub(crate) async fn start_sized(
        node_count: usize,
        options: &[ServerProcessOption],
    ) -> io::Result<Self> {
        let start = ProcessClusterStart {
            options: options.to_vec(),
            ..ProcessClusterStart::default()
        };
        Self::start_members_with(node_count, start).await
    }

    /// Starts a one- or three-node cluster whose members need not start alike. Options named for
    /// a node that is no member are an error, because nothing would read them.
    pub(crate) async fn start_members_with(
        node_count: usize,
        start: ProcessClusterStart,
    ) -> io::Result<Self> {
        let mut members = BTreeSet::new();
        for index in 1..=node_count {
            members.insert(format!("node-{index}"));
        }
        for node_id in start.member_options.keys() {
            if !members.contains(node_id) {
                return Err(io::Error::other(format!(
                    "options are named for {node_id:?}, and the members are {members:?}"
                )));
            }
        }
        let root = tempfile::Builder::new()
            .prefix("nervix-server-process-cluster-")
            .tempdir()?;
        Self::start_with(root, node_count, start).await
    }

    /// Starts isolated node processes whose native certificate paths contain no trust anchors.
    /// The paths live with the cluster; the scenario runner's environment stays unchanged.
    pub(crate) async fn start_with_empty_trust_store(node_count: usize) -> io::Result<Self> {
        let root = tempfile::Builder::new()
            .prefix("nervix-empty-trust-process-cluster-")
            .tempdir()?;
        let certificate_file = root.path().join("empty-certificates.pem");
        let certificate_directory = root.path().join("empty-certificates");
        std::fs::write(&certificate_file, b"")?;
        std::fs::create_dir(&certificate_directory)?;
        let options = Self::trust_store(&certificate_file, &certificate_directory);
        Self::start_in(root, node_count, &options).await
    }

    /// Starts isolated node processes whose native certificate paths hold the PEM `authority` and,
    /// beside it, a file no certificate can be read from. The paths live with the cluster; the
    /// scenario runner's environment stays unchanged.
    pub(crate) async fn start_with_partly_unreadable_trust_store(
        node_count: usize,
        authority: &[u8],
    ) -> io::Result<Self> {
        let root = tempfile::Builder::new()
            .prefix("nervix-partial-trust-process-cluster-")
            .tempdir()?;
        let certificate_file = root.path().join("authority.pem");
        let certificate_directory = root.path().join("certificates");
        std::fs::write(&certificate_file, authority)?;
        std::fs::create_dir(&certificate_directory)?;
        std::fs::write(
            certificate_directory.join("unreadable.pem"),
            b"-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n",
        )?;
        let options = Self::trust_store(&certificate_file, &certificate_directory);
        Self::start_in(root, node_count, &options).await
    }

    /// The environment of a member that takes its native certificates from exactly these paths.
    fn trust_store(
        certificate_file: &std::path::Path,
        certificate_directory: &std::path::Path,
    ) -> [ServerProcessOption; 2] {
        [
            ServerProcessOption::Environment {
                variable: "SSL_CERT_FILE".to_string(),
                value: certificate_file.display().to_string(),
            },
            ServerProcessOption::Environment {
                variable: "SSL_CERT_DIR".to_string(),
                value: certificate_directory.display().to_string(),
            },
        ]
    }

    /// Starts a one- or three-node cluster of diagnostic nodes, which a scenario binary built for
    /// the `deloxide` mode spawns. Every member records its deadlock evidence in one directory
    /// under the cluster's root, each in a file of its own.
    #[cfg(feature = "deloxide")]
    pub(crate) async fn start_diagnostic(node_count: usize) -> io::Result<Self> {
        Self::start_diagnostic_with_options(node_count, &[]).await
    }

    #[cfg(feature = "deloxide")]
    pub(crate) async fn start_diagnostic_with_options(
        node_count: usize,
        options: &[ServerProcessOption],
    ) -> io::Result<Self> {
        let root = tempfile::Builder::new()
            .prefix("nervix-diagnostic-process-cluster-")
            .tempdir()?;
        let evidence = root.path().join(DEADLOCK_EVIDENCE_DIRECTORY);
        std::fs::create_dir(&evidence)?;
        let mut options = options.to_vec();
        options.push(ServerProcessOption::Written {
            option: "--deadlock-evidence-directory".to_string(),
            value: evidence.display().to_string(),
        });
        Self::start_in(root, node_count, &options).await
    }

    /// The directory every member of a cluster [`Self::start_diagnostic`] started records its
    /// deadlock evidence in.
    #[cfg(feature = "deloxide")]
    pub(crate) fn deadlock_evidence(&self) -> nervix_deadlock::EvidenceDirectory {
        nervix_deadlock::EvidenceDirectory::new(self._root.path().join(DEADLOCK_EVIDENCE_DIRECTORY))
    }

    /// Retain evidence and logs before temporary process stores are deleted, including failures.
    #[cfg(feature = "deloxide")]
    pub(crate) fn retain_deadlock_diagnostics(&self) -> io::Result<()> {
        self.retain_deadlock_diagnostics_in_directory()?;
        Ok(())
    }

    /// Copies every member's evidence and log into a directory of its own under the diagnostic
    /// evidence the run keeps, and returns that directory. A cluster that records no evidence, or
    /// a run that keeps none, retains nothing.
    #[cfg(feature = "deloxide")]
    fn retain_deadlock_diagnostics_in_directory(&self) -> io::Result<Option<std::path::PathBuf>> {
        let Some(base) = std::env::var_os(crate::DEADLOCK_EVIDENCE_ENV) else {
            return Ok(None);
        };
        let evidence = self.deadlock_evidence();
        if !evidence.path().is_dir() {
            return Ok(None);
        }
        let base = std::path::PathBuf::from(base).join("process-clusters");
        std::fs::create_dir_all(&base)?;
        let destination = tempfile::Builder::new()
            .prefix("cluster-")
            .tempdir_in(base)?
            .keep();
        for entry in std::fs::read_dir(evidence.path())? {
            let entry = entry?;
            std::fs::copy(entry.path(), destination.join(entry.file_name()))?;
        }
        for (node, process) in &self.nodes {
            std::fs::write(
                destination.join(format!("{node}.log")),
                process.whole_log()?,
            )?;
        }
        Ok(Some(destination))
    }

    /// Retains what a cluster whose start failed leaves behind, before its processes are killed
    /// and their stores deleted: every launched member's evidence and whole log, as for a cluster
    /// that started, and the failure. The failure is returned either way, with the retention's own
    /// failure added when the retention fails.
    #[cfg(feature = "deloxide")]
    fn retain_failed_start(&self, failure: io::Error) -> io::Error {
        let retained = self.retain_deadlock_diagnostics_in_directory();
        let written = match retained {
            Ok(Some(destination)) => {
                std::fs::write(destination.join("start-failure.txt"), failure.to_string())
            }
            Ok(None) => Ok(()),
            Err(error) => Err(error),
        };
        match written {
            Ok(()) => failure,
            Err(error) => io::Error::other(format!(
                "{failure}\nthe failed start's diagnostics could not be retained: {error}"
            )),
        }
    }

    /// What one member logged during its current launch.
    pub(crate) fn log(&self, node_id: &str) -> io::Result<String> {
        self.member(node_id)?.log()
    }

    /// What one member exposes to Prometheus now.
    pub(crate) async fn metrics(&self, node_id: &str) -> io::Result<String> {
        self.member(node_id)?.metrics().await
    }

    pub(crate) fn trigger_fatal_service_exit(&self, node: &str, service: &str) -> io::Result<()> {
        self.member(node)?.trigger_fatal_service_exit(service)
    }

    /// Every member that has exited, with its status, without waiting for any of them.
    pub(crate) fn exited_members(&mut self) -> io::Result<Vec<(String, ExitStatus)>> {
        let mut exited = Vec::new();
        for (node_id, process) in &mut self.nodes {
            if let Some(status) = process.exit_status_now()? {
                exited.push((node_id.clone(), status));
            }
        }
        Ok(exited)
    }

    pub(crate) fn trigger_native_panic(&self, node: &str, owner: &str) -> io::Result<()> {
        self.member(node)?.trigger_native_panic(owner)
    }

    pub(crate) fn trigger_local_database_failure(
        &self,
        node: &str,
        background: bool,
    ) -> io::Result<()> {
        self.member(node)?
            .trigger_local_database_failure(background)
    }

    /// A running member that does not lead, so the cluster keeps its leader while that member
    /// stops.
    pub(crate) async fn follower(&self) -> io::Result<String> {
        let (leader, _) = self.leader_entry().await?;
        self.nodes
            .iter()
            .find(|(node_id, process)| {
                *node_id != leader && !process.has_exited() && !self.frozen.contains(*node_id)
            })
            .map(|(node_id, _)| node_id.clone())
            .ok_or_else(|| io::Error::other("the process cluster has no running follower"))
    }

    pub(crate) fn fail_next_node_file(
        &self,
        node: &str,
        file: &str,
        operation: &str,
    ) -> io::Result<()> {
        self.member(node)?.fail_next_node_file(file, operation)
    }

    pub(crate) fn resource_store_root(&self, node: &str) -> io::Result<std::path::PathBuf> {
        Ok(self.member(node)?.resource_store_root())
    }

    /// The consensus database of member `node`, whose exit an earlier step observed.
    pub(crate) fn exited_consensus_database(&self, node: &str) -> io::Result<std::path::PathBuf> {
        let member = self.member(node)?;
        if !member.has_exited() {
            return Err(io::Error::other(format!(
                "server process '{node}' holds its database open until it exits"
            )));
        }
        Ok(member.consensus_database())
    }

    pub(crate) fn is_running(&mut self, node: &str) -> io::Result<bool> {
        self.member_mut(node)?.is_running()
    }

    /// Runs Plexus through a session on `node` itself, whose answer may describe that node only.
    pub(crate) async fn run_commands_on(
        &self,
        node: &str,
        domain: &str,
        commands: &str,
    ) -> io::Result<String> {
        self.member(node)?.run_commands(domain, commands).await
    }

    /// The gRPC endpoint of the node that leads now.
    pub(crate) async fn leader_grpc_uri(&self) -> io::Result<String> {
        Ok(self.leader().await?.grpc_uri())
    }

    /// Holds the first registry view build of one member's next start between two domains.
    pub(crate) fn hold_next_registry_view_build(&self, node: &str) -> io::Result<()> {
        self.member(node)?.hold_next_registry_view_build()
    }

    /// Starts an exited member again from its own database and ports without waiting for it to
    /// become ready or for the members to converge, for a start a scenario holds before then.
    pub(crate) async fn restart_without_waiting(&mut self, node_id: &str) -> io::Result<()> {
        self.member_mut(node_id)?.restart_without_waiting().await
    }

    pub(crate) async fn wait_for_log(&mut self, node: &str, fragment: &str) -> io::Result<()> {
        self.member_mut(node)?.wait_for_log(fragment).await
    }

    /// What member `node_id` logged since its current launch.
    pub(crate) fn current_log(&self, node_id: &str) -> io::Result<String> {
        self.member(node_id)?.log()
    }

    /// How many processes the members' current startups launched, a relaunch after a lost bind
    /// included. A diagnostic process records its evidence as it starts, so a cluster no step
    /// restarted holds one evidence file for each of them.
    #[cfg(feature = "deloxide")]
    pub(crate) fn launched_processes(&self) -> usize {
        let mut launched = 0_usize;
        for process in self.nodes.values() {
            let launches: usize = process.launches().arch_into();
            launched = launched.checked_add(launches).assured(
                "a cluster has at most three members, each launching at most three processes",
            );
        }
        launched
    }

    async fn start_in(
        root: TempDir,
        node_count: usize,
        options: &[ServerProcessOption],
    ) -> io::Result<Self> {
        let start = ProcessClusterStart {
            options: options.to_vec(),
            ..ProcessClusterStart::default()
        };
        Self::start_with(root, node_count, start).await
    }

    async fn start_with(
        root: TempDir,
        node_count: usize,
        start: ProcessClusterStart,
    ) -> io::Result<Self> {
        assert!(matches!(node_count, 1 | NODE_COUNT));
        let certificate_authority = InterconnectTestCa::new(&root)?;
        let mut cluster = Self {
            nodes: BTreeMap::new(),
            frozen: BTreeSet::new(),
            certificate_authority,
            _root: root,
        };
        let started = cluster.start_members(node_count, start).await;
        match started {
            Ok(()) => Ok(cluster),
            #[cfg(feature = "deloxide")]
            Err(failure) => Err(cluster.retain_failed_start(failure)),
            #[cfg(not(feature = "deloxide"))]
            Err(failure) => Err(failure),
        }
    }

    /// Launches the bootstrap member and then each joining member, waiting until each accepts
    /// commands before launching the next, and then until all of them converge. A member joins the
    /// cluster before its readiness wait, so a failed start still holds it.
    async fn start_members(
        &mut self,
        node_count: usize,
        start: ProcessClusterStart,
    ) -> io::Result<()> {
        let bootstrap_root = tempfile::Builder::new()
            .prefix("node-1-")
            .tempdir_in(self._root.path())?;
        let bootstrap = ServerProcess::start_cluster_member(
            bootstrap_root,
            &self.certificate_authority,
            "node-1",
            None,
            ServerProcessLaunch::Direct,
            &start.options_of("node-1"),
            start.bootstrap_held,
        )
        .await?;
        self.nodes.insert("node-1".to_string(), bootstrap);
        let bootstrap = self.member_mut("node-1")?;
        bootstrap.wait_until_ready().await?;
        // A relaunch after a lost bind can move the interconnect listener, so joining members
        // dial the address the bootstrap member listens on once it accepts commands.
        let bootstrap_host = bootstrap.interconnect_endpoint();
        for index in 2..=node_count {
            nervix_primitives::task::consume_budget().await;
            let node_id = format!("node-{index}");
            let node_root = tempfile::Builder::new()
                .prefix(&format!("{node_id}-"))
                .tempdir_in(self._root.path())?;
            let process = ServerProcess::start_cluster_member(
                node_root,
                &self.certificate_authority,
                &node_id,
                Some(&bootstrap_host),
                ServerProcessLaunch::Direct,
                &start.options_of(&node_id),
                None,
            )
            .await?;
            self.nodes.insert(node_id.clone(), process);
            self.member_mut(&node_id)?.wait_until_ready().await?;
        }
        self.convergence().wait().await.map_err(convergence_failure)
    }

    pub(crate) fn node_ids(&self) -> Vec<String> {
        self.nodes.keys().cloned().collect()
    }

    /// Renews member `node_id`'s interconnect certificate and key from the cluster's authority,
    /// replacing the files it reads. Returns the new leaf certificate; the member reads it once
    /// asked to reload its files.
    pub(crate) fn renew_member_interconnect_certificate(
        &self,
        node_id: &str,
    ) -> io::Result<rustls_pki_types::CertificateDer<'static>> {
        self.member(node_id)?
            .renew_interconnect_certificate(&self.certificate_authority)
    }

    /// The address of member `node_id`'s interconnect listener.
    pub(crate) fn member_interconnect_address(
        &self,
        node_id: &str,
    ) -> io::Result<std::net::SocketAddr> {
        Ok(self.member(node_id)?.interconnect_address())
    }

    pub(crate) fn grpc_uri(&self, node_id: &str) -> io::Result<String> {
        Ok(self.member(node_id)?.grpc_uri())
    }

    /// Delivers `signal` to one member. SIGSTOP freezes it with its sockets open, so peers hear
    /// nothing from it and see no reset, until SIGCONT lets it run again.
    pub(crate) fn signal(&mut self, node_id: &str, signal: Signal) -> io::Result<()> {
        self.member(node_id)?.send_signal(signal)?;
        match signal {
            Signal::SIGSTOP => {
                self.frozen.insert(node_id.to_string());
            }
            Signal::SIGCONT => {
                self.frozen.remove(node_id);
            }
            _ => {}
        }
        Ok(())
    }

    /// Waits until one member's process exits, and says how it did.
    pub(crate) async fn wait_for_exit(&mut self, node_id: &str) -> io::Result<ExitStatus> {
        self.member_mut(node_id)?.wait_for_exit().await
    }

    /// Starts an exited member again from its own database and ports, then waits until every
    /// member has converged on the new process. A relaunch after a lost bind moves the listener it
    /// lost, so the members are asked where the new process answers.
    pub(crate) async fn restart(&mut self, node_id: &str) -> io::Result<()> {
        let convergence = self.convergence();
        let member = self.member_mut(node_id)?;
        let relaunch = async {
            member.restart().await?;
            Ok(member.status_endpoint())
        };
        convergence
            .relaunch(node_id, relaunch)
            .await
            .map_err(convergence_failure)
    }

    /// Has another socket hold the ports of the listeners `selection` names on member `node_id`,
    /// whose process has exited, until the cluster is dropped.
    pub(crate) async fn hold_member_ports(
        &mut self,
        node_id: &str,
        selection: StartupPorts,
    ) -> io::Result<()> {
        self.member_mut(node_id)?.hold_ports(selection).await
    }

    /// Checks that member `node_id`'s current startup ended exactly one launch because another
    /// socket held the ports of the listeners `selection` names, and moved them off those ports.
    pub(crate) fn verify_member_relaunched_off_held_ports(
        &mut self,
        node_id: &str,
        selection: StartupPorts,
    ) -> io::Result<()> {
        self.member_mut(node_id)?
            .verify_one_relaunch_off_held_ports(selection)
    }

    /// The node the running members report as leader.
    pub(crate) async fn leader_id(&self) -> io::Result<String> {
        Ok(self.leader_entry().await?.0.clone())
    }

    fn member(&self, node_id: &str) -> io::Result<&ServerProcess> {
        self.nodes.get(node_id).ok_or_else(|| {
            io::Error::other(format!("the process cluster has no member {node_id:?}"))
        })
    }

    fn member_mut(&mut self, node_id: &str) -> io::Result<&mut ServerProcess> {
        self.nodes.get_mut(node_id).ok_or_else(|| {
            io::Error::other(format!("the process cluster has no member {node_id:?}"))
        })
    }

    /// Posts `payload` to the HTTP endpoints of `node_id` under `host` and `path`, as every member
    /// serves them.
    pub(crate) async fn publish_http(
        &self,
        node_id: &str,
        host: &str,
        path: &str,
        payload: &str,
    ) -> io::Result<()> {
        self.member(node_id)?
            .publish_http(host, path, payload)
            .await
    }

    /// The address of `path` on the HTTP listener of `node_id`.
    pub(crate) fn http_uri(&self, node_id: &str, path: &str) -> io::Result<String> {
        Ok(self.member(node_id)?.http_uri(path))
    }

    /// The endpoint `node_id` serves under `host` and `path`, which answers a payload once the
    /// graph completed it.
    pub(crate) fn acknowledging_intake(
        &self,
        node_id: &str,
        host: &str,
        path: &str,
    ) -> io::Result<HttpIntake> {
        let uri = self.http_uri(node_id, path)?;
        Ok(HttpIntake::Acknowledging(AcknowledgedHttpPublisher::new(
            uri,
            host,
            ACKNOWLEDGEMENT_TIMEOUT,
        )))
    }

    /// Posts `payload` to `intake`, an endpoint `node_id` serves, until the endpoint takes it, as
    /// it does once the member has installed it.
    pub(crate) async fn post_until_taken(
        &mut self,
        node_id: &str,
        intake: &HttpIntake,
        payload: &str,
    ) -> io::Result<()> {
        self.member_mut(node_id)?
            .post_until_taken(intake, payload)
            .await
    }

    /// Posts `payload` to the HTTP endpoints of `node_id` until the member admits it, as a member
    /// that has just restarted does once it serves its endpoints again.
    pub(crate) async fn publish_http_eventually(
        &mut self,
        node_id: &str,
        host: &str,
        path: &str,
        payload: &str,
    ) -> io::Result<()> {
        self.member_mut(node_id)?
            .publish_http_eventually(host, path, payload)
            .await
    }

    pub(crate) async fn run_commands(&self, domain: &str, commands: &str) -> io::Result<String> {
        self.leader().await?.run_commands(domain, commands).await
    }

    pub(crate) async fn open_session(&self, domain: &str) -> io::Result<TestSession> {
        self.leader().await?.open_session(domain).await
    }

    /// Delivers SIGKILL to every voter before waiting on any child. An exiting leader therefore
    /// cannot hand its work to a survivor that the scenario has not yet killed.
    pub(crate) async fn kill_all(&mut self) -> io::Result<()> {
        for process in self.nodes.values() {
            process.send_signal(Signal::SIGKILL)?;
        }
        for (node_id, process) in &mut self.nodes {
            nervix_primitives::task::consume_budget().await;
            let status = process.wait_for_exit().await?;
            if status.signal() != Some(nix::libc::SIGKILL) {
                return Err(io::Error::other(format!(
                    "{node_id} exited with {}, not SIGKILL",
                    describe_exit(status)
                )));
            }
        }
        Ok(())
    }

    /// Supervises every persisted voter's full startup concurrently, then waits until they
    /// converge through each process's public status endpoint.
    pub(crate) async fn restart_all(&mut self) -> io::Result<()> {
        try_join_all(self.nodes.values_mut().map(ServerProcess::restart)).await?;
        self.convergence().wait().await.map_err(convergence_failure)
    }

    async fn leader(&self) -> io::Result<&ServerProcess> {
        Ok(self.leader_entry().await?.1)
    }

    /// Asks the members that run, in node order, which node leads, and takes the first answer
    /// that names a running member. A killed or frozen member is neither asked nor taken.
    async fn leader_entry(&self) -> io::Result<(&String, &ServerProcess)> {
        let mut answers = Vec::new();
        for (node_id, process) in &self.nodes {
            nervix_primitives::task::consume_budget().await;
            if process.has_exited() || self.frozen.contains(node_id) {
                continue;
            }
            let status = process
                .status_endpoint()
                .cluster_status(PhaseDeadline::after(STATUS_REQUEST_TIMEOUT))
                .await;
            let status = match status {
                Ok(status) => status,
                Err(error) => {
                    answers.push(format!("{node_id}: {error}"));
                    continue;
                }
            };
            let leader_id = status
                .lines()
                .find_map(|line| line.strip_prefix("raft.current_leader: "));
            let Some(leader_id) = leader_id else {
                answers.push(format!("{node_id}: the status omitted its current leader"));
                continue;
            };
            if let Some((leader_id, leader)) = self.nodes.get_key_value(leader_id)
                && !leader.has_exited()
                && !self.frozen.contains(leader_id)
            {
                return Ok((leader_id, leader));
            }
            answers.push(format!("{node_id}: named leader {leader_id:?}"));
        }
        Err(io::Error::other(format!(
            "no running member named a running member as leader: {answers:?}"
        )))
    }

    /// What every member must report before a scenario continues, and the budget it has.
    fn convergence(&self) -> ClusterConvergence {
        let mut members = BTreeMap::new();
        for (node_id, process) in &self.nodes {
            members.insert(node_id.clone(), process.status_endpoint());
        }
        ClusterConvergence::new(members, CLUSTER_READY_TIMEOUT)
    }
}

/// The failure a step reports when its cluster did not converge, with its whole chain of causes.
fn convergence_failure(report: Report<ConvergenceError>) -> io::Error {
    io::Error::other(format!("{report:#}"))
}

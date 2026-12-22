//! The whole-node check of a node that reloads renewed interconnect credentials: the leader's
//! renewed certificate reaches every connection it opens afterwards, and a peer that dials it
//! afresh trusts it.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The renewed credentials each simulated node holds beside its own, the reload
//!   requests the observer makes of a node's current run, and the plan that renews the leader.
//! - **Depends on.** The whole-node fixture's hosts, faults and client sessions, and the probe
//!   that reads the certificate a listener presents.
//! - **Must not know.** How a node checks or applies its files, beyond the verdict it reports.

use std::{fs, io, path::Path};

use nervix_primitives::sync::watch;
use nervix_server::application::{FileReloadRequests, ReloadParticipant, ReloadVerdict};
use rustls::pki_types::CertificateDer;

use super::{
    Client, ClusterNodeName, DnsResolver, DnsSettings, Fault, FaultRequest, INTERCONNECT_PORT,
    NODES, READY, SemanticTrace, command, consume_budget, host_name, mpsc, presented_certificate,
    ready, request, timeout, wait_for_voters,
};

/// The files a node is renewed with, beside the ones it starts with.
const RENEWED_CERTIFICATE: &str = "renewed-certificate.pem";
const RENEWED_KEY: &str = "renewed-key.pem";

/// The file reload requests of each simulated node's current run, published by the node's host
/// each time it starts the node.
#[derive(Clone)]
pub(super) struct ReloadHandles {
    runs: [watch::Sender<Option<FileReloadRequests>>; NODES.len()],
}

impl ReloadHandles {
    pub(super) fn new() -> Self {
        Self {
            runs: std::array::from_fn(|_| watch::Sender::new(None)),
        }
    }

    /// The node `name` started a run that serves `requests`.
    pub(super) fn started(&self, name: &str, requests: FileReloadRequests) {
        if let Some(run) = self.slot(name) {
            run.send_replace(Some(requests));
        }
    }

    fn slot(&self, name: &str) -> Option<&watch::Sender<Option<FileReloadRequests>>> {
        let position = NODES.iter().position(|node| *node == name)?;
        self.runs.get(position)
    }

    /// Asks the current run of node `name` to reload its files and waits for its verdict.
    async fn reload(&self, name: &str) -> io::Result<ReloadVerdict> {
        let Some(run) = self.slot(name) else {
            return Err(io::Error::other(format!("{name} is not a simulated node")));
        };
        let mut current = run.subscribe();
        let requests = timeout(READY, async {
            loop {
                consume_budget().await;
                if let Some(requests) = current.borrow_and_update().clone() {
                    return Ok(requests);
                }
                if current.changed().await.is_err() {
                    return Err(io::Error::other(format!("{name}'s host stopped")));
                }
            }
        })
        .await
        .map_err(|_| io::Error::other(format!("{name} never started a run")))??;
        let pending = requests.request();
        timeout(READY, requests.finished(pending))
            .await
            .map_err(|_| io::Error::other(format!("{name} never finished its file reload")))
    }
}

/// Issues the credentials `directory`'s node is renewed with, beside the ones it starts with.
pub(super) fn stage_renewal(
    directory: &Path,
    issue: impl FnOnce(&Path, &Path) -> io::Result<()>,
) -> io::Result<()> {
    issue(
        &directory.join(RENEWED_CERTIFICATE),
        &directory.join(RENEWED_KEY),
    )
}

/// Replaces the credentials of the node in `directory` with its renewed ones, each file by one
/// rename, as a renewal that writes its files in place does.
fn install_renewal(directory: &Path) -> io::Result<()> {
    fs::rename(
        directory.join(RENEWED_CERTIFICATE),
        directory.join("certificate.pem"),
    )?;
    fs::rename(directory.join(RENEWED_KEY), directory.join("key.pem"))
}

/// The leaf certificate node `name` presents on its interconnect listener to a new connection.
async fn presented_leaf(name: &str) -> io::Result<CertificateDer<'static>> {
    let resolver = DnsResolver::simulated(DnsSettings::default());
    let addresses = resolver
        .resolve(name, INTERCONNECT_PORT, READY)
        .await
        .map_err(|report| io::Error::other(format!("{report:#}")))?;
    let Some(address) = addresses.into_iter().next() else {
        return Err(io::Error::other(format!("{name} resolved to no address")));
    };
    presented_certificate::presented_leaf(address).await
}

/// Renews the leader's credentials, reloads them, and then requires every connection that needs
/// them to work: the leader's own, opened again once it applied them, and those of a follower
/// that restarts and dials it afresh, while the other follower is cut off so that every commit
/// needs both.
pub(super) async fn credential_reload_plan(
    trace: SemanticTrace,
    observer: &Client,
    faults: mpsc::Sender<FaultRequest>,
    reloads: ReloadHandles,
    root: &Path,
    leader: ClusterNodeName,
) -> io::Result<()> {
    let renewed = host_name(&leader)?;
    let mut followers = NODES.into_iter().filter(|name| *name != renewed);
    let (Some(restarted), Some(isolated)) = (followers.next(), followers.next()) else {
        return Err(io::Error::other("the leader leaves two followers"));
    };

    let unchanged = reloads.reload(isolated).await?;
    assert_eq!(
        unchanged,
        ReloadVerdict::Applied {
            changed: Vec::new()
        },
        "a reload of the files a node already uses changes nothing"
    );
    trace.record(
        "observer",
        format!("{isolated} reloaded its unchanged files and changed nothing"),
    );

    let directory = root.join(renewed);
    let original = presented_certificate::leaf_of_file(&directory.join("certificate.pem"))?;
    let renewal = presented_certificate::leaf_of_file(&directory.join(RENEWED_CERTIFICATE))?;
    assert_eq!(presented_leaf(renewed).await?, original);
    install_renewal(&directory)?;
    assert_eq!(
        presented_leaf(renewed).await?,
        original,
        "renewed files change nothing until the node is asked to reload them"
    );

    let verdict = reloads.reload(renewed).await?;
    assert_eq!(
        verdict,
        ReloadVerdict::Applied {
            changed: vec![ReloadParticipant::InterconnectCredentials]
        }
    );
    assert_eq!(presented_leaf(renewed).await?, renewal);
    trace.record(
        "observer",
        format!("{renewed} reloaded its renewed credentials and presents them"),
    );
    // The leader retired every connection it had opened with its earlier credentials, so this
    // commit reaches the followers through connections that present the renewed ones.
    command(observer, "CREATE UNPACED DOMAIN created_after_the_renewal;").await?;
    trace.record(
        "observer",
        "the leader replicated a commit through its renewed connections",
    );

    request(&faults, Fault::Crash(restarted)).await?;
    request(&faults, Fault::Restart(restarted)).await?;
    let returned = ready(restarted).await?;
    wait_for_voters(&returned, &NODES).await?;
    request(&faults, Fault::Partition(isolated)).await?;
    trace.record(
        "observer",
        format!("{restarted} restarted and {isolated} is cut off from its peers"),
    );
    // A commit now needs the restarted follower, whose new run reached the renewed leader only by
    // trusting the certificate it presents and was reached only by trusting the one it dials with.
    command(
        &returned,
        "CREATE UNPACED DOMAIN created_through_a_peer_that_dialed_the_renewed_leader;",
    )
    .await?;
    request(&faults, Fault::Repair(isolated)).await?;
    trace.record(
        "observer",
        format!("{restarted} committed through the renewed leader with {isolated} cut off"),
    );
    Ok(())
}

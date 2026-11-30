//! The trust shared by the connections of a client that reads its host's store for each of them,
//! explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariant of two connections that open at once: whichever finding is published,
//!   it pairs a configuration with the anchors that configuration was made from, and a connection
//!   shares one only when it read the same anchors.
//! - **Depends on.** The production owner of the shared finding, the boundary's tasks, and the
//!   model harness's Shuttle runner.
//! - **Must not know.** The host's real trust store, or how a connection is dialled.

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_dfs;
use nervix_primitives::task::spawn;
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};

use super::*;

/// The anchors of a trust store that holds one generated authority.
fn anchors() -> RootCertStore {
    let key = KeyPair::generate().assured("the key generator has entropy");
    let mut authority = CertificateParams::new(Vec::new())
        .assured("a certificate without names has no invalid name");
    authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let authority = authority
        .self_signed(&key)
        .assured("an authority signs its own certificate");
    let mut anchors = RootCertStore::empty();
    anchors
        .add(authority.der().clone())
        .assured("a generated authority is a trust anchor");
    anchors
}

/// A reading of a store that yields `anchors` whole.
fn reading(anchors: &RootCertStore) -> HostTrustStore {
    HostTrustStore {
        anchors: anchors.clone(),
        unread: Vec::new(),
        rejected: Vec::new(),
    }
}

fn configuration(trust: &HostTrust, anchors: &RootCertStore) -> StdArc<RustlsClientConfig> {
    trust
        .configuration(reading(anchors))
        .assured("the default policy makes a configuration")
}

#[test]
fn shuttle_connections_opening_at_once_never_share_the_trust_of_another_reading() {
    nervix_crypto::tls::install_default_provider();
    let before = StdArc::new(anchors());
    let after = StdArc::new(anchors());
    check_dfs(
        move || shuttle::future::block_on(open_at_once(before.clone(), after.clone())),
        None,
    );
}

/// Opens two connections at once, one that read the store as `before` holds it and one as `after`
/// does, and then two more that read it as `after` holds it.
async fn open_at_once(before: StdArc<RootCertStore>, after: StdArc<RootCertStore>) {
    let trust = Arc::new(HostTrust {
        identity: StdArc::new(NoIdentity),
        policy: OutwardTlsPolicy::default(),
        latest: ArcSwapOption::empty(),
    });
    let mut openings = Vec::new();
    for anchors in [before.clone(), after.clone()] {
        let trust = trust.clone();
        openings.push(spawn(async move { configuration(&trust, &anchors) }));
    }
    let mut opened = Vec::new();
    for opening in openings {
        opened.push(opening.await.assured("a bounded opening completes"));
    }
    assert!(!StdArc::ptr_eq(&opened[0], &opened[1]));
    let published = trust
        .latest
        .load_full()
        .assured("every opening that found a new store publishes its finding");
    if StdArc::ptr_eq(&published.config, &opened[0]) {
        assert_eq!(published.anchors.roots, before.roots);
    } else {
        assert!(StdArc::ptr_eq(&published.config, &opened[1]));
        assert_eq!(published.anchors.roots, after.roots);
    }

    // Whichever finding is published, a connection that reads the store as it is now shares a
    // configuration of these anchors, and the one after it shares that.
    let next = configuration(&trust, &after);
    assert!(!StdArc::ptr_eq(&next, &opened[0]));
    let shared = configuration(&trust, &after);
    assert!(StdArc::ptr_eq(&next, &shared));
}

/// An identity for a client no server asks for one.
#[derive(Debug)]
struct NoIdentity;

impl ResolvesClientCert for NoIdentity {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[rustls::SignatureScheme],
    ) -> Option<StdArc<rustls::sign::CertifiedKey>> {
        None
    }

    fn has_certs(&self) -> bool {
        false
    }
}

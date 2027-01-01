//! Client mount version quiesce classification unit tests.
//!
//! Layer: test harness.
//! - **Owns.** Verification that a client change affecting only the mounted resource version
//!   classifies as `ModelChangeAspect::ClientMountVersion` (`Dynamic`), while any other client
//!   change continues to classify as `ModelChangeAspect::ClientConfig` (`DomainPause`).
//! - **Depends on.** `crate::quiesce` and `crate::CreateClientHttp`.
//! - **Must not know.** Runtime execution or scheduler placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nonzero_ext::nonzero;

use super::{ActivationAction, DynamicModelUpdate, ModelChangeAspect, QuiesceLevel};
use crate::{
    ClientConfig, ClientConfigEntry, ClientResourceMount, CreateClientHttp, Model, ModelKind,
    ModelName, NodeRef,
};

fn named<N>(raw: &str) -> N
where
    N: TryFrom<&'static str>,
    N::Error: std::fmt::Debug,
{
    let leaked: &'static str = Box::leak(raw.to_string().into_boxed_str());
    N::try_from(leaked).expect("fixture identifier is valid")
}

#[test]
fn a_client_mount_version_change_reloads_live_while_other_client_changes_pause_the_domain() {
    let base = CreateClientHttp {
        labels: Default::default(),
        name: named("api"),
        max_requests: Some(nonzero!(4u32)),
        mount: Some(ClientResourceMount {
            resource: named("api_auth"),
            version: 1,
        }),
        config: ClientConfig::from(vec![ClientConfigEntry {
            key: "endpoint".to_string(),
            value: "https://api.example".to_string(),
        }]),
    };

    let mut rotated = base.clone();
    rotated.mount.as_mut().expect("client has mount").version = 2;
    let changes =
        Model::ClientHttp(base.clone()).change_aspects_against(&Model::ClientHttp(rotated));
    assert_eq!(changes.aspects(), &[ModelChangeAspect::ClientMountVersion]);
    assert_eq!(changes.quiesce_level(), QuiesceLevel::Dynamic);
    assert_eq!(
        changes.dynamic_updates(),
        &[DynamicModelUpdate::ClientMountVersion {
            client: named("api"),
        }]
    );
    let update = &changes.dynamic_updates()[0];
    assert_eq!(
        update.node(),
        NodeRef::new(ModelKind::Client, named::<ModelName>("api"))
    );
    assert_eq!(update.activation(), ActivationAction::Activate);

    let mut rebound_other_resource = base.clone();
    rebound_other_resource
        .mount
        .as_mut()
        .expect("client has mount")
        .resource = named("other_auth");
    let changes = Model::ClientHttp(base.clone())
        .change_aspects_against(&Model::ClientHttp(rebound_other_resource));
    assert_eq!(changes.aspects(), &[ModelChangeAspect::ClientConfig]);
    assert_eq!(changes.quiesce_level(), QuiesceLevel::DomainPause);

    let mut unmounted = base.clone();
    unmounted.mount = None;
    let changes =
        Model::ClientHttp(base.clone()).change_aspects_against(&Model::ClientHttp(unmounted));
    assert_eq!(changes.aspects(), &[ModelChangeAspect::ClientConfig]);
    assert_eq!(changes.quiesce_level(), QuiesceLevel::DomainPause);

    let mut reconfigured = base.clone();
    reconfigured
        .mount
        .as_mut()
        .expect("client has mount")
        .version = 2;
    reconfigured.config = ClientConfig::from(vec![ClientConfigEntry {
        key: "endpoint".to_string(),
        value: "https://next.example".to_string(),
    }]);
    let changes =
        Model::ClientHttp(base.clone()).change_aspects_against(&Model::ClientHttp(reconfigured));
    assert_eq!(changes.aspects(), &[ModelChangeAspect::ClientConfig]);
    assert_eq!(changes.quiesce_level(), QuiesceLevel::DomainPause);

    let mut resized = base.clone();
    resized.max_requests = Some(nonzero!(8u32));
    let changes = Model::ClientHttp(base).change_aspects_against(&Model::ClientHttp(resized));
    assert_eq!(changes.aspects(), &[ModelChangeAspect::ClientConfig]);
    assert_eq!(changes.quiesce_level(), QuiesceLevel::DomainPause);
}

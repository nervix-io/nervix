//! The services of parametrizer partitions that the runtime's unit tests install and control.
//!
//! Layer: test harness.
//!
//! - **Owns.** A follower's service with or without the table of the partition's owner, the owner's
//!   own service, and the publications and placements a test makes through them.
//! - **Depends on.** The production services of parametrizer partitions and their installation.
//! - **Must not know.** Which test uses a partition, or what follows its table.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// A partition table a test controls: the service this node keeps for one partition, either a
/// follower's with the scheduled owner's complete table already in its view, or the owner's own.
pub(in crate::runtime) struct TestBranchPartition {
    pub(in crate::runtime) service: Arc<ParametrizerPartitionService>,
}

impl TestBranchPartition {
    /// Applies the owner's next decisions about `changes`, as one publication of version
    /// `version`, the way a publication from the owner reaches this node.
    #[cfg(test)]
    pub(in crate::runtime) fn publish(
        &self,
        version: u64,
        changes: impl IntoIterator<Item = (BranchKey, u64, BranchDecisionKind)>,
    ) {
        let publication = BranchTablePublication {
            subject: self.service.subject.clone(),
            follows: self.service.view.load().version,
            version,
            changes: changes
                .into_iter()
                .map(|(key, incarnation, kind)| BranchDecisionChange {
                    key: BranchKey::to_remote_key(&Some(key)),
                    incarnation,
                    kind,
                    wasm: BranchWasmStates::none(),
                })
                .collect(),
        };
        assert!(
            self.service.publish(&publication),
            "the test publication applies to the table it follows"
        );
    }

    /// Replaces this node's view with the owner's complete table holding `branches` at
    /// `version`, the way a node takes the table that it reads for a branch it lacks.
    pub(in crate::runtime) fn replace(
        &self,
        version: u64,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        let question = self.service.confirmation.begin_question();
        let owner = self.service.scheduled_owner.clone();
        self.service
            .take_read_table(&test_table_view(owner, version, branches), question);
    }

    /// Places `key` in the partition this node owns, as its owner does for a first record of the
    /// key accepted at `at`, and publishes the decision to this node's view. Returns the branch's
    /// incarnation.
    #[cfg(test)]
    pub(in crate::runtime) async fn place(&self, key: &BranchKey, at: Timestamp) -> u64 {
        let mut guard = self.service.owner.lock().await;
        let owner = guard
            .as_mut()
            .expect("the test partition is owned by this node");
        let ordered = owner
            .table
            .ordered(key.clone())
            .expect("a test key names one tenant");
        let placed = owner.place(ordered, at);
        if let Some(publication) = &placed.publication {
            assert!(
                self.service.publish_own(owner, publication),
                "the view of a test partition misses no decision"
            );
        }
        placed.incarnation
    }

    /// Replaces this partition's service on `runtime` with a successor service that carries over
    /// its held parts and adopts `branches` at `version`.
    #[cfg(test)]
    pub(in crate::runtime) fn succeed(
        &self,
        runtime: &Runtime,
        version: u64,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) -> Self {
        let next = runtime.install_test_partition_service(
            self.service.subject.clone(),
            None,
            self.service.scheduled_owner.clone(),
        );
        next.replace(version, branches);
        next
    }
}

/// The order of the keys a test partition holds: one text field, `tenant`.
pub(in crate::runtime) fn tenant_order() -> BranchKeyOrder {
    BranchKeyOrder::of(&[nervix_models::SchemaField {
        name: nervix_models::FieldName::parse("tenant").expect("valid test field"),
        ty: nervix_models::ParseAsType::String,
        optional: false,
        sensitive: false,
    }])
}

pub(in crate::runtime) fn test_table_view(
    owner: ClusterNodeName,
    version: u64,
    branches: impl IntoIterator<Item = (BranchKey, u64)>,
) -> BranchTableView {
    BranchTableView::replace_from_wire(
        tenant_order(),
        owner,
        version,
        branches
            .into_iter()
            .map(|(key, incarnation)| BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key)),
                incarnation,
                draining: false,
                wasm: BranchWasmStates::none(),
            })
            .collect(),
    )
    .expect("the test table holds valid keys")
}

impl Runtime {
    /// Installs the service of `parametrizer`'s partition `unit` in `domain` on this node, with
    /// the complete table of `owner` holding `branches` at version 1, for a follower test.
    pub(in crate::runtime) fn install_test_branch_partition(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        owner: ClusterNodeName,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) -> TestBranchPartition {
        let partition =
            self.install_test_branch_partition_without_table(domain, parametrizer, unit, owner);
        partition.replace(1, branches);
        partition
    }

    /// Installs the service of `parametrizer`'s partition `unit` in `domain` as this node, `owner`,
    /// owns it, with an empty registry of up to 64 branches, for a test whose units follow a
    /// partition this node decides.
    #[cfg(test)]
    pub(in crate::runtime) fn install_test_owned_branch_partition(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        self.install_test_owned_branch_partition_of_epoch(
            domain,
            parametrizer,
            unit,
            PartitionEpochNumber::FIRST,
            owner,
        )
    }

    /// Installs the service of `parametrizer`'s partition `unit` in `domain` on this node before
    /// any table of `owner` has reached it, as a follower node holds it until the owner's first
    /// complete publication arrives.
    pub(in crate::runtime) fn install_test_branch_partition_without_table(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        self.install_test_branch_partition_of_epoch(
            domain,
            parametrizer,
            unit,
            PartitionEpochNumber::FIRST,
            owner,
        )
    }

    /// The same for the partition `unit` of the count that `epoch` began, as a node holds it once
    /// the parametrizer's partition count changed.
    pub(in crate::runtime) fn install_test_branch_partition_of_epoch(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        epoch: PartitionEpochNumber,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
            epoch,
        };
        self.install_test_partition_service(subject, None, owner)
    }

    /// Installs the service of the partition `subject`, which `owner` decides, with the `registry`
    /// it decides by when that is this node. A service already installed for the unit hands over
    /// the parts its view holds, as a new epoch's service takes them in production.
    pub(super) fn install_test_partition_service(
        &self,
        subject: BranchPartitionSubject,
        registry: Option<ParametrizerPartition>,
        owner: ClusterNodeName,
    ) -> TestBranchPartition {
        let replaced =
            self.installed_branch_partition(&subject.domain, &subject.parametrizer, subject.unit);
        let freeze = OwnershipHandoffFreezeState::of_unit(self, partition_key(&subject));
        let changes = self.parametrizer_branch_changes(&subject.domain, &subject.parametrizer);
        let service = ParametrizerPartitionService::new(
            subject,
            registry,
            owner,
            RelayPartitioning::Whole,
            tenant_order(),
            self.next_branch_place_request(),
            freeze,
            replaced.as_deref(),
            changes,
        );
        self.install_partition_service(&service, replaced.as_deref());
        TestBranchPartition { service }
    }
}

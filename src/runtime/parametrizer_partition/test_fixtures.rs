//! Partition tables that a test controls, for the tests of the units that follow them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "test fixture construction remains outside product execution"
    )
)]

use super::*;

impl ServiceOrigin<'_> {
    /// The origin of a partition's first service on the node of `runtime`.
    pub(super) fn on(runtime: &Runtime, subject: &BranchPartitionSubject) -> Self {
        Self {
            freeze: OwnershipHandoffFreezeState::of_unit(runtime, partition_key(subject)),
            parametrizer_changes: runtime
                .parametrizer_branch_changes(&subject.domain, &subject.parametrizer),
            ..Self::default()
        }
    }
}

/// A partition table a test controls: the service this node keeps for one partition, either a
/// follower's with the scheduled owner's complete table already in its view, or the owner's own.
#[derive(Clone)]
pub(in crate::runtime) struct TestBranchPartition {
    pub(in crate::runtime) service: Arc<ParametrizerPartitionService>,
}

impl TestBranchPartition {
    /// Applies the owner's next decisions about `changes`, as one publication of version
    /// `version`, the way a publication from the owner reaches this node. Returns `false` when the
    /// service has already been superseded or its table no longer stands at the revision the
    /// publication follows.
    #[cfg(test)]
    pub(in crate::runtime) fn try_publish(
        &self,
        version: u64,
        changes: impl IntoIterator<Item = (BranchKey, u64, BranchDecisionKind)>,
    ) -> bool {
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
        self.service.publish(&publication, &FormerViews::default())
    }

    /// Applies the owner's next decisions about `changes`, as one publication of version
    /// `version`, the way a publication from the owner reaches this node.
    #[cfg(test)]
    pub(in crate::runtime) fn publish(
        &self,
        version: u64,
        changes: impl IntoIterator<Item = (BranchKey, u64, BranchDecisionKind)>,
    ) {
        assert!(
            self.try_publish(version, changes),
            "the test publication applies to the table it follows"
        );
    }

    /// Has another partition take over the branch that `key` has in `incarnation`. The owner tells
    /// this node only that the branch left, as version `version` of its table.
    #[cfg(test)]
    pub(in crate::runtime) fn give_away(&self, version: u64, key: &BranchKey, incarnation: u64) {
        let steps = [BranchDecisionKind::Release, BranchDecisionKind::Remove];
        self.publish(version, steps.map(|step| (key.clone(), incarnation, step)));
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
            .take_read_table(owners_test_table(owner, version, branches), question);
    }

    /// The same for the table of an owner that took the partition over, and began with `start`.
    #[cfg(test)]
    pub(in crate::runtime) fn replace_recovered(
        &self,
        start: BranchTableStart,
        version: u64,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        let question = self.service.confirmation.begin_question();
        let owner = self.service.scheduled_owner.clone();
        let table = owners_test_table(owner, version, branches).of_owner_begun_with(start);
        self.service.take_read_table(table, question);
    }

    /// Replaces this node's view with the owner's complete table holding `branches` at `version`,
    /// sharing branch work counts already held by `former` (as during a partition transition).
    #[cfg(test)]
    pub(in crate::runtime) fn replace_with_former(
        &self,
        version: u64,
        former: &Self,
        branches: impl IntoIterator<Item = (BranchKey, u64)>,
    ) {
        let owner = self.service.scheduled_owner.clone();
        self.service.replace_view(
            owners_test_table(owner, version, branches),
            &FormerViews::of(vec![former.service.clone()]),
        );
    }

    /// The count that rows of `key`'s branch of `incarnation` get, when they reach this node before
    /// any table that names the branch and its owner cannot be asked.
    #[cfg(test)]
    pub(in crate::runtime) fn count_ahead(&self, key: &BranchKey, incarnation: u64) -> BranchWork {
        self.service
            .count_ahead(key, incarnation, &FormerViews::default())
            .expect("the node goes by the view of the test partition")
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
                self.service.publish(publication, &FormerViews::default()),
                "the owner's decision applies to the table it publishes"
            );
        }
        placed.incarnation
    }

    /// Replaces this partition's service on `runtime` with a successor service that carries over
    /// its held parts and adopts `branches` at `version`.
    #[cfg(all(test, feature = "shuttle"))]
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

impl ParametrizerPartitionService {
    /// Takes the owner's complete `table`, which this node began to read by itself after `question`
    /// was asked, and heard nothing of the owner since.
    pub(super) fn take_read_table(&self, table: OwnersTable, question: u64) {
        let heard = self.view.load().heard;
        let reading = self.follow_own_reading(heard, question, table, &FormerViews::default());
        assert_eq!(
            reading,
            publication::OwnReading::Followed,
            "the node goes by the view that takes the table"
        );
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

/// What the owner of a test partition began with, unless the test names another start: an empty
/// registry, before any branch of the test took input. No branch is lost with such an owner, which
/// began every one of them itself.
pub(in crate::runtime) fn test_table_start() -> BranchTableStart {
    BranchTableStart {
        lineage: nervix_models::CheckpointLineage::new(1),
        revision: 0,
        at: Some(Timestamp::from_unix_nanos(0)),
    }
}

/// What an owner began with that took a test partition over when the domain's time was `at`. The
/// copy of the registry it went on from was made at `revision`.
#[cfg(test)]
pub(in crate::runtime) fn recovered_table_start(revision: u64, at: Timestamp) -> BranchTableStart {
    BranchTableStart {
        lineage: nervix_models::CheckpointLineage::new(2),
        revision,
        at: Some(at),
    }
}

#[cfg(test)]
impl OwnersTable {
    /// The same table of an owner that began with `start`.
    pub(super) fn of_owner_begun_with(self, start: BranchTableStart) -> Self {
        Self { start, ..self }
    }
}

/// `owner`'s complete table of `branches`, at `version`.
pub(super) fn owners_test_table(
    owner: ClusterNodeName,
    version: u64,
    branches: impl IntoIterator<Item = (BranchKey, u64)>,
) -> OwnersTable {
    OwnersTable {
        owner,
        start: test_table_start(),
        table: test_table(version, branches),
    }
}

pub(super) fn test_table(
    version: u64,
    branches: impl IntoIterator<Item = (BranchKey, u64)>,
) -> BranchTable {
    let entries: Vec<_> = branches
        .into_iter()
        .map(|(key, incarnation)| BranchTableEntryWire {
            key: BranchKey::to_remote_key(&Some(key)),
            incarnation,
            standing: BranchTableStanding::Living,
            wasm: BranchWasmStates::none(),
        })
        .collect();
    let order = entries
        .first()
        .and_then(|entry| order_of_remote_key(&entry.key))
        .unwrap_or_else(tenant_order);
    BranchTable::from_wire(order, version, entries).expect("the test table holds valid keys")
}

/// The branch-key order inferred from a remote test key's field names and runtime value types.
fn order_of_remote_key(key: &nervix_models::RemoteBranchKey) -> Option<BranchKeyOrder> {
    let raw_fields = match key {
        nervix_models::BranchKeyFields::Unparametrized => return None,
        nervix_models::BranchKeyFields::Direct(fields) => fields.as_ref(),
        nervix_models::BranchKeyFields::Inherited(inherited) => inherited.fields.as_ref(),
    };
    if raw_fields.is_empty() {
        return None;
    }
    let fields: Vec<_> = raw_fields
        .iter()
        .map(|field| nervix_models::SchemaField {
            name: nervix_models::FieldName::parse(&field.name).expect("valid test field"),
            ty: parse_as_type_of_remote_value(&field.value),
            optional: false,
            sensitive: false,
        })
        .collect();
    Some(BranchKeyOrder::of(&fields))
}

fn parse_as_type_of_remote_value(
    value: &nervix_models::RemoteRuntimeValue,
) -> nervix_models::ParseAsType {
    use nervix_models::{ParseAsType, RemoteRuntimeValue};
    match value {
        RemoteRuntimeValue::U8(_) => ParseAsType::U8,
        RemoteRuntimeValue::I8(_) => ParseAsType::I8,
        RemoteRuntimeValue::U16(_) => ParseAsType::U16,
        RemoteRuntimeValue::I16(_) => ParseAsType::I16,
        RemoteRuntimeValue::U32(_) => ParseAsType::U32,
        RemoteRuntimeValue::I32(_) => ParseAsType::I32,
        RemoteRuntimeValue::U64(_) => ParseAsType::U64,
        RemoteRuntimeValue::I64(_) => ParseAsType::I64,
        RemoteRuntimeValue::Bool(_) => ParseAsType::Bool,
        RemoteRuntimeValue::String(_) => ParseAsType::String,
        RemoteRuntimeValue::Datetime(_) => ParseAsType::Datetime,
        RemoteRuntimeValue::F32(_) => ParseAsType::F32,
        RemoteRuntimeValue::F64(_) => ParseAsType::F64,
        RemoteRuntimeValue::Duration(_) => ParseAsType::Duration,
        RemoteRuntimeValue::Decimal(decimal) => ParseAsType::Decimal(
            nervix_models::DecimalDigits::new(
                u64::from(decimal.precision),
                u64::from(decimal.scale),
            )
            .expect("valid test decimal digits")
            .into(),
        ),
        RemoteRuntimeValue::Array(_) | RemoteRuntimeValue::Vec(_) => {
            panic!("test_table keys carry scalar fields")
        }
    }
}

/// The view of a node that follows `owner`'s table of `branches`, at `version`.
#[cfg(test)]
pub(in crate::runtime) fn test_table_view(
    owner: ClusterNodeName,
    version: u64,
    branches: impl IntoIterator<Item = (BranchKey, u64)>,
) -> BranchTableView {
    BranchTableView::following_test_table(&owners_test_table(owner, version, branches))
}

#[cfg(test)]
impl BranchTableView {
    /// The view of a node that follows `owner`'s table of `entries`, at version 1.
    pub(in crate::runtime) fn of_test_table(
        owner: ClusterNodeName,
        entries: Vec<BranchTableEntryWire>,
    ) -> Self {
        Self::of_ordered_test_table(tenant_order(), owner, entries)
    }

    /// The view of a node that follows `owner`'s table of `entries` under `order`, at version 1.
    pub(in crate::runtime) fn of_ordered_test_table(
        order: BranchKeyOrder,
        owner: ClusterNodeName,
        entries: Vec<BranchTableEntryWire>,
    ) -> Self {
        let table =
            BranchTable::from_wire(order, 1, entries).expect("the test table holds valid keys");
        Self::following_test_table(&OwnersTable {
            owner,
            start: test_table_start(),
            table,
        })
    }

    fn following_test_table(followed: &OwnersTable) -> Self {
        let former = FormerViews::default();
        let clock = DomainClockLifecycle::new(
            DomainName::parse("default").expect("the test domain has a valid name"),
        );
        let counts = ViewCounts {
            view: ViewGeneration(1),
            clock: &clock,
            former: &former,
            unnamed: counted_view::UnnamedLifetimes::OverOncePassed,
        };
        Self::empty(followed.table.branches.order().clone())
            .following(followed, &counts)
            .view
    }
}

impl Runtime {
    /// The clock of `domain`, or one that nobody installs when the test's runtime does not run the
    /// domain.
    pub(super) fn test_partition_clock(&self, domain: &DomainName) -> DomainClockLifecycle {
        self.domain_clock_lifecycle(domain)
            .unwrap_or_else(|_| DomainClockLifecycle::new(domain.clone()))
    }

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
    /// owns it, with an empty registry of up to `limit` branches, for a test whose units follow a
    /// partition this node decides.
    #[cfg(feature = "shuttle")]
    pub(in crate::runtime) fn install_test_owned_branch_partition_with_limit(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        owner: ClusterNodeName,
        limit: NonZeroUsize,
    ) -> TestBranchPartition {
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
            epoch: PartitionEpochNumber::FIRST,
        };
        let registry = ParametrizerPartition::new(
            subject.clone(),
            Some(limit),
            std::time::Duration::from_secs(3600),
            Vec::new(),
            tenant_order(),
            nervix_models::CheckpointLineage::new(1).into(),
        );
        self.install_test_partition_service(subject, Some(registry), owner)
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
        let replaced = self
            .inner
            .parametrizer_partitions
            .get(&partition_key(&subject));
        let service = ParametrizerPartitionService::new(
            subject.clone(),
            registry,
            owner,
            tenant_order(),
            self.next_branch_place_request(),
            self.test_partition_clock(&subject.domain),
            ServiceOrigin {
                replaced: replaced.as_deref(),
                ..ServiceOrigin::on(self, &subject)
            },
        );
        self.install_partition_service(&service);
        TestBranchPartition { service }
    }
}

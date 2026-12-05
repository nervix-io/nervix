//! Where each section sits in an archive.
//!
//! ```text
//! manifest.rkyv
//! users.rkyv                                              (cluster backups)
//! domains/<domain>/domain.rkyv
//! domains/<domain>/partitions.rkyv                        (inherited or retained inherited partitions)
//! domains/<domain>/models.plexus
//! domains/<domain>/resources/<resource>/<version>/version.rkyv
//! domains/<domain>/resources/<resource>/<version>/archive.tar   (unless WITHOUT RESOURCES)
//! domains/<domain>/state/wasm_processor/<processor>/<unit>/<branch>/descriptor.rkyv
//! domains/<domain>/state/wasm_processor/<processor>/<unit>/<branch>/guest.bin
//! domains/<domain>/state/inferencer/<inferencer>/<unit>/<branch>/descriptor.rkyv
//! domains/<domain>/state/inferencer/<inferencer>/<unit>/<branch>/state.bin
//! domains/<domain>/state/kafka_offset/<ingestor>/<unit>/offsets.rkyv
//! domains/<domain>/state/branch_lifecycle/<kind>/<processor>/<unit>/branches.rkyv
//! domains/<domain>/state/materialized_relay/<relay>/<unit>/descriptor.rkyv
//! domains/<domain>/state/materialized_relay/<relay>/<unit>/groups/<group>/identities.rkyv
//! domains/<domain>/state/materialized_relay/<relay>/<unit>/groups/<group>/columns.arrow
//! domains/<domain>/state/deduplicator/<deduplicator>/<unit>/<branch>/descriptor.rkyv
//! domains/<domain>/state/deduplicator/<deduplicator>/<unit>/<branch>/groups/<group>/keys.arrow
//! domains/<domain>/state/window_processor/<processor>/<unit>/<branch>/descriptor.rkyv
//! domains/<domain>/state/window_processor/<processor>/<unit>/<branch>/groups/<group>/input.arrow
//! domains/<domain>/state/window_processor/<processor>/<unit>/<branch>/groups/<group>/arguments.arrow
//! ```
//!
//! A path is for people and for tar tools; a reader identifies each section by the manifest entry
//! that names it, never by parsing the path. Names are written as they are, except that a resource
//! named `.` or `..` is written `%2E` or `%2E%2E`, because those segments mean something else to
//! every filesystem. `%` is outside the name alphabet, so the escape cannot collide with a name.

use std::{borrow::Cow, fmt, num::NonZeroU64};

use error_stack::Report;
use nervix_models::{BranchKeyFingerprint, DomainName, ModelKind, ModelName, ResourceName, Unit};

use crate::error::ArchiveReadError;

/// The manifest's own path, which is always the archive's first entry.
pub(crate) const MANIFEST_PATH: &str = "manifest.rkyv";

/// The longest section path a manifest may name: Linux's `PATH_MAX`, far above the longest path the
/// writer produces.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the backup and restore chapter's archive format limits a section path to 4096 \
                  bytes, Linux's PATH_MAX, far above the 417-byte longest path the writer produces"
    )
)]
const MAX_PATH_BYTES: usize = 4096;

/// A validated relative path of one section inside an archive.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SectionPath(String);

impl SectionPath {
    /// The users of a cluster backup.
    pub fn users() -> Self {
        Self("users.rkyv".to_string())
    }

    /// A domain's lifecycle, clock and resource catalog.
    pub fn domain_record(domain: &DomainName) -> Self {
        Self(format!("{}/domain.rkyv", domain_directory(domain)))
    }

    /// A domain's Models as canonical Plexus.
    pub fn domain_models(domain: &DomainName) -> Self {
        Self(format!("{}/models.plexus", domain_directory(domain)))
    }

    /// The committed inherited topology, including state-bearing epochs and holding units.
    pub fn domain_partitions(domain: &DomainName) -> Self {
        Self(format!("{}/partitions.rkyv", domain_directory(domain)))
    }

    /// The catalog metadata of one resource version.
    pub fn resource_version_record(
        domain: &DomainName,
        resource: &ResourceName,
        version: NonZeroU64,
    ) -> Self {
        Self(format!(
            "{}/version.rkyv",
            version_directory(domain, resource, version)
        ))
    }

    /// The original archive of one resource version.
    pub fn resource_archive(
        domain: &DomainName,
        resource: &ResourceName,
        version: NonZeroU64,
    ) -> Self {
        Self(format!(
            "{}/archive.tar",
            version_directory(domain, resource, version)
        ))
    }

    /// The descriptor of one WASM processor branch's saved guest state.
    pub fn wasm_state_descriptor(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        branch: Option<&BranchKeyFingerprint>,
    ) -> Self {
        Self(format!(
            "{}/state/wasm_processor/{}/{}/{}/descriptor.rkyv",
            domain_directory(domain),
            segment(entity.as_str()),
            unit_segment(unit),
            branch_segment(branch)
        ))
    }

    /// The generation descriptor of one materialized relay.
    pub fn materialized_descriptor(domain: &DomainName, entity: &ModelName, unit: Unit) -> Self {
        Self(format!(
            "{}/state/materialized_relay/{}/{}/descriptor.rkyv",
            domain_directory(domain),
            segment(entity.as_str()),
            unit_segment(unit)
        ))
    }

    /// One bounded group's typed record identities.
    pub fn materialized_identities(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        group: u32,
    ) -> Self {
        Self(format!(
            "{}/state/materialized_relay/{}/{}/groups/{group:010}/identities.rkyv",
            domain_directory(domain),
            segment(entity.as_str()),
            unit_segment(unit)
        ))
    }

    /// One bounded group's Arrow IPC columns.
    pub fn materialized_columns(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        group: u32,
    ) -> Self {
        Self(format!(
            "{}/state/materialized_relay/{}/{}/groups/{group:010}/columns.arrow",
            domain_directory(domain),
            segment(entity.as_str()),
            unit_segment(unit)
        ))
    }

    /// The descriptor of one deduplicator branch's keyspace.
    pub fn deduplicator_descriptor(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        branch: Option<&BranchKeyFingerprint>,
    ) -> Self {
        Self(format!(
            "{}/descriptor.rkyv",
            branch_state_directory(domain, "deduplicator", entity, unit, branch)
        ))
    }

    /// One bounded group of a deduplicator branch's typed keys.
    pub fn deduplicator_keys(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        branch: Option<&BranchKeyFingerprint>,
        group: u32,
    ) -> Self {
        Self(format!(
            "{}/groups/{group:010}/keys.arrow",
            branch_state_directory(domain, "deduplicator", entity, unit, branch)
        ))
    }

    /// The descriptor of one inferencer branch's tensor state.
    pub fn inferencer_descriptor(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        branch: Option<&BranchKeyFingerprint>,
    ) -> Self {
        Self(format!(
            "{}/descriptor.rkyv",
            branch_state_directory(domain, "inferencer", entity, unit, branch)
        ))
    }

    /// The ordered F32 tensor bytes named by an inferencer descriptor.
    pub fn inferencer_tensor_values(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        branch: Option<&BranchKeyFingerprint>,
    ) -> Self {
        Self(format!(
            "{}/state.bin",
            branch_state_directory(domain, "inferencer", entity, unit, branch)
        ))
    }

    /// The descriptor of one window processor branch's state.
    pub fn window_descriptor(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        branch: Option<&BranchKeyFingerprint>,
    ) -> Self {
        Self(format!(
            "{}/descriptor.rkyv",
            branch_state_directory(domain, "window_processor", entity, unit, branch)
        ))
    }

    /// One bounded group of a window branch's retained input rows.
    pub fn window_input_rows(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        branch: Option<&BranchKeyFingerprint>,
        group: u32,
    ) -> Self {
        Self(format!(
            "{}/groups/{group:010}/input.arrow",
            branch_state_directory(domain, "window_processor", entity, unit, branch)
        ))
    }

    /// The aggregate argument columns of the rows in the same window group.
    pub fn window_argument_columns(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        branch: Option<&BranchKeyFingerprint>,
        group: u32,
    ) -> Self {
        Self(format!(
            "{}/groups/{group:010}/arguments.arrow",
            branch_state_directory(domain, "window_processor", entity, unit, branch)
        ))
    }

    /// The raw guest save named by a WASM state descriptor.
    pub fn wasm_guest_blob(
        domain: &DomainName,
        entity: &ModelName,
        unit: Unit,
        branch: Option<&BranchKeyFingerprint>,
    ) -> Self {
        Self(format!(
            "{}/state/wasm_processor/{}/{}/{}/guest.bin",
            domain_directory(domain),
            segment(entity.as_str()),
            unit_segment(unit),
            branch_segment(branch)
        ))
    }

    pub fn kafka_offsets(domain: &DomainName, entity: &ModelName, unit: Unit) -> Self {
        Self(format!(
            "{}/state/kafka_offset/{}/{}/offsets.rkyv",
            domain_directory(domain),
            segment(entity.as_str()),
            unit_segment(unit)
        ))
    }

    pub fn branch_lifecycle(
        domain: &DomainName,
        kind: ModelKind,
        entity: &ModelName,
        unit: Unit,
    ) -> Self {
        Self(format!(
            "{}/state/branch_lifecycle/{}/{}/{}/branches.rkyv",
            domain_directory(domain),
            kind.as_str(),
            segment(entity.as_str()),
            unit_segment(unit)
        ))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Validates a path a manifest names: relative, made of non-empty segments, none of them `.`
    /// or `..`, and at most the 4096 bytes of the section path limit. A tar entry carries a path of
    /// any length, a longer one through a GNU long-name entry, so the limit is the archive
    /// format's, not tar's.
    pub fn parse(raw: &str) -> Result<Self, Report<ArchiveReadError>> {
        let valid = !raw.is_empty()
            && raw.len() <= MAX_PATH_BYTES
            && raw != MANIFEST_PATH
            && raw
                .split('/')
                .all(|segment| !matches!(segment, "" | "." | ".."))
            && !raw.contains(['\\', '\0']);
        if !valid {
            return Err(Report::new(ArchiveReadError::InvalidPath));
        }
        Ok(Self(raw.to_string()))
    }
}

impl fmt::Display for SectionPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

fn domain_directory(domain: &DomainName) -> String {
    format!("domains/{}", segment(domain.as_str()))
}

/// Where one branch of a deduplicator, inferencer or window processor keeps its sections.
fn branch_state_directory(
    domain: &DomainName,
    kind: &str,
    entity: &ModelName,
    unit: Unit,
    branch: Option<&BranchKeyFingerprint>,
) -> String {
    format!(
        "{}/state/{kind}/{}/{}/{}",
        domain_directory(domain),
        segment(entity.as_str()),
        unit_segment(unit),
        branch_segment(branch)
    )
}

fn unit_segment(unit: Unit) -> String {
    match unit.kind() {
        nervix_models::UnitKind::Single => "single".to_string(),
        nervix_models::UnitKind::Partition(partition) => format!("partition/{partition}"),
        nervix_models::UnitKind::Instance(instance) => format!("instance/{instance}"),
    }
}

fn branch_segment(branch: Option<&BranchKeyFingerprint>) -> String {
    match branch {
        Some(fingerprint) => fingerprint
            .fingerprint()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
        None => "unparametrized".to_string(),
    }
}

fn version_directory(domain: &DomainName, resource: &ResourceName, version: NonZeroU64) -> String {
    format!(
        "{}/resources/{}/{version}",
        domain_directory(domain),
        segment(resource.as_str())
    )
}

/// A name as one path segment.
fn segment(name: &str) -> Cow<'_, str> {
    match name {
        "." => Cow::Borrowed("%2E"),
        ".." => Cow::Borrowed("%2E%2E"),
        name => Cow::Borrowed(name),
    }
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;

    fn domain(name: &str) -> DomainName {
        DomainName::parse(name).assured("the test domain is valid")
    }

    fn resource(name: &str) -> ResourceName {
        ResourceName::parse(name).assured("the test resource is valid")
    }

    #[test]
    fn sections_sit_under_their_domain() {
        let version = NonZeroU64::new(3).assured("three is not zero");
        assert_eq!(SectionPath::users().as_str(), "users.rkyv");
        assert_eq!(
            SectionPath::domain_record(&domain("prod")).as_str(),
            "domains/prod/domain.rkyv"
        );
        assert_eq!(
            SectionPath::domain_models(&domain("prod")).as_str(),
            "domains/prod/models.plexus"
        );
        assert_eq!(
            SectionPath::resource_version_record(&domain("prod"), &resource("model.v2"), version)
                .as_str(),
            "domains/prod/resources/model.v2/3/version.rkyv"
        );
        assert_eq!(
            SectionPath::resource_archive(&domain("prod"), &resource("model.v2"), version).as_str(),
            "domains/prod/resources/model.v2/3/archive.tar"
        );
        let entity = ModelName::parse("orders").assured("the test entity is valid");
        assert_eq!(
            SectionPath::deduplicator_descriptor(&domain("prod"), &entity, Unit::SINGLE, None)
                .as_str(),
            "domains/prod/state/deduplicator/orders/single/unparametrized/descriptor.rkyv"
        );
    }

    #[test]
    fn state_sections_of_one_entity_are_separate_per_unit() {
        let domain = domain("prod");
        let entity = ModelName::parse("orders").assured("the test entity is valid");
        let mut paths = std::collections::BTreeSet::new();
        for unit in [
            Unit::SINGLE,
            Unit::partition(0),
            Unit::partition(1),
            Unit::FIRST_INSTANCE,
        ] {
            let path = SectionPath::kafka_offsets(&domain, &entity, unit);
            SectionPath::parse(path.as_str()).assured("a current section path is valid");
            assert!(paths.insert(path));
        }
    }

    #[test]
    fn a_dot_resource_is_escaped_into_a_valid_segment() {
        let version = NonZeroU64::new(1).assured("one is not zero");
        for (name, written) in [(".", "%2E"), ("..", "%2E%2E"), ("...", "...")] {
            let path = SectionPath::resource_archive(&domain("prod"), &resource(name), version);
            assert_eq!(
                path.as_str(),
                format!("domains/prod/resources/{written}/1/archive.tar")
            );
            SectionPath::parse(path.as_str()).verified("the path was just written validly");
        }
    }

    /// Every path the writer produces parses at its longest: each name at the 128-byte name limit,
    /// the widest unit, branch fingerprint, version and group, and the longest owner kind. The
    /// longest of them, a window group's argument columns, is the 417 bytes the backup and restore
    /// chapter names beside the section path limit.
    #[test]
    fn the_longest_written_paths_parse() {
        let name = "n".repeat(128);
        let domain = domain(&name);
        let entity = ModelName::parse(&name).assured("a 128-byte name is a valid model name");
        let resource = resource(&name);
        let unit = Unit::try_instance(Unit::MAX_INSTANCE_INDEX)
            .assured("the largest instance index is a valid unit");
        let fingerprint = BranchKeyFingerprint::new([u8::MAX; 32]);
        let branch = Some(&fingerprint);
        let version = NonZeroU64::MAX;
        let group = u32::MAX;
        let mut kind = ModelKind::Schema;
        for candidate in <ModelKind as strum::IntoEnumIterator>::iter() {
            if candidate.as_str().len() > kind.as_str().len() {
                kind = candidate;
            }
        }
        let paths = [
            SectionPath::users(),
            SectionPath::domain_record(&domain),
            SectionPath::domain_models(&domain),
            SectionPath::domain_partitions(&domain),
            SectionPath::resource_version_record(&domain, &resource, version),
            SectionPath::resource_archive(&domain, &resource, version),
            SectionPath::wasm_state_descriptor(&domain, &entity, unit, branch),
            SectionPath::wasm_guest_blob(&domain, &entity, unit, branch),
            SectionPath::materialized_descriptor(&domain, &entity, unit),
            SectionPath::materialized_identities(&domain, &entity, unit, group),
            SectionPath::materialized_columns(&domain, &entity, unit, group),
            SectionPath::deduplicator_descriptor(&domain, &entity, unit, branch),
            SectionPath::deduplicator_keys(&domain, &entity, unit, branch, group),
            SectionPath::inferencer_descriptor(&domain, &entity, unit, branch),
            SectionPath::inferencer_tensor_values(&domain, &entity, unit, branch),
            SectionPath::window_descriptor(&domain, &entity, unit, branch),
            SectionPath::window_input_rows(&domain, &entity, unit, branch, group),
            SectionPath::window_argument_columns(&domain, &entity, unit, branch, group),
            SectionPath::kafka_offsets(&domain, &entity, unit),
            SectionPath::branch_lifecycle(&domain, kind, &entity, unit),
        ];
        let mut longest = 0;
        for path in &paths {
            let parsed = SectionPath::parse(path.as_str()).assured("every written path parses");
            assert_eq!(&parsed, path);
            longest = longest.max(path.as_str().len());
        }
        assert_eq!(longest, 417);
        assert!(longest < MAX_PATH_BYTES);
    }

    #[test]
    fn a_manifest_may_only_name_safe_relative_paths() {
        for raw in [
            "",
            "/etc/passwd",
            "domains//domain.rkyv",
            "domains/../x",
            "./users.rkyv",
            "a\\b",
            "manifest.rkyv",
        ] {
            assert!(SectionPath::parse(raw).is_err(), "{raw:?} must be refused");
        }
        assert!(SectionPath::parse(&"a/".repeat(4096)).is_err());
        assert_eq!(
            SectionPath::parse("domains/prod/models.plexus")
                .assured("a plain relative path is valid")
                .as_str(),
            "domains/prod/models.plexus"
        );
    }
}

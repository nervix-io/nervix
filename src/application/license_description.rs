//! The public licensing observation from one immutable policy cut.
//!
//! Layer: edges.
//! - **Owns.** Projecting licensing facts into the shared inspection envelope and Row sections.
//! - **Depends on.** The policy handle, Arrow columns, the shared Row encoder and inspection vocabulary.
//! - **Must not know.** Policy evaluation, quota admission, storage or service requests.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns public licensing inspection")
)]

use arrow_array::{
    ArrayRef, BooleanArray, RecordBatch, StringArray, TimestampNanosecondArray, UInt64Array,
};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    RowSchema, SessionLimits, StateInspection, StateInspectionEntity, StateInspectionPage,
    StateInspectionResult, StateInspectionSection, StateInspectionUnit, StateRowsEncoder,
    WireEncodeError,
};
use nervix_crypto::digest::Sha256;
use nervix_models::{
    InspectionFormat, SchemaField, StateInspectionCounts, StateInspectionOrigin,
    StateInspectionRejection, StateInspectionStage, Unit,
};
use nervix_primitives::sync::StdArc;

use super::{
    command_result::{CommandResult, RenderedStateInspection},
    model_mutation::{command_error, command_ok},
    session_service::SessionServiceImpl,
};
use crate::{
    client_row::ArrowRowBatch,
    licensing::{CapabilityName, CapabilityVerdict},
    runtime_schema::{batch_payload_bytes, parse_as_type_from_arrow},
};

/// What one `DESCRIBE LICENSE` answer reports: the cluster's licensing state in one published
/// policy cut, the connectivity its leader observes, and the leader that published that
/// connectivity when a follower answers.
struct LicenseObservation<'a> {
    initialized: &'a nervix_consensus::ClusterLicensingState,
    policy: &'a crate::licensing::LicensingPolicy,
    connectivity: nervix_models::LicensingConnectivity,
    reported_by: Option<&'a nervix_models::ClusterNodeName>,
    service: &'a url::Url,
}

impl LicenseObservation<'_> {
    /// The one row of the `summary` section: one typed column per fact, each state under its
    /// declared name. A fact the cluster's mode or state does not have is a column the row leaves
    /// out; a fact that can lack a value, such as the validity bound of a decision that has none,
    /// is a column whose cell is then null.
    fn summary(&self) -> RecordBatch {
        let initialized = self.initialized;
        let identity = &initialized.identity;
        let mut row = SummaryRow::default();
        let mode = match &initialized.record.mode {
            nervix_consensus::LicensingMode::Free { .. } => "free",
            nervix_consensus::LicensingMode::Activated(_) => "activated",
            nervix_consensus::LicensingMode::Released(_) => "released",
        };
        row.text("mode", mode);
        row.count("transitions_active", self.policy.active_transition_count());
        row.text("policy", self.policy.state_name());
        row.text("cluster_uid", &identity.cluster_uid.to_string());
        row.text("cluster_key", identity.kid.as_ref());
        row.count("cluster_key_generation", identity.key_generation.get());
        row.time("licensing_time", initialized.record.licensing_time);
        match self.policy.processing_stop() {
            None => row.text("processing", "running"),
            Some(reason) => {
                row.text("processing", "stopped");
                // The instant an ephemeral activation's expiry names is the activation's own
                // `ephemeral_expires_at`, which the stop gate reads.
                row.text("processing_stop_reason", reason.as_ref());
            }
        }
        let conditions_not_understood = match &initialized.verification {
            Some(Ok(verified)) => u64::try_from(verified.conditions_not_understood)
                .assured("bounded condition count fits u64"),
            Some(Err(_)) | None => 0,
        };
        row.count("conditions_not_understood", conditions_not_understood);
        let activation = match &initialized.record.mode {
            nervix_consensus::LicensingMode::Free { .. } => return row.into_batch(),
            nervix_consensus::LicensingMode::Activated(activation) => activation.as_ref(),
            nervix_consensus::LicensingMode::Released(release) => {
                let confirmation = if release.awaiting() {
                    "awaiting_confirmation"
                } else {
                    "confirmed"
                };
                row.text("release", confirmation);
                row.time("released_at", release.released_at);
                if let Some(until) = release.grants_until {
                    row.time("grants_until", until);
                }
                &release.activation
            }
        };
        self.add_activation(&mut row, activation);
        self.add_connectivity(&mut row);
        row.into_batch()
    }

    /// Adds the activation the cluster holds or released: its binding, then the decision it holds.
    fn add_activation(&self, row: &mut SummaryRow, activation: &nervix_consensus::ActivationState) {
        let binding = &activation.binding;
        row.text("service", self.service.as_str());
        row.text("activation_id", &binding.activation_id.to_string());
        let kind = match binding.kind {
            nervix_models::ActivationKind::Persistent => "persistent",
            nervix_models::ActivationKind::Ephemeral => "ephemeral",
        };
        row.text("activation_kind", kind);
        row.time("activation_created_at", binding.created_at);
        if let Some(expiry) = binding.ephemeral_expires_at {
            row.time("ephemeral_expires_at", expiry);
        }
        row.text("license_key", &binding.license_key_id);
        match &self.initialized.verification {
            Some(Ok(verified)) => {
                row.text("verification", "verified");
                row.add_verified_decision(verified);
            }
            Some(Err(reason)) => {
                row.text("verification", "unverifiable");
                row.text("warning", "decision_unverifiable");
                // The one free-text fact: the rejection's rendered cause chain. The stored
                // outcome keeps only the error value; its report records what the value names as
                // its source, such as a rejection's reason, as the frame beneath.
                row.text("rejection", &format!("{:#}", Report::new(*reason)));
            }
            None => {
                row.text("verification", "unverifiable");
                row.text("warning", "decision_unverifiable");
            }
        }
        let decision = &activation.decision;
        row.count("decision_revision", decision.revision);
        row.count("conditions_revision", decision.conditions_revision);
        row.time("issued_at", decision.issued_at);
        row.time("received_at", decision.received_at);
    }

    /// Adds whether the leader reaches the licensing service, why not and since when, and the
    /// leader that published the observation when a follower answers.
    fn add_connectivity(&self, row: &mut SummaryRow) {
        let connectivity = self.connectivity;
        row.text("connectivity", connectivity.state.as_ref());
        match connectivity.state {
            nervix_models::LicensingConnectionState::Unknown
            | nervix_models::LicensingConnectionState::Reachable => {}
            nervix_models::LicensingConnectionState::Unreachable {
                since,
                last_failure,
            } => {
                row.time("connectivity_since", since);
                row.text("connectivity_failure", last_failure.as_ref());
            }
            nervix_models::LicensingConnectionState::Refusing {
                since,
                last_refusal,
            } => {
                row.time("connectivity_since", since);
                row.text("connectivity_refusal", last_refusal.as_str());
            }
        }
        row.optional_time("last_success_at", connectivity.last_success);
        row.optional_time("last_failure_at", connectivity.last_failure);
        if let Some(leader) = self.reported_by {
            row.text("connectivity_reported_by", leader.as_str());
        }
    }
}

/// A time a verified decision signs, which verification refuses when it does not fit a
/// `Timestamp`.
fn verified_time(at: chrono::DateTime<chrono::Utc>) -> nervix_models::Timestamp {
    nervix_models::Timestamp::try_from(at)
        .assured("verification refuses a decision time that does not fit a Timestamp")
}

/// One cell of the `summary` row: its column's name, its value as a one-row array, and whether
/// the column's cells may be null.
struct SummaryCell {
    name: &'static str,
    value: ArrayRef,
    nullable: bool,
}

/// The typed cells of the one-row `summary` section, in the order the section lists them.
#[derive(Default)]
struct SummaryRow {
    cells: Vec<SummaryCell>,
}

impl SummaryRow {
    fn text(&mut self, name: &'static str, value: &str) {
        self.add(name, StdArc::new(StringArray::from(vec![value])), false);
    }

    fn count(&mut self, name: &'static str, value: u64) {
        self.add(name, StdArc::new(UInt64Array::from(vec![value])), false);
    }

    fn time(&mut self, name: &'static str, value: nervix_models::Timestamp) {
        let nanos = value.unix_nanos();
        self.add(
            name,
            StdArc::new(TimestampNanosecondArray::from(vec![nanos])),
            false,
        );
    }

    fn flag(&mut self, name: &'static str, value: bool) {
        self.add(name, StdArc::new(BooleanArray::from(vec![value])), false);
    }

    /// A time the fact can lack, in a column whose cell is null when it does.
    fn optional_time(&mut self, name: &'static str, value: Option<nervix_models::Timestamp>) {
        let nanos = value.map(nervix_models::Timestamp::unix_nanos);
        self.add(
            name,
            StdArc::new(TimestampNanosecondArray::from(vec![nanos])),
            true,
        );
    }

    /// The facts a verified decision signs, with whether its signing key was revoked since: its
    /// status, its license and plan, its term and its deadlines.
    fn add_verified_decision(&mut self, verified: &nervix_consensus::VerifiedLicenseDecision) {
        let decision = &verified.decision;
        self.flag("signing_key_revoked", verified.signing_key_revoked);
        let status = serde_json::to_value(decision.status).assured("known status serializes");
        let status = status
            .as_str()
            .verified("a decision status serializes as its declared name");
        self.text("status", status);
        let license = &decision.license;
        self.text("license_id", &license.license_id.to_string());
        self.text("organization_id", &license.organization_id.to_string());
        self.text("plan_code", &license.plan.plan_code);
        self.count("plan_version", license.plan.version);
        self.time("term_starts_at", verified_time(license.term_starts_at));
        // Verification holds the decision's term end to its license's.
        self.time("term_ends_at", verified_time(decision.timing.term_ends_at));
        self.time(
            "refresh_after",
            verified_time(decision.timing.refresh_after),
        );
        self.time("overdue_at", verified_time(decision.timing.overdue_at));
        // A decision without a validity bound keeps its grants however long the service is
        // offline.
        self.optional_time(
            "valid_until",
            decision.timing.valid_until.map(verified_time),
        );
    }

    fn add(&mut self, name: &'static str, value: ArrayRef, nullable: bool) {
        self.cells.push(SummaryCell {
            name,
            value,
            nullable,
        });
    }

    fn into_batch(self) -> RecordBatch {
        let columns = self
            .cells
            .into_iter()
            .map(|cell| (cell.name, cell.value, cell.nullable));
        RecordBatch::try_from_iter_with_nullable(columns)
            .assured("every summary column holds the one cell of its row")
    }
}

impl SessionServiceImpl {
    pub(in crate::application) async fn describe_license(&self) -> CommandResult {
        let origin = self.inner.cluster.local_node_identity().await;
        let leader = self.inner.consensus.current_leader_tenure();
        let connectivity = match &leader {
            Some(leader) if leader.leader_id() != self.inner.consensus.local_node_id() => {
                self.inner
                    .cluster
                    .licensing_connectivity(leader.leader_id(), leader.term())
                    .await
            }
            _ => None,
        };
        let local_leader = leader
            .as_ref()
            .is_some_and(|tenure| tenure.leader_id() == self.inner.consensus.local_node_id());
        let connectivity =
            connectivity.filter(|_| self.inner.consensus.current_leader_tenure() == leader);
        let observation = match &connectivity {
            Some(publication) => publication.observation,
            None if local_leader && self.inner.consensus.current_leader_tenure() == leader => {
                self.inner.licensing.connectivity()
            }
            None => nervix_models::LicensingConnectivity::default(),
        };
        let policy = self.inner.licensing.current();
        let inspected = match (&policy.snapshot.initialized, policy.snapshot.revision) {
            (Some(initialized), Some(revision)) => {
                let environment = self.inner.licensing_test_support.environment(
                    self.inner
                        .runtime
                        .executor()
                        .limits()
                        .management_event_bytes
                        .as_u64(),
                );
                let reported_by = match connectivity.as_ref() {
                    Some(publication) => Some(publication.leader.node_id()),
                    None => None,
                };
                let observed = LicenseObservation {
                    initialized,
                    policy: &policy,
                    connectivity: observation,
                    reported_by,
                    service: environment.service(),
                };
                let summary = observed.summary();
                let capabilities = capabilities_batch(&policy);
                let transitions = transitions_batch(&policy);
                let mut rows = 0_u64;
                for batch in [&summary, &capabilities, &transitions] {
                    let batch_rows =
                        u64::try_from(batch.num_rows()).assured("bounded licensing rows fit u64");
                    rows = rows
                        .checked_add(batch_rows)
                        .verified("bounded licensing rows fit u64");
                }
                match (
                    section("summary", &summary),
                    section("capabilities", &capabilities),
                    section("transitions", &transitions),
                ) {
                    (Ok(summary), Ok(capabilities), Ok(transitions)) => {
                        let mut bytes = 0_u64;
                        for section_bytes in [summary.1, capabilities.1, transitions.1] {
                            bytes = bytes
                                .checked_add(section_bytes)
                                .verified("bounded licensing sections fit the payload count");
                        }
                        let counts = StateInspectionCounts {
                            branches: 0,
                            rows,
                            bytes,
                        };
                        let sections = vec![summary.0, capabilities.0, transitions.0];
                        let mut fingerprint = Sha256::new();
                        fingerprint.update(&revision.to_le_bytes());
                        for section in &sections {
                            fingerprint.update(
                                &u64::try_from(section.name.len())
                                    .assured("fixed section names fit u64")
                                    .to_le_bytes(),
                            );
                            fingerprint.update(section.name.as_bytes());
                            let schema = serde_json::to_vec(&section.schema.fields)
                                .assured("fixed schema fields serialize");
                            fingerprint.update(
                                &u64::try_from(schema.len())
                                    .assured("fixed schema fits u64")
                                    .to_le_bytes(),
                            );
                            fingerprint.update(&schema);
                            for frame in &section.frames {
                                fingerprint.update(
                                    &u64::try_from(frame.bytes().len())
                                        .assured("bounded frames fit u64")
                                        .to_le_bytes(),
                                );
                                fingerprint.update(frame.bytes());
                            }
                        }
                        StateInspectionResult::Page(StateInspectionPage {
                            counts,
                            unit_count: 1,
                            units: vec![StateInspectionUnit {
                                unit: Unit::SINGLE,
                                owner: origin.node_id().clone(),
                                replicas: Vec::new(),
                                origin: StateInspectionOrigin {
                                    node: origin,
                                    fingerprint: fingerprint.finish(),
                                    generation: revision,
                                    revision,
                                    stage: StateInspectionStage::Stored,
                                },
                                counts,
                                sections,
                                wasm: None,
                            }],
                            continuation: None,
                            wasm_binding: None,
                        })
                    }
                    (Err(error), _, _) | (_, Err(error), _) | (_, _, Err(error)) => {
                        tracing::debug!(error = %format_args!("{error:#}"), "licensing inspection encoding refused");
                        StateInspectionResult::Rejected(StateInspectionRejection::ReplyTooLarge)
                    }
                }
            }
            _ => StateInspectionResult::Rejected(StateInspectionRejection::NotReady),
        };
        let state = StateInspection {
            entity: StateInspectionEntity::ClusterLicense,
            result: inspected,
        };
        let text = match state.display_text() {
            Ok(text) => text,
            Err(error) => return command_error(format!("{error:#}")),
        };
        let mut result = if matches!(state.result, StateInspectionResult::Page(_)) {
            command_ok(text)
        } else {
            command_error(text)
        };
        result.state = Some(Box::new(RenderedStateInspection {
            inspection: state,
            format: InspectionFormat::Text,
        }));
        result
    }
}

fn section(
    name: &str,
    batch: &RecordBatch,
) -> Result<(StateInspectionSection, u64), Report<WireEncodeError>> {
    let schema = RowSchema {
        fields: batch
            .schema()
            .fields()
            .iter()
            .map(|field| SchemaField {
                name: field
                    .name()
                    .parse()
                    .assured("fixed licensing field names follow the name rule"),
                ty: parse_as_type_from_arrow(field.data_type())
                    .assured("licensing uses shared scalar types"),
                optional: field.is_nullable(),
                sensitive: false,
            })
            .collect(),
        branch: None,
    };
    let columns = ArrowRowBatch::new(&schema, batch)
        .assured("the Row schema derives from these exact Arrow columns");
    let limits = SessionLimits::DEFAULT;
    let mut encoder = StateRowsEncoder::unbranched(&limits);
    for index in 0..batch.num_rows() {
        encoder.push_row(|writer| columns.write_row(index, writer))?;
    }
    let frames = if batch.num_rows() == 0 {
        Vec::new()
    } else {
        vec![encoder.finish(&limits)?]
    };
    Ok((
        StateInspectionSection {
            name: name.to_string(),
            schema,
            frames,
            omitted_rows: 0,
            watermarks: None,
        },
        batch_payload_bytes(batch),
    ))
}

/// One row per catalog capability: its state, and the deadline of a permitted one.
fn capabilities_batch(policy: &crate::licensing::LicensingPolicy) -> RecordBatch {
    let verdicts: Vec<CapabilityVerdict> = CapabilityName::ALL
        .into_iter()
        .map(|name| policy.capability(name))
        .collect();
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "condition",
            StdArc::new(StringArray::from(
                CapabilityName::ALL.map(CapabilityName::as_str).to_vec(),
            )),
        ),
        (
            "state",
            StdArc::new(StringArray::from(
                verdicts
                    .iter()
                    .map(|verdict| verdict.state_name())
                    .collect::<Vec<_>>(),
            )),
        ),
        (
            "permitted_until",
            StdArc::new(TimestampNanosecondArray::from(
                verdicts
                    .iter()
                    .map(|verdict| {
                        verdict
                            .permitted_until()
                            .map(nervix_models::Timestamp::unix_nanos)
                    })
                    .collect::<Vec<_>>(),
            )),
        ),
    ];
    RecordBatch::try_from_iter(columns)
        .assured("fixed capability columns have one value per catalog capability")
}

/// One condition a committed licensing transition affects: one row of the `transitions` section.
struct TransitionRow {
    transition_id: String,
    condition: String,
    started_at: nervix_models::Timestamp,
    deadline: nervix_models::Timestamp,
    effective_until: nervix_models::Timestamp,
    previous: nervix_licensing_vocabulary::Quota,
    target: nervix_licensing_vocabulary::Quota,
    usage_at_start: u64,
    acknowledged: bool,
}

/// One row per condition each committed transition affects. Each quota, before and after, is its
/// declared kind and a bound that only a bounded quota has, and the acknowledgement is a boolean.
fn transitions_batch(policy: &crate::licensing::LicensingPolicy) -> RecordBatch {
    let mut rows = Vec::new();
    for (transition, effective_until, acknowledged) in policy.transitions() {
        let started_at = nervix_models::Timestamp::try_from(transition.started_at)
            .assured("committed start fits Timestamp");
        let deadline = nervix_models::Timestamp::try_from(transition.deadline)
            .assured("committed deadline fits Timestamp");
        for affected in &transition.affected {
            rows.push(TransitionRow {
                transition_id: transition.transition_id.to_string(),
                condition: affected.condition.clone(),
                started_at,
                deadline,
                effective_until,
                previous: affected.previous,
                target: affected.target,
                usage_at_start: affected.usage,
                acknowledged,
            });
        }
    }
    let texts = |values: Vec<&str>| -> ArrayRef { StdArc::new(StringArray::from(values)) };
    let times =
        |values: Vec<i64>| -> ArrayRef { StdArc::new(TimestampNanosecondArray::from(values)) };
    let bounds = |values: Vec<Option<u64>>| -> ArrayRef { StdArc::new(UInt64Array::from(values)) };
    RecordBatch::try_from_iter_with_nullable(vec![
        (
            "transition_id",
            texts(rows.iter().map(|row| row.transition_id.as_str()).collect()),
            false,
        ),
        (
            "condition",
            texts(rows.iter().map(|row| row.condition.as_str()).collect()),
            false,
        ),
        (
            "started_at",
            times(rows.iter().map(|row| row.started_at.unix_nanos()).collect()),
            false,
        ),
        (
            "deadline",
            times(rows.iter().map(|row| row.deadline.unix_nanos()).collect()),
            false,
        ),
        (
            "effective_until",
            times(
                rows.iter()
                    .map(|row| row.effective_until.unix_nanos())
                    .collect(),
            ),
            false,
        ),
        (
            "previous_kind",
            texts(rows.iter().map(|row| row.previous.kind_name()).collect()),
            false,
        ),
        (
            "previous_value",
            bounds(rows.iter().map(|row| row.previous.bound()).collect()),
            true,
        ),
        (
            "target_kind",
            texts(rows.iter().map(|row| row.target.kind_name()).collect()),
            false,
        ),
        (
            "target_value",
            bounds(rows.iter().map(|row| row.target.bound()).collect()),
            true,
        ),
        (
            "usage_at_start",
            StdArc::new(UInt64Array::from(
                rows.iter()
                    .map(|row| row.usage_at_start)
                    .collect::<Vec<_>>(),
            )),
            false,
        ),
        (
            "acknowledged",
            StdArc::new(BooleanArray::from(
                rows.iter().map(|row| row.acknowledged).collect::<Vec<_>>(),
            )),
            false,
        ),
    ])
    .assured("every transition column projects the same bounded rows")
}

#[cfg(test)]
#[path = "license_description_tests.rs"]
mod tests;

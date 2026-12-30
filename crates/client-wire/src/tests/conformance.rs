//! The conformance corpus: frames this crate writes, checked in under `conformance/` for
//! independent implementations to decode, and the report every implementation prints for them.
//!
//! Each frame is written from the representative samples of its message family. The checked-in
//! bytes must be exactly what the encoder writes, and decoding them must print exactly the
//! checked-in `corpus.report`. The Go and TypeScript conformance probes read the same files with
//! code generated from the schema and print the same report, which is how an independent reader
//! is held to the frames Rust writes. Setting `NERVIX_UPDATE_CLIENT_WIRE_CORPUS=1` rewrites the
//! corpus instead of checking it; `just update-client-wire-corpus` does that.

use std::{
    fmt::Write as _,
    fs,
    num::{NonZeroU32, NonZeroU64},
    path::PathBuf,
    time::Duration,
};

use bytes::Bytes;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckWindow, ArchiveDigest, BackupArchiveSummary, BackupDomainSummary, BackupResources,
    ClientBatchDefect, ClientConsumerLimits, ClientOutcomeUncertainty, ClientProcessingFailure,
    ClientProducerAdmission, ClientProducerDescription, ClientProducerEndReason,
    ClientProducerRefusal, ClientRowOutcome, ClientRowResult, ClientSubmissionOutcome,
    ClientSubmissionRefusal, ClusterStatus, CommandExecutionReference, ControlGroup,
    CrowdedParametrizer, DomainClockObservation, DomainClockObservedState,
    DomainClockTickObservation, DropReport, MemoryFigure, MemoryRoom, MemoryRoomBound,
    MemoryWarnings, MessageErrorClass, ModelKind, ModelName, NodeRef, NodeShortfall,
    NodeStopReport, ParseAsType, PartitionChangeOutcome, PlacementPolicy, PlanBasis, PlannedMemory,
    ReportedError, RequestedResourceVersion, ResourceUploadIdentity, RestoreArchive, RestoreMode,
    RestoreReport, RestoreStep, RestoreStepOutcome, RestoreStepReport, RestoredDomain,
    RestoredUsers, SchemaField, ServerShortfall, StateChangeReport, StopEnding, StopReport,
    StopRequestId, SyncCancellation, SyncEnding, SyncLevel, SyncReplicas, SyncTarget, Timestamp,
};

use super::{
    fixtures::{limits, name, non_zero, reference, request},
    samples::{
        client_messages, command_outcome, diagnostics, domain_clock_observations, leader, producer,
        producer_description, producer_fields, row_schema, rows_frame, subscription,
    },
};
use crate::{
    BackupArchiveStart, BackupDownloadFailed, BackupDownloadFailure, BackupDownloadFrame,
    BackupDownloadMessage, BackupDownloadRequest, BackupDownloadRequestFrame, CellView, CellsView,
    Choice, ChoiceOutcome, ChoicePresentation, ChoiceStatus, ChoiceValue, ClientFrame,
    ClientMessage, ClientRequest, CloseEmitterOutcome, CloseIngestorDisposition,
    CloseIngestorOutcome, CommandDisposition, CommandOutcome, Diagnostic,
    DomainClockAttachDisposition, DomainClockAttachOutcome, DomainClockAttachRefusal,
    DomainClockAttachmentEndReason, DomainClockAttachmentEnded, DomainClockDetachDisposition,
    DomainClockDetachOutcome, DomainClockObserved, DomainClockTicked, DomainPaceChoice,
    EmitterBatchReceived, EmitterCloseDisposition, EmitterOpenRefusal, EmitterOpened,
    EmitterSettlement, LeaderRedirect, LeaderWriteReady, NodeEndpoints, NoticeKind, NoticeLevel,
    OpenEmitterDisposition, OpenEmitterOutcome, OpenIngestorDisposition, OpenIngestorOutcome,
    OutcomeOrigin, ProducerAdmissionChanged, ProducerCreditDisposition, ProducerCreditOutcome,
    ProducerCreditRefusal, ProducerEnded, ProducerOpened, ReadEmitterBatchOutcome,
    ReadEmitterDisposition, RefusalRecovery, RefusedOpenAvailable, RefusedOpenKind, Reply,
    ReplyBody, ReplyDelivery, RequestRejected, RequestRejection, RestoreDisposition, RestoreFrame,
    RestoreMessage, RestoreReply, RestoreReplyFrame, RestoreStart, RestoreUploadFailure, RowSchema,
    ServerEvent, ServerFrame, ServerMessage, ServerNotice, SettleEmitterBatchOutcome,
    SubmissionOutcome, SubscribeDisposition, SubscribeOutcome, SubscriptionEndReason,
    SubscriptionEnded, SubscriptionOpened, SubscriptionRefusal, SubscriptionType, SuggestOutcome,
    Suggestion, SuggestionKind, SuggestionStatus, TextEdit, UnknownOutcomeCause, UploadChunk,
    UploadDisposition, UploadFailure, UploadFrame, UploadMessage, UploadReply, UploadReplyFrame,
    UploadStart, VerifiedFrame, producer::wire_refusal, restore::RestoreChunk, wire,
};

mod domain_memory;
mod sync_report;

/// The corpus opening's pacing: values distinct from every default and from each other, and a
/// retry validity the node may not know yet.
fn pacing(command_retry_validity: Option<Duration>) -> crate::SessionPacing {
    let web_console =
        nervix_models::WebConsoleCapabilities::resolve(nervix_models::WebConsoleCapabilityValues {
            request_timeout: Some(Duration::from_secs(45)),
            connect_timeout: Some(Duration::from_secs(4)),
            retry_backoff: Some(Duration::from_millis(300)),
            retry_max_backoff: Some(Duration::from_secs(6)),
            restoration_backoff: Some(Duration::from_secs(2)),
            restore_frame_capacity: NonZeroU64::new(8),
        })
        .assured("the corpus waits are whole milliseconds within their bounds");
    let command_retry_validity = command_retry_validity.map(|validity| {
        nervix_models::Setting::new(validity, &()).assured("a corpus validity is valid")
    });
    crate::SessionPacing::new(
        nervix_models::Setting::new(Duration::from_millis(750), &())
            .assured("a corpus snapshot interval is valid"),
        command_retry_validity,
        web_console,
    )
}

const UPDATE_ENV: &str = "NERVIX_UPDATE_CLIENT_WIRE_CORPUS";
const REPORT: &str = "corpus.report";

fn corpus_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("conformance")
}

/// Every frame of the corpus, by file name, as the encoder writes it now. File names sort in the
/// order the report lists them.
fn corpus_frames() -> Vec<(&'static str, Bytes)> {
    let reply = |id: u64, body: ReplyBody| {
        let delivery = Reply {
            request_id: request(id),
            body,
        }
        .encode(&limits())
        .assured("every corpus reply fits the default limits");
        let ReplyDelivery::Frame(frame) = delivery else {
            panic!("a corpus reply fits one frame");
        };
        frame.into_bytes()
    };
    let command = |id: u64, disposition: CommandDisposition| {
        reply(
            id,
            ReplyBody::Command(Box::new(command_outcome(disposition))),
        )
    };
    let two = NonZeroU32::new(2).assured("literal nonzero");
    let sync = |id: u64, level: SyncLevel, ending: SyncEnding| {
        let disposition = if ending.is_reached() {
            CommandDisposition::Completed {
                already_existed: false,
            }
        } else {
            CommandDisposition::Failed
        };
        let mut outcome = command_outcome(disposition);
        // Nothing of a SYNC is recorded, so no reply reads its outcome back from a record.
        outcome.origin = OutcomeOrigin::Executed;
        let report = crate::command_reports::sync_report::tests::sync_example(level, ending);
        outcome.sync_report = Some(Box::new(report));
        reply(id, ReplyBody::Command(Box::new(outcome)))
    };
    let client = |index: usize| {
        client_messages()[index]
            .encode(&limits())
            .assured("every corpus request fits the default limits")
            .into_bytes()
    };
    let opened = SubscriptionOpened {
        subscription: subscription(),
        domain: name("tenant"),
        relay: name("orders"),
        subscription_type: SubscriptionType::Row,
        schema: row_schema(),
    };
    let ended = SubscriptionEnded {
        subscription: subscription(),
        reason: SubscriptionEndReason::RelayChanged,
        message: "relay 'orders' was redefined".to_string(),
    }
    .encode(&limits())
    .assured("the corpus event fits the default limits");
    let paced_clock = domain_clock_observations()
        .into_iter()
        .find(|clock| clock.generation == u64::MAX)
        .assured("the samples hold a paced clock at the last generation");
    let clock_attach = |id: u64, disposition: DomainClockAttachDisposition, message: &str| {
        reply(
            id,
            ReplyBody::DomainClockAttach(DomainClockAttachOutcome {
                disposition,
                message: message.to_string(),
            }),
        )
    };
    let clock_detach = |id: u64, disposition: DomainClockDetachDisposition, message: &str| {
        reply(
            id,
            ReplyBody::DomainClockDetach(DomainClockDetachOutcome {
                disposition,
                message: message.to_string(),
            }),
        )
    };
    let clock_observed = |generation: u64, state: DomainClockObservedState| {
        DomainClockObserved {
            domain: name("tenant"),
            clock: DomainClockObservation { generation, state },
        }
        .encode(&limits())
        .assured("a corpus clock frame fits the default limits")
        .into_bytes()
    };
    let clock_ended = DomainClockAttachmentEnded {
        domain: name("tenant"),
        reason: DomainClockAttachmentEndReason::DomainRemoved,
    }
    .encode(&limits())
    .assured("a corpus clock frame fits the default limits");
    let submission = |id: u64, outcome: ClientSubmissionOutcome, message: &str| {
        reply(
            id,
            ReplyBody::Submission(SubmissionOutcome {
                outcome,
                message: message.to_string(),
            }),
        )
    };
    let producer_opened = ProducerOpened {
        domain: name("tenant"),
        ingestor: name("orders_in"),
        description: producer_description(AckWindow::Parallel { max: non_zero(8) }),
    };
    let producer_admission = ProducerAdmissionChanged {
        producer: producer(),
        admission: ClientProducerAdmission::Suspended,
    }
    .encode(&limits())
    .assured("a corpus producer frame fits the default limits");
    let refused_open_available = RefusedOpenAvailable {
        kind: RefusedOpenKind::Consumer,
        request_id: request(22),
    }
    .encode(&limits())
    .assured("a corpus refused-open frame fits the default limits");
    let producer_ended = ProducerEnded {
        producer: producer(),
        reason: ClientProducerEndReason::Relocated,
        message: "ingestor 'orders_in' moved to node-2".to_string(),
    }
    .encode(&limits())
    .assured("a corpus producer frame fits the default limits");
    let notice = |level: NoticeLevel, kind: NoticeKind, message: &str| {
        ServerNotice {
            level,
            kind,
            message: message.to_string(),
            error: None,
        }
        .encode(&limits())
        .assured("a corpus notice fits the default limits")
        .into_bytes()
    };
    let runtime_error_notice =
        |class: MessageErrorClass, kind: ModelKind, node: &str, message: &str| {
            ServerNotice {
                level: NoticeLevel::Error,
                kind: NoticeKind::Runtime,
                message: message.to_string(),
                error: Some(ReportedError {
                    class,
                    node: NodeRef::new(kind, ModelName::parse(node).assured("a valid node name")),
                }),
            }
            .encode(&limits())
            .assured("a corpus notice fits the default limits")
            .into_bytes()
        };
    let download = |frame: crate::EncodedFrame<BackupDownloadFrame>| frame.into_bytes();
    let backup = CommandOutcome {
        backup: Some(Box::new(backup_archive())),
        ..command_outcome(CommandDisposition::Completed {
            already_existed: false,
        })
    };
    let restore = CommandOutcome {
        restore: Some(Box::new(restore_report())),
        ..command_outcome(CommandDisposition::Failed)
    };
    let clock_ticked = DomainClockTicked {
        domain: name("tenant"),
        tick: DomainClockTickObservation {
            generation: 7,
            tick_id: 42,
            logical_boundary: Timestamp::from_unix_nanos(1_000),
            authority_utc: Timestamp::from_unix_nanos(2_000),
            serving_logical: Timestamp::from_unix_nanos(3_000),
        },
    }
    .encode(&limits())
    .assured("a corpus tick frame fits the default limits");
    let upload_identity = || {
        ResourceUploadIdentity::parse("corpus-upload")
            .assured("the corpus upload identity is valid")
    };
    let upload_reply = |request_id, disposition, message: &str| {
        UploadReply {
            request_id,
            disposition,
            message: message.to_string(),
            diagnostics: diagnostics(),
        }
        .encode(&limits())
        .assured("a corpus upload reply fits the default limits")
        .into_bytes()
    };
    let mut frames = vec![
        (
            "backup_download_chunk.nxbd",
            download(
                BackupDownloadMessage::encode_chunk(&[0x00, 0x7f, 0x80, 0xff], &limits())
                    .assured("a corpus chunk fits the default limits"),
            ),
        ),
        (
            "backup_download_complete.nxbd",
            download(
                BackupDownloadMessage::encode_complete(&limits())
                    .assured("a corpus completion fits the default limits"),
            ),
        ),
        (
            "backup_download_failed.nxbd",
            download(
                BackupDownloadMessage::encode_failed(
                    &BackupDownloadFailed {
                        failure: BackupDownloadFailure::NotRetained,
                        message: "no archive is retained under this reference".to_string(),
                    },
                    &limits(),
                )
                .assured("a corpus refusal fits the default limits"),
            ),
        ),
        (
            "backup_download_holder.nxbd",
            download(
                BackupDownloadMessage::encode_holder(&leader(), &limits())
                    .assured("a corpus holder answer fits the default limits"),
            ),
        ),
        (
            "backup_download_redirect.nxbd",
            download(
                BackupDownloadMessage::encode_redirect(
                    &LeaderRedirect {
                        leader: Some(leader()),
                    },
                    &limits(),
                )
                .assured("a corpus redirect fits the default limits"),
            ),
        ),
        (
            "backup_download_request.nxbq",
            BackupDownloadRequest {
                execution_reference: CommandExecutionReference::parse(
                    "0192d4e4-7b36-7c3e-9f00-5b2d8c3a1e44",
                )
                .assured("the corpus reference is a UUID"),
            }
            .encode(&limits())
            .assured("a corpus download request fits the default limits")
            .into_bytes(),
        ),
        (
            "backup_download_start.nxbd",
            download(
                BackupDownloadMessage::encode_start(
                    &BackupArchiveStart {
                        total_bytes: NonZeroU64::MAX,
                        digest: ArchiveDigest::from_bytes([0xa5; 32]),
                    },
                    &limits(),
                )
                .assured("a corpus start fits the default limits"),
            ),
        ),
        ("client_attach_domain_clock.nxcm", client(15)),
        ("client_cancel.nxcm", client(13)),
        ("client_choice.nxcm", client(14)),
        ("client_choice_relay_field.nxcm", client(17)),
        ("client_close_emitter.nxcm", client(24)),
        ("client_close_ingestor.nxcm", client(20)),
        ("client_command.nxcm", client(0)),
        ("client_command_bare.nxcm", client(2)),
        ("client_command_progress.nxcm", {
            let mut message = client_messages()[0].clone();
            message.progress = Some(
                crate::ProgressInterval::new(std::time::Duration::from_secs(30))
                    .assured("thirty seconds is above the protocol's shortest interval"),
            );
            message
                .encode(&limits())
                .assured("every corpus request fits the default limits")
                .into_bytes()
        }),
        ("client_commit.nxcm", client(1)),
        ("client_detach_domain_clock.nxcm", client(16)),
        ("client_open_emitter.nxcm", client(21)),
        ("client_open_ingestor.nxcm", client(18)),
        ("client_producer_credit.nxcm", client(26)),
        ("client_read_emitter_batch.nxcm", client(22)),
        ("client_settle_emitter_batch.nxcm", client(23)),
        ("client_submit_batch.nxcm", client(19)),
        ("client_subscribe.nxcm", client(11)),
        ("client_subscribe_restoring.nxcm", client(25)),
        ("client_suggest.nxcm", client(3)),
        (
            "restore_chunk.nxrm",
            RestoreChunk::encode(&[0x00, 0x7f, 0x80, 0xff], &limits())
                .assured("a corpus restore chunk fits the default limits")
                .into_bytes(),
        ),
        (
            "restore_failed.nxrr",
            RestoreReply {
                request_id: None,
                disposition: RestoreDisposition::UploadFailed {
                    failure: RestoreUploadFailure::DigestMismatch,
                    message: "the archive does not have its declared digest".to_string(),
                },
            }
            .encode(&limits())
            .assured("a corpus restore refusal fits the default limits")
            .into_bytes(),
        ),
        (
            "restore_outcome.nxrr",
            RestoreReply {
                request_id: Some(request(1)),
                disposition: RestoreDisposition::Outcome(Box::new(restore.clone())),
            }
            .encode(&limits())
            .assured("a corpus restore outcome fits the default limits")
            .into_bytes(),
        ),
        (
            "restore_start.nxrm",
            RestoreStart {
                request_id: request(1),
                execution_reference: CommandExecutionReference::parse(
                    "0192d4e4-7b36-7c3e-9f00-5b2d8c3a1e44",
                )
                .assured("the corpus reference is a UUID"),
                statement: "RESTORE CLUSTER FROM 'cluster.nvxb' ON EXISTING USER SKIP;".to_string(),
                archive: RestoreArchive {
                    total_bytes: NonZeroU64::MAX,
                    digest: ArchiveDigest::from_bytes([0x3c; 32]),
                },
            }
            .encode(&limits())
            .assured("a corpus restore start fits the default limits")
            .into_bytes(),
        ),
        (
            "server_choice.nxsm",
            reply(
                9,
                ReplyBody::Choice(ChoiceOutcome {
                    status: ChoiceStatus::Ready,
                    choices: vec![
                        Choice {
                            value: ChoiceValue::DomainPace(DomainPaceChoice::Paced),
                            presentation: ChoicePresentation {
                                label: "PACED".to_string(),
                                detail: Some("Wall clock".to_string()),
                                group: Some("Domain clock".to_string()),
                            },
                        },
                        Choice {
                            value: ChoiceValue::PlacementPolicy(PlacementPolicy::PreferColocation),
                            presentation: ChoicePresentation {
                                label: "PREFER COLOCATION".to_string(),
                                detail: None,
                                group: Some("Placement".to_string()),
                            },
                        },
                        Choice {
                            value: ChoiceValue::Domain(name("tenant")),
                            presentation: ChoicePresentation {
                                label: "tenant".to_string(),
                                detail: None,
                                group: None,
                            },
                        },
                        Choice {
                            value: ChoiceValue::Resource(name("bundle")),
                            presentation: ChoicePresentation {
                                label: "bundle".to_string(),
                                detail: None,
                                group: None,
                            },
                        },
                        Choice {
                            value: ChoiceValue::ResourceVersion(RequestedResourceVersion::Latest),
                            presentation: ChoicePresentation {
                                label: "LATEST".to_string(),
                                detail: Some("Highest completed version".to_string()),
                                group: Some("Resource version".to_string()),
                            },
                        },
                        Choice {
                            value: ChoiceValue::ResourceVersion(RequestedResourceVersion::Number(
                                3,
                            )),
                            presentation: ChoicePresentation {
                                label: "3".to_string(),
                                detail: Some("Completed version".to_string()),
                                group: Some("Resource version".to_string()),
                            },
                        },
                        Choice {
                            value: ChoiceValue::Model(NodeRef::new(
                                ModelKind::Relay,
                                name::<ModelName>("orders"),
                            )),
                            presentation: ChoicePresentation {
                                label: "orders".to_string(),
                                detail: Some("RELAY".to_string()),
                                group: Some("Models".to_string()),
                            },
                        },
                        Choice {
                            value: ChoiceValue::Field(name("amount")),
                            presentation: ChoicePresentation {
                                label: "amount".to_string(),
                                detail: Some("I64 OPTIONAL".to_string()),
                                group: Some("Relay field".to_string()),
                            },
                        },
                    ],
                    page_cursor: Some("choice-page-two".to_string()),
                }),
            ),
        ),
        (
            "server_command_backup.nxsm",
            reply(6, ReplyBody::Command(Box::new(backup))),
        ),
        (
            "server_command_cluster_status.nxsm",
            reply(
                36,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.cluster_status = Some(Box::new(crate::cluster_status::tests::example(
                        Some(7),
                        true,
                    )));
                    outcome
                })),
            ),
        ),
        (
            "server_command_cluster_status_unloaded.nxsm",
            reply(
                37,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.cluster_status =
                        Some(Box::new(crate::cluster_status::tests::example(None, false)));
                    outcome
                })),
            ),
        ),
        (
            "server_command_correlator_state_table.nxsm",
            reply(
                38,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.state = Some(Box::new(
                        crate::state_inspection::tests::correlation_key_inspection(),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_domain_labels.nxsm",
            reply(
                25,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.entity_labels =
                        Some(Box::new(crate::entity_labels::tests::owner_inspection(
                            nervix_models::EntityLabelOwner::Domain {
                                name: name("sales"),
                            },
                            false,
                            41,
                        )));
                    outcome
                })),
            ),
        ),
        (
            "server_command_domain_memory.nxsm",
            reply(
                50,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.domain_memory = Some(Box::new(crate::domain_memory::tests::example()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_drop_report.nxsm",
            reply(
                32,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.drop_report =
                        Some(Box::new(crate::command_reports::tests::drop_example()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_failed.nxsm",
            command(1, CommandDisposition::Failed),
        ),
        (
            "server_command_password_too_short.nxsm",
            command(
                1,
                CommandDisposition::PasswordProfileRefused(crate::PasswordProfileRefusal::TooShort),
            ),
        ),
        (
            "server_command_password_too_long.nxsm",
            command(
                1,
                CommandDisposition::PasswordProfileRefused(crate::PasswordProfileRefusal::TooLong),
            ),
        ),
        (
            "server_command_user_not_found.nxsm",
            command(1, CommandDisposition::UserNotFound(name("operator"))),
        ),
        (
            "server_command_unchanged.nxsm",
            command(1, CommandDisposition::Unchanged),
        ),
        (
            "server_command_user_access_self_target.nxsm",
            command(
                1,
                CommandDisposition::UserAccessSelfTarget(name("operator")),
            ),
        ),
        (
            "server_command_last_enabled_user.nxsm",
            command(1, CommandDisposition::LastEnabledUser),
        ),
        (
            "server_command_inferencer_state.nxsm",
            reply(
                23,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.state = Some(Box::new(
                        crate::state_inspection::tests::published::inference_sections(
                            u64::MAX,
                            [0x8000_0000, 0x7fc1_2345],
                            false,
                        ),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_inferencer_state_redacted.nxsm",
            reply(
                24,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.state = Some(Box::new(
                        crate::state_inspection::tests::published::inference_sections(
                            u64::MAX,
                            [0x7f80_0000, 0xff80_0000],
                            true,
                        ),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_labels_committed_max.nxsm",
            reply(
                23,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.entity_labels = Some(Box::new(
                        crate::entity_labels::tests::inspection(false, u64::MAX),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_labels_committed_zero.nxsm",
            reply(
                22,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.entity_labels =
                        Some(Box::new(crate::entity_labels::tests::inspection(false, 0)));
                    outcome
                })),
            ),
        ),
        (
            "server_command_labels_staged.nxsm",
            reply(
                24,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.entity_labels =
                        Some(Box::new(crate::entity_labels::tests::inspection(true, 0)));
                    outcome
                })),
            ),
        ),
        (
            "server_command_leader_unknown.nxsm",
            command(
                3,
                CommandDisposition::NotLeader(LeaderRedirect { leader: None }),
            ),
        ),
        (
            "server_command_license_refused.nxsm",
            reply(
                22,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Failed);
                    outcome.state = Some(Box::new(crate::StateInspection {
                        entity: crate::StateInspectionEntity::ClusterLicense,
                        result: crate::StateInspectionResult::Rejected(
                            crate::StateInspectionRejection::NotReady.into(),
                        ),
                    }));
                    outcome
                })),
            ),
        ),
        (
            "server_command_memory_warnings.nxsm",
            reply(
                49,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.memory_warnings =
                        Some(Box::new(crate::memory_plan::tests::warnings_example()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_operations_refused.nxsm",
            reply(
                23,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Failed);
                    outcome.state = Some(Box::new(crate::StateInspection {
                        entity: crate::StateInspectionEntity::ClusterOperations,
                        result: crate::StateInspectionResult::Rejected(
                            crate::StateInspectionRejection::NotReady.into(),
                        ),
                    }));
                    outcome
                })),
            ),
        ),
        (
            "server_command_nodes.nxsm",
            reply(
                31,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.node_inspection =
                        Some(Box::new(crate::node_inspection::tests::example()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_user_create.nxsm",
            reply(
                44,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.user_inspection = Some(Box::new(
                        crate::user_inspection::tests::create_declaration_sample(),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_user_current.nxsm",
            reply(
                45,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.user_inspection = Some(Box::new(
                        crate::user_inspection::tests::current_user_sample(),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_user_description.nxsm",
            reply(
                46,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.user_inspection =
                        Some(Box::new(crate::user_inspection::tests::description_sample()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_user_directory.nxsm",
            reply(
                47,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.user_inspection =
                        Some(Box::new(crate::user_inspection::tests::directory_sample()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_user_refused.nxsm",
            reply(
                48,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Failed);
                    outcome.user_inspection =
                        Some(Box::new(crate::user_inspection::tests::refused_sample()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_redirect.nxsm",
            command(
                2,
                CommandDisposition::NotLeader(LeaderRedirect {
                    leader: Some(leader()),
                }),
            ),
        ),
        (
            "server_command_reorderer_state_table.nxsm",
            reply(
                35,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.state = Some(Box::new(
                        crate::state_inspection::tests::ordering_key_inspection(),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_resource_labels_staged.nxsm",
            reply(
                26,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.entity_labels =
                        Some(Box::new(crate::entity_labels::tests::owner_inspection(
                            nervix_models::EntityLabelOwner::Resource(
                                nervix_models::ResourceCatalogKey::new(
                                    &name("sales"),
                                    &name("bundle"),
                                ),
                            ),
                            true,
                            41,
                        )));
                    outcome
                })),
            ),
        ),
        (
            "server_command_restore.nxsm",
            reply(19, ReplyBody::Command(Box::new(restore))),
        ),
        (
            "server_command_state.nxsm",
            reply(
                20,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.state = Some(Box::new(crate::state_inspection::tests::inspection(
                        u64::MAX,
                    )));
                    outcome
                })),
            ),
        ),
        (
            "server_command_state_change.nxsm",
            reply(
                36,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Failed);
                    outcome.state_change =
                        Some(Box::new(crate::state_change::tests::state_change_example()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_state_change_applied.nxsm",
            reply(
                39,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.state_change =
                        Some(Box::new(crate::state_change::tests::applied_example()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_state_change_full_list.nxsm",
            reply(
                37,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Failed);
                    outcome.state_change =
                        Some(Box::new(crate::state_change::tests::full_list_example()));
                    outcome
                })),
            ),
        ),
        (
            "server_command_state_change_unparametrized.nxsm",
            reply(
                38,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Failed);
                    outcome.state_change = Some(Box::new(
                        crate::state_change::tests::unparametrized_example(),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_state_refused.nxsm",
            reply(
                21,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Failed);
                    let mut state = crate::state_inspection::tests::inspection(1);
                    state.result = crate::StateInspectionResult::Rejected(
                        crate::StateInspectionRefusal::with_detail(
                            crate::StateInspectionRejection::UnknownTable,
                            "unknown table 'bogus'; available tables: record",
                        ),
                    );
                    outcome.state = Some(Box::new(state));
                    outcome
                })),
            ),
        ),
        (
            "server_command_state_table.nxsm",
            reply(
                34,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.state = Some(Box::new(
                        crate::state_inspection::tests::state_table_inspection(
                            true,
                            42,
                            Some("cursor-1".to_string()),
                        ),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_stop_completed.nxsm",
            reply(
                33,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.stop_report = Some(Box::new(
                        crate::command_reports::tests::stop_example(StopEnding::Completed),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_stop_enforced.nxsm",
            reply(
                34,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.stop_report = Some(Box::new(
                        crate::command_reports::tests::stop_example(StopEnding::Enforced {
                            by: StopRequestId::Operator(reference(
                                "0192d4e4-7b36-7c3e-9f00-5b2d8c3a1e44",
                            )),
                        }),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_stop_licensing.nxsm",
            reply(
                35,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.stop_report = Some(Box::new(
                        crate::command_reports::tests::stop_example(StopEnding::Enforced {
                            by: StopRequestId::Licensing,
                        }),
                    ));
                    outcome
                })),
            ),
        ),
        (
            "server_command_sync_cancelled_after_limit.nxsm",
            sync(
                36,
                SyncLevel::InMemory(SyncReplicas::Count(NonZeroU32::MAX)),
                SyncEnding::Cancelled(SyncCancellation::Limit {
                    after: Duration::new(90, 1),
                }),
            ),
        ),
        (
            "server_command_sync_cancelled_by_leadership_loss.nxsm",
            sync(
                37,
                SyncLevel::Durable(SyncTarget::Owner),
                SyncEnding::Cancelled(SyncCancellation::LeadershipLost),
            ),
        ),
        (
            "server_command_sync_cancelled_by_stop.nxsm",
            sync(
                38,
                SyncLevel::InMemory(SyncReplicas::All),
                SyncEnding::Cancelled(SyncCancellation::DomainStopped),
            ),
        ),
        (
            "server_command_sync_cancelled_on_request.nxsm",
            sync(
                39,
                SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::Count(two))),
                SyncEnding::Cancelled(SyncCancellation::Requested),
            ),
        ),
        (
            "server_command_sync_failed.nxsm",
            sync(
                40,
                SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)),
                SyncEnding::Failed,
            ),
        ),
        (
            "server_command_sync_reached.nxsm",
            sync(
                41,
                SyncLevel::Durable(SyncTarget::Owner),
                SyncEnding::Reached,
            ),
        ),
        (
            "server_command_unknown.nxsm",
            command(
                4,
                CommandDisposition::OutcomeUnknown(UnknownOutcomeCause::StillApplying),
            ),
        ),
        (
            "server_command_user_labels.nxsm",
            reply(
                27,
                ReplyBody::Command(Box::new({
                    let mut outcome = command_outcome(CommandDisposition::Completed {
                        already_existed: false,
                    });
                    outcome.entity_labels =
                        Some(Box::new(crate::entity_labels::tests::owner_inspection(
                            nervix_models::EntityLabelOwner::User {
                                name: name("operator"),
                            },
                            false,
                            41,
                        )));
                    outcome
                })),
            ),
        ),
        (
            "server_domain_clock_already_attached.nxsm",
            clock_attach(
                11,
                DomainClockAttachDisposition::AlreadyAttached(name("tenant")),
                "this session already follows the clock of domain 'tenant'",
            ),
        ),
        (
            "server_domain_clock_attach_refused.nxsm",
            clock_attach(
                12,
                DomainClockAttachDisposition::Refused(DomainClockAttachRefusal::InTransaction),
                "session-scoped and client-local statements cannot be queued in a transaction",
            ),
        ),
        (
            "server_domain_clock_attached.nxsm",
            clock_attach(
                10,
                DomainClockAttachDisposition::Attached {
                    domain: name("tenant"),
                    clock: paced_clock,
                },
                "attached to the clock of domain 'tenant'",
            ),
        ),
        (
            "server_domain_clock_detached.nxsm",
            clock_detach(
                14,
                DomainClockDetachDisposition::Detached(name("tenant")),
                "detached from the clock of domain 'tenant'",
            ),
        ),
        (
            "server_domain_clock_domain_not_found.nxsm",
            clock_attach(
                13,
                DomainClockAttachDisposition::DomainNotFound(name("missing")),
                "domain 'missing' does not exist",
            ),
        ),
        ("server_domain_clock_ended.nxsm", clock_ended.into_bytes()),
        (
            "server_domain_clock_not_attached.nxsm",
            clock_detach(
                15,
                DomainClockDetachDisposition::NotAttached(name("tenant")),
                "this session does not follow the clock of domain 'tenant'",
            ),
        ),
        (
            "server_domain_clock_stopped.nxsm",
            clock_observed(0, DomainClockObservedState::Stopped),
        ),
        ("server_domain_clock_ticked.nxsm", clock_ticked.into_bytes()),
        (
            "server_domain_clock_uninstalled.nxsm",
            clock_observed(7, DomainClockObservedState::Uninstalled),
        ),
        (
            "server_domain_clock_unpaced.nxsm",
            clock_observed(1, DomainClockObservedState::Unpaced),
        ),
        (
            "server_emitter_batch.nxsm",
            reply(
                23,
                ReplyBody::ReadEmitterBatch(ReadEmitterBatchOutcome {
                    disposition: ReadEmitterDisposition::Batch(EmitterBatchReceived {
                        identity: uuid::Uuid::from_bytes([0xA3; 16]),
                        reference: uuid::Uuid::from_bytes([0xB4; 16]),
                        source_relay: name("orders"),
                        branch_fingerprint: Some([0xC5; 32]),
                        batch: Bytes::from_static(b"ARROW-IPC-OUTPUT"),
                        members: 2,
                        execution_now: Timestamp::from_unix_nanos(1_700_000_000_000_000_000),
                    }),
                    message: String::new(),
                }),
            ),
        ),
        (
            "server_emitter_closed.nxsm",
            reply(
                25,
                ReplyBody::CloseEmitter(CloseEmitterOutcome {
                    disposition: EmitterCloseDisposition::Closed,
                    message: String::new(),
                }),
            ),
        ),
        (
            "server_emitter_opened.nxsm",
            reply(
                22,
                ReplyBody::OpenEmitter(OpenEmitterOutcome {
                    disposition: OpenEmitterDisposition::Opened(Box::new(EmitterOpened {
                        domain: name("tenant"),
                        emitter: name("app_output"),
                        fields: producer_fields(),
                        generation: 4,
                        contract: nervix_models::ClientEndpointContract::from_digest([7; 32]),
                        window: AckWindow::Parallel { max: non_zero(8) },
                        ack_timeout: Duration::from_secs(30),
                        retry_backoff: Duration::from_millis(100),
                        retry_max_backoff: Duration::from_secs(1),
                        granted: ClientConsumerLimits {
                            batches: NonZeroU32::new(8).assured("literal nonzero"),
                            bytes: non_zero(4 * 1024 * 1024),
                        },
                        max_batch_bytes: 1024 * 1024,
                        max_batch_rows: 16,
                    })),
                    message: "consumer attached".to_string(),
                }),
            ),
        ),
        (
            "server_emitter_refused.nxsm",
            reply(
                22,
                ReplyBody::OpenEmitter(OpenEmitterOutcome {
                    disposition: OpenEmitterDisposition::Refused {
                        refusal: EmitterOpenRefusal::EndpointUnavailable,
                        recovery: RefusalRecovery::Announced,
                    },
                    message: "emitter 'app_output' is not running on node-2".to_string(),
                }),
            ),
        ),
        (
            "server_emitter_settled.nxsm",
            reply(
                24,
                ReplyBody::SettleEmitterBatch(SettleEmitterBatchOutcome {
                    disposition: EmitterSettlement::Confirmed,
                    message: String::new(),
                }),
            ),
        ),
        (
            "server_ingestor_closed.nxsm",
            reply(
                21,
                ReplyBody::CloseIngestor(CloseIngestorOutcome {
                    disposition: CloseIngestorDisposition::Closed,
                    message: "producer 19 closed".to_string(),
                }),
            ),
        ),
        (
            "server_ingestor_opened.nxsm",
            reply(
                19,
                ReplyBody::OpenIngestor(OpenIngestorOutcome {
                    disposition: OpenIngestorDisposition::Opened(Box::new(producer_opened)),
                    message: "producer attached to ingestor 'orders_in'".to_string(),
                }),
            ),
        ),
        (
            "server_ingestor_refused.nxsm",
            reply(
                19,
                ReplyBody::OpenIngestor(OpenIngestorOutcome {
                    disposition: OpenIngestorDisposition::Refused {
                        refusal: ClientProducerRefusal::SchemaMismatch,
                        recovery: RefusalRecovery::Retry,
                    },
                    message: "field 'card' differs in sensitivity".to_string(),
                }),
            ),
        ),
        (
            "server_notice_cluster_parameters.nxsm",
            notice(
                NoticeLevel::Info,
                NoticeKind::ClusterParameters,
                "cluster parameters committed at revision 3",
            ),
        ),
        (
            "server_notice_control_plane.nxsm",
            notice(
                NoticeLevel::Error,
                NoticeKind::ControlPlane,
                "failed to apply domain clock progress for 'tenant'",
            ),
        ),
        (
            "server_notice_leadership.nxsm",
            notice(
                NoticeLevel::Info,
                NoticeKind::Leadership,
                "raft transition: state=Leader leader=node-1 term=2 last_log_index=7 \
                 last_applied=7",
            ),
        ),
        (
            "server_notice_licensing.nxsm",
            notice(
                NoticeLevel::Warning,
                NoticeKind::Licensing,
                "refresh_overdue: licensing time crossed the signed overdue deadline",
            ),
        ),
        (
            "server_notice_membership.nxsm",
            notice(
                NoticeLevel::Info,
                NoticeKind::Membership,
                "node 'node-2' restarted (incarnation 1793845627114630656)",
            ),
        ),
        (
            "server_notice_runtime.nxsm",
            runtime_error_notice(
                MessageErrorClass::CODEC,
                ModelKind::Ingestor,
                "orders_in",
                "ingestor 'orders_in' message error in domain 'tenant': decode rejection",
            ),
        ),
        (
            "server_notice_runtime_destination_limit.nxsm",
            runtime_error_notice(
                MessageErrorClass::DESTINATION_LIMIT,
                ModelKind::Emitter,
                "audit_log",
                "emitter 'audit_log' message error in domain 'tenant': encoded Syslog UDP payload \
                 is 65541 bytes; maximum is 65507",
            ),
        ),
        (
            "server_producer_admission.nxsm",
            producer_admission.into_bytes(),
        ),
        (
            "server_producer_credit_granted.nxsm",
            reply(
                27,
                ReplyBody::ProducerCredit(ProducerCreditOutcome {
                    disposition: ProducerCreditDisposition::Granted,
                    message: String::new(),
                }),
            ),
        ),
        (
            "server_producer_credit_not_granted.nxsm",
            reply(
                27,
                ReplyBody::ProducerCredit(ProducerCreditOutcome {
                    disposition: ProducerCreditDisposition::NotGranted(
                        ProducerCreditRefusal::ProducerEnded,
                    ),
                    message: "producer 19 takes no more batches".to_string(),
                }),
            ),
        ),
        (
            "server_producer_credit_too_large.nxsm",
            reply(
                27,
                ReplyBody::ProducerCredit(ProducerCreditOutcome {
                    disposition: ProducerCreditDisposition::NotGranted(
                        ProducerCreditRefusal::BatchTooLarge,
                    ),
                    message: "a batch of producer 19 carries at most 1048576 bytes".to_string(),
                }),
            ),
        ),
        ("server_producer_ended.nxsm", producer_ended.into_bytes()),
        (
            "server_refused_open_available.nxsm",
            refused_open_available.into_bytes(),
        ),
        (
            "server_leader_write_ready.nxsm",
            LeaderWriteReady
                .encode(&limits())
                .assured("a corpus write readiness notice fits the default limits")
                .into_bytes(),
        ),
        (
            "server_rejected.nxsm",
            reply(
                5,
                ReplyBody::Rejected(RequestRejected {
                    rejection: RequestRejection::InvalidRequest,
                    field: Some("SubscribeRequest.subscription_type".to_string()),
                    message: "`SubscribeRequest.subscription_type` is required".to_string(),
                }),
            ),
        ),
        (
            "server_request_progress.nxsm",
            crate::RequestProgress {
                request_id: request(9),
                waiting: None,
            }
            .encode(&limits())
            .assured("a progress report fits the default limits")
            .into_bytes(),
        ),
        (
            "server_request_waiting.nxsm",
            crate::RequestProgress {
                request_id: request(9),
                waiting: Some(crate::WaitingOperation {
                    id: Some(
                        nervix_models::CommandExecutionReference::parse("stop-orders")
                            .assured("the literal is a valid reference"),
                    ),
                    kind: nervix_models::WaitingOperationKind::Stop,
                    since: nervix_models::Timestamp::from_unix_nanos(1_700_000_000_000_000_000),
                }),
            }
            .encode(&limits())
            .assured("a progress report fits the default limits")
            .into_bytes(),
        ),
        ("server_rows.nxsm", rows_frame(&limits()).into_bytes()),
        (
            "server_session_authentication_revoked.nxsm",
            crate::SessionEnding {
                reason: crate::SessionEndReason::AuthenticationRevoked,
            }
            .encode(&limits())
            .assured("an authentication ending fits the session limits")
            .into_bytes(),
        ),
        (
            "server_session_opened.nxsm",
            crate::SessionOpened {
                credential_revision: nervix_models::CredentialRevision::at_revision(1),
                limits: limits(),
                pacing: pacing(Some(Duration::from_secs(600))),
            }
            .encode()
            .assured("the current opening fits its fixed envelope")
            .into_bytes(),
        ),
        (
            "server_session_opened_before_parameters.nxsm",
            crate::SessionOpened {
                credential_revision: nervix_models::CredentialRevision::at_revision(1),
                limits: limits(),
                pacing: pacing(None),
            }
            .encode()
            .assured("an opening without a retry validity fits its fixed envelope")
            .into_bytes(),
        ),
        (
            "server_submission_completed.nxsm",
            submission(20, ClientSubmissionOutcome::Completed, ""),
        ),
        (
            "server_submission_rows.nxsm",
            reply(
                20,
                ReplyBody::SubmissionRowsPart(Box::new(crate::SubmissionRowsPart {
                    row_count: std::num::NonZeroU32::new(7).unwrap(),
                    total_results: std::num::NonZeroU32::new(5).unwrap(),
                    offset: 0,
                    incomplete: vec![
                        ClientRowOutcome {
                            row: 0,
                            result: ClientRowResult::failed(ClientProcessingFailure::Rejected),
                        },
                        ClientRowOutcome {
                            row: 2,
                            result: ClientRowResult::failed(ClientProcessingFailure::AckTimedOut),
                        },
                        ClientRowOutcome {
                            row: 4,
                            result: ClientRowResult::Interrupted,
                        },
                        ClientRowOutcome {
                            row: 5,
                            result: ClientRowResult::Throttled {
                                retry_after: nervix_models::DurationValue::from_nanoseconds(
                                    250_000_000,
                                ),
                            },
                        },
                        ClientRowOutcome {
                            row: 6,
                            result: ClientRowResult::NotTaken,
                        },
                    ],
                })),
            ),
        ),
        (
            "server_submission_not_admitted.nxsm",
            submission(
                20,
                ClientSubmissionOutcome::NotAdmitted(ClientSubmissionRefusal::InvalidBatch(
                    ClientBatchDefect::TooManyRows,
                )),
                "the batch has 70000 rows, more than the 65536 one batch may carry",
            ),
        ),
        (
            "server_submission_unknown.nxsm",
            submission(
                20,
                ClientSubmissionOutcome::OutcomeUnknown(ClientOutcomeUncertainty::OwnerLost),
                "the connection to node-2 was lost",
            ),
        ),
        ("server_subscription_ended.nxsm", ended.into_bytes()),
        (
            "server_subscription_opened.nxsm",
            reply(
                7,
                ReplyBody::Subscribe(SubscribeOutcome {
                    disposition: SubscribeDisposition::Opened(Box::new(opened)),
                    message: "created subscription 'live'".to_string(),
                    diagnostics: Vec::new(),
                }),
            ),
        ),
        (
            "server_subscription_refused.nxsm",
            reply(
                26,
                ReplyBody::Subscribe(SubscribeOutcome {
                    disposition: SubscribeDisposition::Refused {
                        refusal: SubscriptionRefusal::RelayNotFound,
                        recovery: RefusalRecovery::Retry,
                    },
                    message: "stream 'orders' does not exist in domain 'tenant'".to_string(),
                    diagnostics: vec![Diagnostic {
                        message: "stream 'orders' not found".to_string(),
                        span: None,
                    }],
                }),
            ),
        ),
        (
            "server_suggest.nxsm",
            reply(
                8,
                ReplyBody::Suggest(SuggestOutcome {
                    status: SuggestionStatus::Ready,
                    suggestions: vec![Suggestion {
                        value: "CLUSTER".to_string(),
                        kind: SuggestionKind::Text,
                        edit: TextEdit {
                            start: 5,
                            end: 10,
                            replacement: "CLUSTER".to_string(),
                        },
                    }],
                    continuation: Some("next-page".to_string()),
                }),
            ),
        ),
        (
            "upload_chunk.nxum",
            UploadChunk::encode(&[0x00, 0x7f, 0x80, 0xff], &limits())
                .assured("a corpus upload chunk fits the default limits")
                .into_bytes(),
        ),
        (
            "upload_failed_identity_conflict.nxur",
            upload_reply(
                Some(request(u64::MAX)),
                UploadDisposition::Failed {
                    upload_identity: Some(upload_identity()),
                    failure: UploadFailure::IdentityConflict,
                    assigned_version: Some(NonZeroU64::MAX),
                },
                "the identity already names another archive",
            ),
        ),
        (
            "upload_failed_invalid_stream.nxur",
            upload_reply(
                None,
                UploadDisposition::Failed {
                    upload_identity: None,
                    failure: UploadFailure::InvalidStream,
                    assigned_version: None,
                },
                "the stream has no start",
            ),
        ),
        (
            "upload_installed.nxur",
            upload_reply(
                Some(request(1)),
                UploadDisposition::Installed {
                    upload_identity: upload_identity(),
                    version: NonZeroU64::MAX,
                    origin: OutcomeOrigin::Executed,
                },
                "installed",
            ),
        ),
        (
            "upload_recovered.nxur",
            upload_reply(
                Some(request(2)),
                UploadDisposition::Installed {
                    upload_identity: upload_identity(),
                    version: non_zero(1),
                    origin: OutcomeOrigin::Recovered,
                },
                "recovered",
            ),
        ),
        (
            "upload_redirect.nxur",
            upload_reply(
                Some(request(3)),
                UploadDisposition::NotLeader(LeaderRedirect {
                    leader: Some(leader()),
                }),
                "retry on the leader",
            ),
        ),
        (
            "upload_redirect_unknown.nxur",
            upload_reply(
                None,
                UploadDisposition::NotLeader(LeaderRedirect { leader: None }),
                "no leader is known",
            ),
        ),
        (
            "upload_start.nxum",
            UploadStart {
                request_id: request(u64::MAX),
                domain: name("tenant"),
                resource: name("bundle"),
                upload_identity: upload_identity(),
                total_bytes: NonZeroU64::MAX,
            }
            .encode(&limits())
            .assured("a corpus upload start fits the default limits")
            .into_bytes(),
        ),
    ];
    let records = crate::state_inspection::tests::wasm_records(
        crate::state_inspection::tests::wasm_inspection(),
        nervix_models::WasmStateInspectionFormat::Jsonl,
        0,
        "branch-position",
    );
    let names = [
        "server_command_wasm_state_started.nxsm",
        "server_command_wasm_state_unit.nxsm",
        "server_command_wasm_state_described_branch.nxsm",
        "server_command_wasm_state_failed_render.nxsm",
        "server_command_wasm_state_completed.nxsm",
    ];
    assert_eq!(records.len(), names.len());
    frames.extend(names.into_iter().zip(records).map(|(name, record)| {
        (
            name,
            reply(27, ReplyBody::WasmStateRecord(Box::new(record))),
        )
    }));
    frames.extend(
        describe_streams()
            .into_iter()
            .map(|(name, id, body)| (name, reply(id, body))),
    );
    frames.sort_by_key(|(name, _)| *name);
    frames
}

/// Four streamed `DESCRIBE` replies, each named in the order its parts arrive. A stream answers
/// one command request: its records in the order they became ready, then one terminal outcome
/// whose message is the complete description, units in unit order, all under that request's
/// identity. A deduplicator reports a unit's counts with and without its resident memory, a unit
/// with no lines and an unassigned unit's refusal. An inferencer reports the native memory of its
/// loaded sessions and each replica's revision, one of them absent. A parametrizer moving keys
/// reports its header in two records, one node's units in two consecutive records, unassigned
/// units and its totals. Another parametrizer's totals are refused.
fn describe_streams() -> Vec<(&'static str, u64, ReplyBody)> {
    use nervix_models::{
        ClusterNodeName, DomainNodeRef, InferencerReplicaProgress, InferencerStateSummary,
        NodeUnitRef, PartitionTransitionTotals, ResidentStateMemory, StateInspectionCounts,
        StateInspectionRejection, Unit, UnitPartitionCounts,
    };

    use crate::{DescribeRecord, DescribeUnitResult, ParametrizerUnitReport};

    let owned =
        |lines: &[&str]| -> Vec<String> { lines.iter().map(|line| (*line).to_string()).collect() };
    let entity = |kind, identifier: &str| {
        DomainNodeRef::new(
            name("sales"),
            NodeRef::new(kind, name::<ModelName>(identifier)),
        )
    };
    let owner = |node: &str| Some(name::<ClusterNodeName>(node));
    let unit = |kind, identifier: &str, partition| {
        NodeUnitRef::new(
            NodeRef::new(kind, name::<ModelName>(identifier)),
            Unit::partition(partition),
        )
    };
    let record = |record: DescribeRecord| ReplyBody::DescribeRecord(Box::new(record));
    let outcome = |parts: &[&[&str]]| {
        let mut outcome = command_outcome(CommandDisposition::Completed {
            already_existed: false,
        });
        outcome.message = parts.concat().join("\n");
        outcome.diagnostics = Vec::new();
        outcome.statements = Vec::new();
        outcome.transaction = None;
        outcome.transaction_admission = None;
        ReplyBody::Command(Box::new(outcome))
    };

    let deduplicator = ["deduplicator: seen_orders", "", "key schema: tenant_key Δ"];
    let counted = ["partition 0: owner=node-1 branches=18446744073709551615 rows=0 bytes=1"];
    let refused = ["partition 2: unavailable (owner_unavailable)"];
    let metrics = ["nervix_deduplicator_keys{partition=\"0\"} 7"];
    let inferencer = ["inferencer: running", "state: carried"];
    let sessions = [
        "owner=node-1 branches=3 state_bytes=18446744073709551615 sessions=2 \
         session_bytes=268435456",
    ];
    let parametrizer = [
        "parametrizer: by_tenant",
        "schema: tenant_key",
        "ttl: 5m",
        "max branches: 1024",
        "partitions: 8",
    ];
    let details = [
        "partition shares: 128 in partitions 0-7",
        "partition epoch: 2",
        "previous partitions: 4",
        "previous partition shares: 256 in partitions 0-3",
    ];
    let first_piece = [
        "deduplicator seen_orders partition 0: owner=node-1 held=18446744073709551615 claiming=0 \
         waiting=1 claimed=2",
        "relay profiles partition 2: owner=node-1 unavailable (not_ready)",
    ];
    let second_piece = [
        "window_processor windows partition 5: owner=node-1 held=0 claiming=0 waiting=0 claimed=0",
    ];
    let unassigned = ["deduplicator seen_orders partition 7: unavailable (owner_unavailable)"];
    let totals = ["keys pending: 3", "keys claimed: 18446744073709551615"];
    let unreported = ["parametrizer: by_account", "partitions: 2"];
    let unreported_unit =
        ["deduplicator seen_accounts partition 1: unavailable (owner_unavailable)"];
    let unreported_totals = [
        "keys pending: unavailable (owner_unavailable)",
        "keys claimed: unavailable (owner_unavailable)",
    ];

    vec![
        (
            "server_describe_deduplicator_1_started.nxsm",
            32,
            record(DescribeRecord::Started {
                entity: entity(ModelKind::Deduplicator, "seen_orders"),
                statement: 1,
                unit_count: 3,
                lines: owned(&deduplicator),
            }),
        ),
        (
            "server_describe_deduplicator_2_unit_counted.nxsm",
            32,
            record(DescribeRecord::Unit {
                unit: Unit::partition(0),
                owner: owner("node-1"),
                result: DescribeUnitResult::Counts(StateInspectionCounts {
                    branches: u64::MAX,
                    rows: 0,
                    bytes: 1,
                    resident_memory: Some(ResidentStateMemory {
                        private_bytes: u64::MAX,
                        shared_input_bytes: 0,
                    }),
                }),
                lines: owned(&counted),
            }),
        ),
        (
            "server_describe_deduplicator_3_unit_refused.nxsm",
            32,
            record(DescribeRecord::Unit {
                unit: Unit::partition(2),
                owner: None,
                result: DescribeUnitResult::Refused(StateInspectionRejection::OwnerUnavailable),
                lines: owned(&refused),
            }),
        ),
        (
            "server_describe_deduplicator_4_unit_without_memory.nxsm",
            32,
            record(DescribeRecord::Unit {
                unit: Unit::partition(1),
                owner: owner("node-2"),
                result: DescribeUnitResult::Counts(StateInspectionCounts {
                    branches: 0,
                    rows: 0,
                    bytes: 0,
                    resident_memory: None,
                }),
                lines: Vec::new(),
            }),
        ),
        (
            "server_describe_deduplicator_5_metrics.nxsm",
            32,
            record(DescribeRecord::Metrics {
                lines: owned(&metrics),
            }),
        ),
        (
            "server_describe_deduplicator_6_outcome.nxsm",
            32,
            outcome(&[
                &deduplicator,
                &counted,
                &["partition 1: owner=node-2 branches=0 rows=0 bytes=0"],
                &refused,
                &metrics,
            ]),
        ),
        (
            "server_describe_inferencer_1_started.nxsm",
            33,
            record(DescribeRecord::Started {
                entity: entity(ModelKind::Inferencer, "running"),
                statement: 0,
                unit_count: 1,
                lines: owned(&inferencer),
            }),
        ),
        (
            "server_describe_inferencer_2_unit_sessions.nxsm",
            33,
            record(DescribeRecord::Unit {
                unit: Unit::SINGLE,
                owner: owner("node-1"),
                result: DescribeUnitResult::Inferencer(InferencerStateSummary {
                    branches: 3,
                    state_bytes: u64::MAX,
                    sessions: 2,
                    session_bytes: 268_435_456,
                    run_bytes: 65_536,
                    published_revision: Some(u64::MAX),
                    persisted_revision: None,
                    replicas: vec![
                        InferencerReplicaProgress {
                            node: name("node-2"),
                            replicated_revision: Some(0),
                        },
                        InferencerReplicaProgress {
                            node: name("node-3"),
                            replicated_revision: None,
                        },
                    ],
                }),
                lines: owned(&sessions),
            }),
        ),
        (
            "server_describe_inferencer_3_outcome.nxsm",
            33,
            outcome(&[&inferencer, &sessions]),
        ),
        (
            "server_describe_parametrizer_1_started.nxsm",
            34,
            record(DescribeRecord::Started {
                entity: entity(ModelKind::Parametrizer, "by_tenant"),
                statement: 0,
                unit_count: 4,
                lines: owned(&parametrizer),
            }),
        ),
        (
            "server_describe_parametrizer_2_details.nxsm",
            34,
            record(DescribeRecord::Details {
                lines: owned(&details),
            }),
        ),
        (
            "server_describe_parametrizer_3_owner.nxsm",
            34,
            record(DescribeRecord::ParametrizerOwner {
                owner: owner("node-1"),
                units: vec![
                    ParametrizerUnitReport {
                        unit: unit(ModelKind::Deduplicator, "seen_orders", 0),
                        result: Ok(UnitPartitionCounts {
                            held: u64::MAX,
                            claiming: 0,
                            waiting: 1,
                            claimed: 2,
                        }),
                    },
                    ParametrizerUnitReport {
                        unit: unit(ModelKind::Relay, "profiles", 2),
                        result: Err(StateInspectionRejection::NotReady),
                    },
                ],
                lines: owned(&first_piece),
            }),
        ),
        (
            "server_describe_parametrizer_4_owner_continued.nxsm",
            34,
            record(DescribeRecord::ParametrizerOwner {
                owner: owner("node-1"),
                units: vec![ParametrizerUnitReport {
                    unit: unit(ModelKind::WindowProcessor, "windows", 5),
                    result: Ok(UnitPartitionCounts {
                        held: 0,
                        claiming: 0,
                        waiting: 0,
                        claimed: 0,
                    }),
                }],
                lines: owned(&second_piece),
            }),
        ),
        (
            "server_describe_parametrizer_5_owner_unassigned.nxsm",
            34,
            record(DescribeRecord::ParametrizerOwner {
                owner: None,
                units: vec![ParametrizerUnitReport {
                    unit: unit(ModelKind::Deduplicator, "seen_orders", 7),
                    result: Err(StateInspectionRejection::OwnerUnavailable),
                }],
                lines: owned(&unassigned),
            }),
        ),
        (
            "server_describe_parametrizer_6_totals.nxsm",
            34,
            record(DescribeRecord::ParametrizerTotals {
                result: Ok(PartitionTransitionTotals {
                    pending: 3,
                    claimed: u64::MAX,
                }),
                lines: totals.map(str::to_string),
            }),
        ),
        (
            "server_describe_parametrizer_7_outcome.nxsm",
            34,
            outcome(&[
                &parametrizer,
                &details,
                &totals,
                &first_piece[..1],
                &unassigned,
                &first_piece[1..],
                &second_piece,
            ]),
        ),
        (
            "server_describe_parametrizer_unreported_1_started.nxsm",
            35,
            record(DescribeRecord::Started {
                entity: entity(ModelKind::Parametrizer, "by_account"),
                statement: 0,
                unit_count: 1,
                lines: owned(&unreported),
            }),
        ),
        (
            "server_describe_parametrizer_unreported_2_owner_unassigned.nxsm",
            35,
            record(DescribeRecord::ParametrizerOwner {
                owner: None,
                units: vec![ParametrizerUnitReport {
                    unit: unit(ModelKind::Deduplicator, "seen_accounts", 1),
                    result: Err(StateInspectionRejection::OwnerUnavailable),
                }],
                lines: owned(&unreported_unit),
            }),
        ),
        (
            "server_describe_parametrizer_unreported_3_totals_refused.nxsm",
            35,
            record(DescribeRecord::ParametrizerTotals {
                result: Err(StateInspectionRejection::OwnerUnavailable),
                lines: unreported_totals.map(str::to_string),
            }),
        ),
        (
            "server_describe_parametrizer_unreported_4_outcome.nxsm",
            35,
            outcome(&[&unreported, &unreported_totals, &unreported_unit]),
        ),
    ]
}

/// A backup summary at the edges of every field's range: the largest archive, the earliest and
/// latest instants, a present zero user count, and domains in ascending order.
fn backup_archive() -> BackupArchiveSummary {
    BackupArchiveSummary {
        total_bytes: NonZeroU64::MAX,
        digest: ArchiveDigest::from_bytes([0x5a; 32]),
        captured_at: Timestamp::from_unix_nanos(i64::MIN),
        retained_until: Timestamp::from_unix_nanos(i64::MAX),
        resources: BackupResources::Omitted,
        users: Some(0),
        domains: vec![
            BackupDomainSummary {
                domain: name("analytics"),
                revision: u64::MAX,
                cut: nervix_models::BackupCut::ConfigurationOnly,
                sections: 0,
                section_bytes: u64::MAX,
            },
            BackupDomainSummary {
                domain: name("tenant"),
                revision: 1,
                cut: nervix_models::BackupCut::Live,
                sections: 7,
                section_bytes: 4096,
            },
        ],
    }
}

/// A restore report of every step kind and outcome, user counts at the edges of their range, a
/// domain restored under another name, and what a server lacked for it.
fn restore_report() -> RestoreReport {
    RestoreReport {
        mode: RestoreMode::Apply,
        archive: RestoreArchive {
            total_bytes: NonZeroU64::MAX,
            digest: ArchiveDigest::from_bytes([0x3c; 32]),
        },
        captured_at: Timestamp::from_unix_nanos(i64::MIN),
        users: Some(RestoredUsers {
            created: u64::MAX,
            skipped: 0,
            replaced: 7,
        }),
        domains: vec![
            RestoredDomain {
                source: name("tenant"),
                domain: name("tenant_copy"),
                resource_versions: 3,
                models: u64::MAX,
                status: nervix_models::DomainStatus::Stopped,
                start_version: 4,
                planned_models: None,
                applied_memory_warnings: Some(MemoryWarnings {
                    shortfalls: vec![ServerShortfall {
                        server: name("node-1"),
                        room: MemoryRoom {
                            bytes: 0,
                            bound: MemoryRoomBound::AvailableRam,
                            missing: Vec::new(),
                        },
                        nodes: vec![NodeShortfall {
                            node: NodeRef::new(ModelKind::Relay, name::<ModelName>("orders")),
                            units: non_zero(2),
                            planned: PlannedMemory::AtLeast(1 << 20),
                            basis: PlanBasis::Maximum,
                            elsewhere: None,
                        }],
                    }],
                    ..MemoryWarnings::default()
                }),
            },
            RestoredDomain {
                source: name("analytics"),
                domain: name("analytics"),
                resource_versions: 0,
                models: 0,
                status: nervix_models::DomainStatus::Stopped,
                start_version: 4,
                planned_models: None,
                applied_memory_warnings: None,
            },
        ],
        steps: vec![
            RestoreStepReport {
                step: RestoreStep::Users,
                outcome: RestoreStepOutcome::Applied,
            },
            RestoreStepReport {
                step: RestoreStep::CreateDomain(name("tenant_copy")),
                outcome: RestoreStepOutcome::Planned,
            },
            RestoreStepReport {
                step: RestoreStep::ImportResources(name("tenant_copy")),
                outcome: RestoreStepOutcome::Failed,
            },
            RestoreStepReport {
                step: RestoreStep::ApplyModels(name("tenant_copy")),
                outcome: RestoreStepOutcome::NotAttempted,
            },
        ],
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(text, "{byte:02x}").assured("writing to a String cannot fail");
    }
    text
}

fn text(value: &str) -> String {
    format!("str:{}", hex(value.as_bytes()))
}

fn type_name(ty: &ParseAsType) -> String {
    match ty {
        ParseAsType::U8 => "U8".to_string(),
        ParseAsType::I8 => "I8".to_string(),
        ParseAsType::U16 => "U16".to_string(),
        ParseAsType::I16 => "I16".to_string(),
        ParseAsType::U32 => "U32".to_string(),
        ParseAsType::I32 => "I32".to_string(),
        ParseAsType::U64 => "U64".to_string(),
        ParseAsType::I64 => "I64".to_string(),
        ParseAsType::F32 => "F32".to_string(),
        ParseAsType::F64 => "F64".to_string(),
        ParseAsType::Bool => "BOOL".to_string(),
        ParseAsType::String => "STRING".to_string(),
        ParseAsType::Bytes => "BYTES".to_string(),
        ParseAsType::Datetime => "DATETIME".to_string(),
        ParseAsType::Duration => "DURATION".to_string(),
        ParseAsType::Decimal(decimal) => {
            format!("DECIMAL<{},{}>", decimal.precision(), decimal.scale())
        }
        ParseAsType::Array { element, len } => format!("FIXED_LIST<{},{len}>", type_name(element)),
        ParseAsType::Vec { element } => format!("LIST<{}>", type_name(element)),
    }
}

fn field_line(prefix: &str, field: &SchemaField) -> String {
    let nullable = if field.optional {
        "nullable"
    } else {
        "required"
    };
    let sensitive = if field.sensitive {
        "sensitive"
    } else {
        "public"
    };
    format!(
        "{prefix} {} {} {nullable} {sensitive}",
        field.name.as_str(),
        type_name(&field.ty)
    )
}

fn render_cell(cell: CellView<'_>) -> String {
    match cell {
        CellView::Null => "null".to_string(),
        CellView::Redacted => "redacted".to_string(),
        CellView::U8(value) => format!("u8:{value}"),
        CellView::I8(value) => format!("i8:{value}"),
        CellView::U16(value) => format!("u16:{value}"),
        CellView::I16(value) => format!("i16:{value}"),
        CellView::U32(value) => format!("u32:{value}"),
        CellView::I32(value) => format!("i32:{value}"),
        CellView::U64(value) => format!("u64:{value}"),
        CellView::I64(value) => format!("i64:{value}"),
        CellView::F32(value) => format!("f32:{:08x}", value.to_bits()),
        CellView::F64(value) => format!("f64:{:016x}", value.to_bits()),
        CellView::Bool(value) => format!("bool:{value}"),
        CellView::String(value) => text(value),
        CellView::Bytes(value) => format!("bytes:{}", hex(value)),
        CellView::Datetime(value) => format!("datetime:{}", value.unix_nanos()),
        CellView::Duration(value) => format!("duration:{}", value.nanoseconds()),
        CellView::Decimal(value) => format!("decimal:{}", hex(value.unscaled_bytes())),
        CellView::List(elements) => {
            let elements: Vec<String> = elements.iter().map(render_cell).collect();
            format!("list[{}]", elements.join(","))
        }
    }
}

fn cells(values: CellsView<'_>, fields: &[SchemaField]) -> String {
    let rendered: Vec<String> = values
        .iter()
        .zip(fields)
        .map(|(value, field)| format!("{}={}", field.name.as_str(), render_cell(value)))
        .collect();
    rendered.join(" ")
}

fn disposition(disposition: &CommandDisposition) -> &'static str {
    match disposition {
        CommandDisposition::Completed { .. } => "completed",
        CommandDisposition::Unchanged => "unchanged",
        CommandDisposition::Failed => "failed",
        CommandDisposition::UserNotFound(_) => "user_not_found",
        CommandDisposition::PasswordProfileRefused(_) => "password_profile_refused",
        CommandDisposition::UserAccessSelfTarget(_) => "user_access_self_target",
        CommandDisposition::LastEnabledUser => "last_enabled_user",
        CommandDisposition::NotLeader(_) => "not_leader",
        CommandDisposition::TransactionDetached { .. } => "transaction_detached",
        CommandDisposition::TransactionTakenOver { .. } => "transaction_taken_over",
        CommandDisposition::OutcomeUnknown(_) => "outcome_unknown",
        CommandDisposition::ExecutionReferenceConflict(_) => "execution_reference_conflict",
        CommandDisposition::ExecutionReferenceExpired => "execution_reference_expired",
        CommandDisposition::PreviewStale { .. } => "preview_stale",
    }
}

fn choice_value(value: &ChoiceValue) -> String {
    match value {
        ChoiceValue::DomainPace(value) => format!("pace:{value:?}"),
        ChoiceValue::PlacementPolicy(value) => format!("placement:{value:?}"),
        ChoiceValue::Domain(domain) => format!("domain:{}", domain.as_str()),
        ChoiceValue::Resource(resource) => format!("resource:{}", resource.as_str()),
        ChoiceValue::ResourceVersion(version) => format!("resource-version:{version}"),
        ChoiceValue::Model(node) => {
            format!("model:{}/{}", node.kind.as_str(), node.identifier.as_str())
        }
        ChoiceValue::Field(field) => format!("field:{}", field.as_str()),
    }
}

fn clock_line(clock: &DomainClockObservation) -> String {
    let generation = clock.generation;
    match &clock.state {
        DomainClockObservedState::Stopped => format!("CLOCK generation={generation} state=stopped"),
        DomainClockObservedState::Uninstalled => {
            format!("CLOCK generation={generation} state=uninstalled")
        }
        DomainClockObservedState::Unpaced => format!("CLOCK generation={generation} state=unpaced"),
        DomainClockObservedState::Paced(paced) => format!(
            "CLOCK generation={generation} state=paced period={} skew={} origin={} anchor={} \
             rate=f64:{:016x}",
            paced.period.as_nanos(),
            paced.skew.as_nanos(),
            paced.mapping.logical_start().unix_nanos(),
            paced.mapping.wall_started_at().unix_nanos(),
            paced.mapping.time_rate().get().to_bits()
        ),
    }
}

/// The schema's name for a schema enum value.
fn schema_name(name: Option<&'static str>) -> &'static str {
    name.assured("every value a corpus frame carries is declared by the schema")
}

fn producer_lines(id: u64, opened: &ProducerOpened, message: &str, lines: &mut Vec<String>) {
    let ClientProducerDescription {
        attachment,
        fields,
        generation,
        contract,
        policy,
        grant,
        admission,
    } = &opened.description;
    let window = match policy.window {
        AckWindow::Sequential => "sequential".to_string(),
        AckWindow::Parallel { max } => format!("parallel:{max}"),
    };
    lines.push(format!(
        "REPLY {id} INGESTOR_OPENED domain={} ingestor={} generation={generation} contract={} \
         attachment={} window={window} ack_timeout={} retry={}/{} granted={}/{} max_batch={}/{} \
         admission={} message={}",
        opened.domain.as_str(),
        opened.ingestor.as_str(),
        hex(contract.as_digest()),
        hex(&attachment.as_u128().to_be_bytes()),
        policy.ack_timeout.as_nanos(),
        policy.retry_backoff.as_nanos(),
        policy.retry_max_backoff.as_nanos(),
        grant.batches,
        grant.bytes,
        grant.max_batch_bytes,
        grant.max_batch_rows,
        schema_name(wire::ProducerAdmission::from(*admission).variant_name()),
        text(message)
    ));
    for field in fields {
        lines.push(field_line("FIELD", field));
    }
}

fn submission_line(id: u64, outcome: &SubmissionOutcome) -> String {
    let message = text(&outcome.message);
    match &outcome.outcome {
        ClientSubmissionOutcome::Completed => {
            format!("REPLY {id} SUBMISSION completed message={message}")
        }
        ClientSubmissionOutcome::NotAdmitted(refusal) => format!(
            "REPLY {id} SUBMISSION not_admitted refusal={} message={message}",
            schema_name(wire_refusal(*refusal).variant_name())
        ),
        ClientSubmissionOutcome::Rows(_) => unreachable!("the corpus decodes each row result part"),
        ClientSubmissionOutcome::OutcomeUnknown(cause) => format!(
            "REPLY {id} SUBMISSION unknown cause={} message={message}",
            schema_name(wire::OutcomeUncertainty::from(*cause).variant_name())
        ),
    }
}

/// A row schema: a FIELD line per field, then the branch and a KEY line per key field when the
/// relay is parametrized.
fn schema_lines(schema: &RowSchema, lines: &mut Vec<String>) {
    for field in &schema.fields {
        lines.push(field_line("FIELD", field));
    }
    if let Some(parametrization) = &schema.parametrization {
        lines.push(format!(
            "PARAMETRIZER {}",
            parametrization.parametrizer().as_str()
        ));
        for field in parametrization.fields() {
            lines.push(field_line("KEY", field));
        }
    }
}

/// One diagnostic and its span, or `none` when it names no position.
fn diagnostic_line(diagnostic: &Diagnostic) -> String {
    let span = match diagnostic.span {
        Some(span) => format!("{}..{}", span.start(), span.end()),
        None => "none".to_string(),
    };
    format!(
        "DIAGNOSTIC span={span} message={}",
        text(&diagnostic.message)
    )
}

fn render_server(message: &ServerMessage, lines: &mut Vec<String>) {
    match message {
        ServerMessage::Reply(reply) => {
            let id = reply.request_id.get();
            match &reply.body {
                ReplyBody::Command(outcome) => {
                    render_command(&format!("REPLY {id} COMMAND"), outcome, lines);
                }
                ReplyBody::WasmStateRecord(record) => {
                    render_wasm_state_record(id.get(), record, lines);
                }
                ReplyBody::DescribeRecord(record) => {
                    render_describe_record(id.get(), record, lines);
                }
                ReplyBody::Rejected(rejected) => {
                    let field = rejected.field.as_deref().unwrap_or("none");
                    lines.push(format!(
                        "REPLY {id} REJECTED {:?} field={field} message={}",
                        rejected.rejection,
                        text(&rejected.message)
                    ));
                }
                ReplyBody::Suggest(outcome) => {
                    lines.push(format!(
                        "REPLY {id} SUGGEST status={:?} continuation={}",
                        outcome.status,
                        outcome.continuation.as_deref().unwrap_or("none")
                    ));
                    for suggestion in &outcome.suggestions {
                        lines.push(format!(
                            "SUGGESTION kind={:?} value={} edit={}..{} replacement={}",
                            suggestion.kind,
                            text(&suggestion.value),
                            suggestion.edit.start,
                            suggestion.edit.end,
                            text(&suggestion.edit.replacement)
                        ));
                    }
                }
                ReplyBody::Choice(outcome) => {
                    lines.push(format!(
                        "REPLY {id} CHOICE status={:?} cursor={}",
                        outcome.status,
                        outcome.page_cursor.as_deref().unwrap_or("none")
                    ));
                    for choice in &outcome.choices {
                        lines.push(format!(
                            "CHOICE value={} label={} detail={} group={}",
                            choice_value(&choice.value),
                            text(&choice.presentation.label),
                            choice
                                .presentation
                                .detail
                                .as_deref()
                                .map(text)
                                .unwrap_or_else(|| "none".to_string()),
                            choice
                                .presentation
                                .group
                                .as_deref()
                                .map(text)
                                .unwrap_or_else(|| "none".to_string())
                        ));
                    }
                }
                ReplyBody::Subscribe(SubscribeOutcome {
                    disposition: SubscribeDisposition::Opened(opened),
                    ..
                }) => {
                    lines.push(format!(
                        "REPLY {id} SUBSCRIBED name={} generation={} domain={} relay={} type={:?}",
                        opened.subscription.name.as_str(),
                        opened.subscription.generation,
                        opened.domain.as_str(),
                        opened.relay.as_str(),
                        opened.subscription_type
                    ));
                    schema_lines(&opened.schema, lines);
                }
                ReplyBody::Subscribe(SubscribeOutcome {
                    disposition: SubscribeDisposition::Refused { refusal, recovery },
                    message,
                    diagnostics,
                }) => {
                    lines.push(format!(
                        "REPLY {id} SUBSCRIBE_REFUSED refusal={refusal:?} recovery={} message={}",
                        schema_name(wire::RefusalRecovery::from(*recovery).variant_name()),
                        text(message)
                    ));
                    for diagnostic in diagnostics {
                        lines.push(diagnostic_line(diagnostic));
                    }
                }
                ReplyBody::DomainClockAttach(outcome) => {
                    let message = text(&outcome.message);
                    match &outcome.disposition {
                        DomainClockAttachDisposition::Attached { domain, clock } => {
                            lines.push(format!(
                                "REPLY {id} DOMAIN_CLOCK_ATTACH attached domain={} \
                                 message={message}",
                                domain.as_str()
                            ));
                            lines.push(clock_line(clock));
                        }
                        DomainClockAttachDisposition::AlreadyAttached(domain) => {
                            lines.push(format!(
                                "REPLY {id} DOMAIN_CLOCK_ATTACH already_attached domain={} \
                                 message={message}",
                                domain.as_str()
                            ));
                        }
                        DomainClockAttachDisposition::DomainNotFound(domain) => {
                            lines.push(format!(
                                "REPLY {id} DOMAIN_CLOCK_ATTACH domain_not_found domain={} \
                                 message={message}",
                                domain.as_str()
                            ));
                        }
                        DomainClockAttachDisposition::Refused(refusal) => lines.push(format!(
                            "REPLY {id} DOMAIN_CLOCK_ATTACH refused refusal={refusal:?} \
                             message={message}"
                        )),
                    }
                }
                ReplyBody::DomainClockDetach(outcome) => {
                    let message = text(&outcome.message);
                    let (disposition, domain) = match &outcome.disposition {
                        DomainClockDetachDisposition::Detached(domain) => ("detached", domain),
                        DomainClockDetachDisposition::NotAttached(domain) => {
                            ("not_attached", domain)
                        }
                        DomainClockDetachDisposition::Failed => {
                            panic!("the corpus holds no failed detach")
                        }
                    };
                    lines.push(format!(
                        "REPLY {id} DOMAIN_CLOCK_DETACH {disposition} domain={} message={message}",
                        domain.as_str()
                    ));
                }
                ReplyBody::OpenIngestor(outcome) => match &outcome.disposition {
                    OpenIngestorDisposition::Opened(opened) => {
                        producer_lines(id.get(), opened, &outcome.message, lines);
                    }
                    OpenIngestorDisposition::Refused { refusal, recovery } => {
                        lines.push(format!(
                            "REPLY {id} INGESTOR_REFUSED refusal={} recovery={} message={}",
                            schema_name(wire::ProducerRefusal::from(*refusal).variant_name()),
                            schema_name(wire::RefusalRecovery::from(*recovery).variant_name()),
                            text(&outcome.message)
                        ));
                    }
                },
                ReplyBody::ProducerCredit(outcome) => match outcome.disposition {
                    ProducerCreditDisposition::Granted => lines.push(format!(
                        "REPLY {id} PRODUCER_CREDIT granted message={}",
                        text(&outcome.message)
                    )),
                    ProducerCreditDisposition::NotGranted(refusal) => lines.push(format!(
                        "REPLY {id} PRODUCER_CREDIT not_granted refusal={} message={}",
                        schema_name(wire::ProducerCreditRefusal::from(refusal).variant_name()),
                        text(&outcome.message)
                    )),
                },
                ReplyBody::Submission(outcome) => lines.push(submission_line(id.get(), outcome)),
                ReplyBody::SubmissionRowsPart(part) => {
                    lines.push(format!(
                        "REPLY {id} SUBMISSION_ROWS rows={} total={} offset={}",
                        part.row_count, part.total_results, part.offset
                    ));
                    for row in &part.incomplete {
                        let (cause, message, retry_after) = match &row.result {
                            ClientRowResult::Failed {
                                failure: ClientProcessingFailure::AckTimedOut,
                                message,
                            } => ("ack_timed_out", message.as_str(), None),
                            ClientRowResult::Failed {
                                failure: ClientProcessingFailure::Rejected,
                                message,
                            } => ("rejected", message.as_str(), None),
                            ClientRowResult::Interrupted => ("interrupted", "", None),
                            ClientRowResult::Throttled { retry_after } => {
                                ("throttled", "", Some(retry_after.nanoseconds()))
                            }
                            ClientRowResult::NotTaken => ("not_taken", "", None),
                        };
                        match retry_after {
                            Some(nanos) => lines.push(format!(
                                "ROW {} {cause} retry_after_nanos={nanos} message={}",
                                row.row,
                                text(message)
                            )),
                            None => lines.push(format!(
                                "ROW {} {cause} message={}",
                                row.row,
                                text(message)
                            )),
                        }
                    }
                }
                ReplyBody::CloseIngestor(outcome) => {
                    let disposition = match outcome.disposition {
                        CloseIngestorDisposition::Closed => "closed",
                        CloseIngestorDisposition::NotOpen => "not_open",
                    };
                    lines.push(format!(
                        "REPLY {id} INGESTOR_CLOSE {disposition} message={}",
                        text(&outcome.message)
                    ));
                }
                ReplyBody::OpenEmitter(outcome) => match &outcome.disposition {
                    OpenEmitterDisposition::Opened(opened) => {
                        let window = match opened.window {
                            AckWindow::Sequential => "sequential".to_string(),
                            AckWindow::Parallel { max } => format!("parallel:{}", max.get()),
                        };
                        lines.push(format!(
                            "REPLY {id} EMITTER_OPENED domain={} emitter={} generation={} \
                             contract={} window={window} ack_timeout={} retry={}/{} granted={}/{} \
                             max_batch={}/{} message={}",
                            opened.domain.as_str(),
                            opened.emitter.as_str(),
                            opened.generation,
                            opened.contract,
                            opened.ack_timeout.as_nanos(),
                            opened.retry_backoff.as_nanos(),
                            opened.retry_max_backoff.as_nanos(),
                            opened.granted.batches,
                            opened.granted.bytes,
                            opened.max_batch_bytes,
                            opened.max_batch_rows,
                            text(&outcome.message)
                        ));
                        for field in &opened.fields {
                            lines.push(field_line("FIELD", field));
                        }
                    }
                    OpenEmitterDisposition::Refused { refusal, recovery } => {
                        lines.push(format!(
                            "REPLY {id} EMITTER_REFUSED refusal={} recovery={} message={}",
                            schema_name(wire::EmitterOpenRefusal::from(*refusal).variant_name()),
                            schema_name(wire::RefusalRecovery::from(*recovery).variant_name()),
                            text(&outcome.message)
                        ));
                    }
                },
                ReplyBody::ReadEmitterBatch(outcome) => match &outcome.disposition {
                    ReadEmitterDisposition::Batch(batch) => lines.push(format!(
                        "REPLY {id} EMITTER_BATCH identity={} reference={} source={} branch={} \
                         body={} members={} now={}",
                        hex(batch.identity.as_bytes()),
                        hex(batch.reference.as_bytes()),
                        batch.source_relay.as_str(),
                        batch
                            .branch_fingerprint
                            .as_ref()
                            .map(|branch| hex(branch))
                            .unwrap_or_else(|| "none".to_string()),
                        hex(&batch.batch),
                        batch.members,
                        batch.execution_now.unix_nanos(),
                    )),
                    ReadEmitterDisposition::Ended => lines.push(format!(
                        "REPLY {id} EMITTER_ENDED message={}",
                        text(&outcome.message)
                    )),
                },
                ReplyBody::SettleEmitterBatch(outcome) => lines.push(format!(
                    "REPLY {id} EMITTER_SETTLED disposition={} message={}",
                    schema_name(wire::EmitterSettlement::from(outcome.disposition).variant_name()),
                    text(&outcome.message)
                )),
                ReplyBody::CloseEmitter(outcome) => lines.push(format!(
                    "REPLY {id} EMITTER_CLOSE disposition={} message={}",
                    schema_name(
                        wire::EmitterCloseDisposition::from(outcome.disposition).variant_name()
                    ),
                    text(&outcome.message)
                )),
                other => panic!("the corpus holds no {other:?} reply"),
            }
        }
        ServerMessage::Event(ServerEvent::SessionOpened(opened)) => {
            let limits = opened.limits;
            let pacing = opened.pacing;
            let web_console = pacing.web_console();
            let command_retry_validity = match pacing.command_retry_validity() {
                Some(validity) => validity.as_nanos().to_string(),
                None => "absent".to_string(),
            };
            lines.push(format!(
                "EVENT SESSION_OPENED frame={} transfer={} depth={} entries={} string={} \
                 credential_revision={} snapshot_interval_nanos={} \
                 command_retry_validity_nanos={} web_console_request_timeout_nanos={} \
                 web_console_connect_timeout_nanos={} web_console_retry_backoff_nanos={} \
                 web_console_retry_max_backoff_nanos={} web_console_restoration_backoff_nanos={} \
                 web_console_restore_frame_capacity={}",
                limits.frame_bytes(),
                limits.transfer_bytes(),
                limits.nesting_depth(),
                limits.collection_entries(),
                limits.string_bytes(),
                opened.credential_revision.revision(),
                pacing.snapshot_interval().as_nanos(),
                command_retry_validity,
                web_console.request_timeout().as_nanos(),
                web_console.connect_timeout().as_nanos(),
                web_console.retry_backoff().as_nanos(),
                web_console.retry_max_backoff().as_nanos(),
                web_console.restoration_backoff().as_nanos(),
                web_console.restore_frame_capacity(),
            ));
        }
        ServerMessage::Event(ServerEvent::SessionEnding(ending)) => {
            assert_eq!(
                ending.reason,
                crate::SessionEndReason::AuthenticationRevoked
            );
            lines.push("EVENT SESSION_ENDING reason=AuthenticationRevoked".to_string());
        }
        ServerMessage::Event(ServerEvent::SubscriptionRows(rows)) => {
            let handle = rows.subscription();
            lines.push(format!(
                "EVENT ROWS name={} generation={}",
                handle.name.as_str(),
                handle.generation
            ));
            let schema = row_schema();
            let batch = rows.batch();
            batch
                .conform(&schema)
                .assured("the corpus batch conforms to the corpus schema");
            let key = match (batch.branch_key(), &schema.parametrization) {
                (Some(key), Some(parametrization)) => cells(key, parametrization.fields()),
                _ => String::new(),
            };
            for row in batch.rows() {
                lines.push(format!("ROW [{key}] {}", cells(row, &schema.fields)));
            }
        }
        ServerMessage::Event(ServerEvent::SubscriptionEnded(ended)) => {
            lines.push(format!(
                "EVENT ENDED name={} generation={} reason={:?} message={}",
                ended.subscription.name.as_str(),
                ended.subscription.generation,
                ended.reason,
                text(&ended.message)
            ));
        }
        ServerMessage::Event(ServerEvent::DomainClockObserved(observed)) => {
            lines.push(format!(
                "EVENT DOMAIN_CLOCK domain={}",
                observed.domain.as_str()
            ));
            lines.push(clock_line(&observed.clock));
        }
        ServerMessage::Event(ServerEvent::DomainClockTicked(ticked)) => {
            lines.push(format!(
                "EVENT DOMAIN_CLOCK_TICK domain={} generation={} id={} boundary={} \
                 authority_utc={} serving_logical={}",
                ticked.domain.as_str(),
                ticked.tick.generation,
                ticked.tick.tick_id,
                ticked.tick.logical_boundary.unix_nanos(),
                ticked.tick.authority_utc.unix_nanos(),
                ticked.tick.serving_logical.unix_nanos(),
            ));
        }
        ServerMessage::Event(ServerEvent::DomainClockAttachmentEnded(ended)) => {
            lines.push(format!(
                "EVENT DOMAIN_CLOCK_ENDED domain={} reason={:?}",
                ended.domain.as_str(),
                ended.reason
            ));
        }
        ServerMessage::Event(ServerEvent::RefusedOpenAvailable(available)) => {
            lines.push(format!(
                "EVENT REFUSED_OPEN_AVAILABLE kind={} request={}",
                schema_name(wire::RefusedOpenKind::from(available.kind).variant_name()),
                available.request_id
            ));
        }
        ServerMessage::Event(ServerEvent::LeaderWriteReady) => {
            lines.push("EVENT LEADER_WRITE_READY".to_string());
        }
        ServerMessage::Event(ServerEvent::ProducerAdmissionChanged(changed)) => {
            lines.push(format!(
                "EVENT PRODUCER_ADMISSION producer={} admission={}",
                changed.producer,
                schema_name(wire::ProducerAdmission::from(changed.admission).variant_name())
            ));
        }
        ServerMessage::Event(ServerEvent::Notice(notice)) => {
            let error = match &notice.error {
                Some(error) => format!(
                    " error={} node={}/{}",
                    schema_name(wire::ErrorClass::from(error.class).variant_name()),
                    schema_name(wire::ModelKind::from(error.node.kind).variant_name()),
                    error.node.identifier.as_str()
                ),
                None => String::new(),
            };
            lines.push(format!(
                "EVENT NOTICE level={} kind={} message={}{error}",
                schema_name(wire::NoticeLevel::from(notice.level).variant_name()),
                schema_name(wire::NoticeKind::from(notice.kind).variant_name()),
                text(&notice.message)
            ));
        }
        ServerMessage::Event(ServerEvent::ProducerEnded(ended)) => {
            lines.push(format!(
                "EVENT PRODUCER_ENDED producer={} reason={} message={}",
                ended.producer,
                schema_name(wire::ProducerEndReason::from(ended.reason).variant_name()),
                text(&ended.message)
            ));
        }
        ServerMessage::Progress(progress) => {
            let id = progress.request_id.get();
            match &progress.waiting {
                None => lines.push(format!("REPLY {id} PROGRESS")),
                Some(waiting) => {
                    let operation = match &waiting.id {
                        Some(operation) => operation.as_str(),
                        None => "none",
                    };
                    lines.push(format!(
                        "REPLY {id} PROGRESS WAITING id={operation} kind={} since={}",
                        schema_name(wire::WaitingOperationKind::from(waiting.kind).variant_name()),
                        waiting.since.unix_nanos()
                    ));
                }
            }
        }
        other => panic!("the corpus holds no {other:?} message"),
    }
}

fn render_client(message: &ClientMessage, lines: &mut Vec<String>) {
    render_client_request(message, lines);
    if let Some(progress) = message.progress {
        lines.push(format!(
            "REQUEST {} PROGRESS_INTERVAL ms={}",
            message.request_id.get(),
            progress.get().as_millis()
        ));
    }
}

fn render_client_request(message: &ClientMessage, lines: &mut Vec<String>) {
    let id = message.request_id.get();
    match &message.request {
        ClientRequest::Command(command) => {
            let domain = match &command.domain {
                Some(domain) => domain.as_str(),
                None => "none",
            };
            let position = match command.expected_transaction_position {
                Some(position) => position.accepted_operations().to_string(),
                None => "none".to_string(),
            };
            let preview = match &command.expected_preview {
                Some(preview) => format!(
                    "{}/{}/{}",
                    preview.transaction_id,
                    preview.position.accepted_operations(),
                    hex(preview.planning_basis.fingerprint())
                ),
                None => "none".to_string(),
            };
            lines.push(format!(
                "REQUEST {id} COMMAND query={} domain={domain} reference={} \
                 expected_position={position} expected_preview={preview}",
                text(&command.query),
                command.execution_reference.as_str()
            ));
        }
        ClientRequest::Subscribe(subscribe) => {
            lines.push(format!(
                "REQUEST {id} SUBSCRIBE domain={} statement={} type={:?}",
                subscribe.domain.as_str(),
                text(&subscribe.statement),
                subscribe.subscription_type
            ));
            if let Some(schema) = &subscribe.expected_schema {
                lines.push("EXPECTED_SCHEMA".to_string());
                schema_lines(schema, lines);
            }
        }
        ClientRequest::Suggest(suggest) => lines.push(format!(
            "REQUEST {id} SUGGEST input={} cursor={} domain={} page_size={} continuation={}",
            text(suggest.input()),
            suggest.cursor(),
            suggest
                .domain()
                .map(|domain| domain.as_str())
                .unwrap_or("none"),
            suggest.page_size(),
            suggest.continuation().unwrap_or("none")
        )),
        ClientRequest::Choice(choice) => {
            let dependencies = choice
                .dependencies()
                .iter()
                .map(|selection| choice_value(&selection.value))
                .collect::<Vec<_>>()
                .join(",");
            lines.push(format!(
                "REQUEST {id} CHOICE target={:?} dependencies=[{dependencies}] search={} \
                 page_size={} cursor={}",
                choice.target(),
                text(choice.search()),
                choice.page_size(),
                choice.page_cursor().unwrap_or("none")
            ));
        }
        ClientRequest::Cancel(cancel) => {
            lines.push(format!(
                "REQUEST {id} CANCEL target={}",
                cancel.target.get()
            ));
        }
        ClientRequest::AttachDomainClock(attach) => lines.push(format!(
            "REQUEST {id} ATTACH_DOMAIN_CLOCK domain={}",
            attach.domain.as_str()
        )),
        ClientRequest::DetachDomainClock(detach) => lines.push(format!(
            "REQUEST {id} DETACH_DOMAIN_CLOCK domain={}",
            detach.domain.as_str()
        )),
        ClientRequest::OpenIngestor(open) => {
            lines.push(format!(
                "REQUEST {id} OPEN_INGESTOR domain={} ingestor={} batches={} bytes={}",
                open.domain.as_str(),
                open.ingestor.as_str(),
                open.limits.batches,
                open.limits.bytes
            ));
            for field in &open.expected_fields {
                lines.push(field_line("FIELD", field));
            }
        }
        ClientRequest::ProducerCredit(credit) => lines.push(format!(
            "REQUEST {id} PRODUCER_CREDIT producer={} bytes={}",
            credit.producer,
            credit.bytes.get()
        )),
        ClientRequest::SubmitBatch(submit) => lines.push(format!(
            "REQUEST {id} SUBMIT_BATCH producer={} credit={} batch={}",
            submit.producer,
            submit.credit,
            hex(&submit.batch)
        )),
        ClientRequest::CloseIngestor(close) => lines.push(format!(
            "REQUEST {id} CLOSE_INGESTOR producer={}",
            close.producer
        )),
        ClientRequest::OpenEmitter(open) => {
            lines.push(format!(
                "REQUEST {id} OPEN_EMITTER domain={} emitter={} batches={} bytes={}",
                open.domain.as_str(),
                open.emitter.as_str(),
                open.limits.batches,
                open.limits.bytes
            ));
            for field in &open.expected_fields {
                lines.push(field_line("FIELD", field));
            }
        }
        ClientRequest::ReadEmitterBatch(read) => lines.push(format!(
            "REQUEST {id} READ_EMITTER_BATCH consumer={}",
            read.consumer
        )),
        ClientRequest::SettleEmitterBatch(settle) => lines.push(format!(
            "REQUEST {id} SETTLE_EMITTER_BATCH consumer={} reference={} decision={}",
            settle.consumer,
            hex(settle.reference.as_bytes()),
            match &settle.decision {
                crate::EmitterBatchDecision::Ack => "ack".to_string(),
                crate::EmitterBatchDecision::Retry => "retry".to_string(),
                crate::EmitterBatchDecision::Reject(reason) => format!("reject:{}", text(reason)),
            }
        )),
        ClientRequest::CloseEmitter(close) => lines.push(format!(
            "REQUEST {id} CLOSE_EMITTER consumer={}",
            close.consumer
        )),
        other => panic!("the corpus holds no {other:?} request"),
    }
}

/// The lines of one command outcome, the first of them after `head`.
fn render_command(head: &str, outcome: &CommandOutcome, lines: &mut Vec<String>) {
    lines.push(format!(
        "{head} {} reference={} origin={:?} message={}",
        disposition(&outcome.disposition),
        outcome.execution_reference.as_str(),
        outcome.origin,
        text(&outcome.message)
    ));
    for diagnostic in &outcome.diagnostics {
        lines.push(diagnostic_line(diagnostic));
    }
    match &outcome.disposition {
        CommandDisposition::UserNotFound(name) => lines.push(format!("USER_NOT_FOUND name={name}")),
        CommandDisposition::PasswordProfileRefused(reason) => {
            lines.push(format!("PASSWORD_PROFILE_REFUSED reason={reason:?}"));
        }
        CommandDisposition::UserAccessSelfTarget(name) => {
            lines.push(format!("USER_ACCESS_SELF_TARGET name={name}"));
        }
        CommandDisposition::LastEnabledUser => {
            lines.push("LAST_ENABLED_USER".to_string());
        }
        CommandDisposition::NotLeader(LeaderRedirect {
            leader: Some(leader),
        }) => {
            let uri = |uri: &Option<url::Url>| match uri {
                Some(uri) => uri.as_str().to_string(),
                None => "none".to_string(),
            };
            lines.push(format!(
                "LEADER node={} grpc={} console={}",
                leader.node.as_str(),
                uri(&leader.grpc_uri),
                uri(&leader.web_console_uri)
            ));
        }
        CommandDisposition::NotLeader(LeaderRedirect { leader: None }) => {
            lines.push("LEADER none".to_string());
        }
        CommandDisposition::OutcomeUnknown(cause) => {
            lines.push(format!("UNKNOWN cause={cause:?}"));
        }
        _ => {}
    }
    if let Some(archive) = &outcome.backup {
        let users = match archive.users {
            Some(users) => users.to_string(),
            None => "none".to_string(),
        };
        lines.push(format!(
            "BACKUP total_bytes={} digest={} captured_at={} retained_until={} resources={:?} \
             users={users}",
            archive.total_bytes,
            hex(archive.digest.as_bytes()),
            archive.captured_at.unix_nanos(),
            archive.retained_until.unix_nanos(),
            archive.resources
        ));
        for domain in &archive.domains {
            lines.push(format!(
                "BACKUP_DOMAIN domain={} revision={} sections={} section_bytes={}",
                domain.domain.as_str(),
                domain.revision,
                domain.sections,
                domain.section_bytes
            ));
        }
    }
    if let Some(report) = &outcome.restore {
        render_restore_report(report, lines);
    }
    if let Some(report) = &outcome.drop_report {
        render_drop_report(report, lines);
    }
    if let Some(report) = &outcome.stop_report {
        render_stop_report(report, lines);
    }
    if let Some(report) = &outcome.state_change {
        render_state_change(report, lines);
    }
    if let Some(warnings) = &outcome.memory_warnings {
        render_memory_warnings(warnings, lines);
    }
    if let Some(memory) = &outcome.domain_memory {
        domain_memory::render_domain_memory(memory, lines);
    }
    if let Some(status) = &outcome.cluster_status {
        render_cluster_status(status, lines);
    }
    if let Some(report) = &outcome.sync_report {
        sync_report::render_sync_report(report, lines);
    }
    if let Some(state) = &outcome.state {
        render_state_inspection(state, lines);
    }
    if let Some(labels) = &outcome.entity_labels {
        render_entity_labels(labels, lines);
    }
    if let Some(user_inspection) = &outcome.user_inspection {
        render_user_inspection(user_inspection, lines);
    }
    if let Some(inspection) = &outcome.node_inspection {
        for row in &inspection.nodes {
            render_inspected_node(row, lines);
        }
    }
}

/// The lines of one node of an inspection.
fn render_inspected_node(row: &nervix_models::NodeInspectionRow, lines: &mut Vec<String>) {
    lines.push(format!(
        "NODE name={} live={} voter={} cordoned={} terminating={}",
        row.name, row.live, row.voter, row.cordoned, row.terminating
    ));
    if let Some(loss) = &row.lost {
        lines.push(format!(
            "NODE_LOSS incarnation={} since={} term={}",
            loss.incarnation,
            loss.since.unix_nanos(),
            loss.term
        ));
    }
    match &row.memory {
        Some(nervix_models::InspectedNodeMemory::Reported(reading)) => {
            render_node_memory(reading, lines);
        }
        Some(nervix_models::InspectedNodeMemory::Unavailable { reason }) => {
            lines.push(format!("NODE_MEMORY unavailable={}", text(reason)));
        }
        None => {}
    }
    let Some(record) = &row.record else {
        lines.push("NODE_RECORD none".to_string());
        return;
    };
    let number = |value: Option<std::num::NonZeroU64>| {
        value.map_or_else(|| "none".to_string(), |value| value.to_string())
    };
    lines.push(format!(
        "NODE_RECORD revision={} incarnation={} cpu_count={} memory_limit={} host_memory={} \
         architecture={}",
        record.revision,
        record.incarnation,
        number(record.cpu_count),
        number(record.memory_limit),
        number(record.host_memory),
        text(record.properties.architecture.as_str())
    ));
    for device in record.properties.gpus.devices() {
        render_node_gpu(device, lines);
    }
    for (key, value) in record.tags.iter() {
        lines.push(format!(
            "NODE_TAG key={} value={}",
            text(key.as_str()),
            text(value.as_str())
        ));
    }
}

fn render_node_memory(reading: &nervix_models::NodeMemoryReading, lines: &mut Vec<String>) {
    let missing = |reason| schema_name(wire::NodeUnmeasuredReason::from(reason).variant_name());
    let bytes = |figure| match figure {
        nervix_models::Measured::Value(bytes) => format!("{bytes}"),
        nervix_models::Measured::Unmeasured(reason) => missing(reason).to_string(),
    };
    lines.push(format!(
        "NODE_MEMORY incarnation={} observed_at={} data_limit={} available_ram={}",
        reading.incarnation,
        reading.observed_at.unix_nanos(),
        reading.data_limit_bytes,
        bytes(reading.available_ram_bytes)
    ));
    lines.push(format!(
        "NODE_HELD_MEMORY total={}",
        reading.held.total_bytes
    ));
    for line in &reading.held.lines {
        lines.push(format!(
            "NODE_HELD_LINE holder={} bytes={}",
            schema_name(wire::NodeHeldMemoryHolder::from(line.holder).variant_name()),
            line.bytes
        ));
    }
    let groups = match &reading.control_groups {
        nervix_models::Measured::Value(groups) => groups,
        nervix_models::Measured::Unmeasured(reason) => {
            lines.push(format!("NODE_CONTROL_GROUPS {}", missing(*reason)));
            return;
        }
    };
    lines.push(format!("NODE_CONTROL_GROUPS {}", groups.len()));
    for memory in groups {
        lines.push(format!(
            "NODE_CONTROL_GROUP hierarchy={} path={} limit={} used={} file_cache={}",
            schema_name(
                wire::NodeControlGroupHierarchy::from(memory.group.hierarchy).variant_name()
            ),
            text(&memory.group.path),
            bytes(memory.limit_bytes),
            bytes(memory.used_bytes),
            bytes(memory.file_cache_bytes)
        ));
    }
}

fn render_node_gpu(device: &nervix_models::GpuDevice, lines: &mut Vec<String>) {
    /// What the driver reported, or the schema's name of the reason it reported nothing.
    fn detected<T>(
        value: &nervix_models::Detected<T>,
        render: impl FnOnce(&T) -> String,
    ) -> String {
        match value {
            nervix_models::Detected::Value(value) => render(value),
            nervix_models::Detected::Undetected(reason) => {
                schema_name(wire::NodeUndetectedReason::from(*reason).variant_name()).to_string()
            }
        }
    }
    let uuid = detected(&device.uuid, |uuid| text(&uuid.to_string()));
    match &device.memory {
        nervix_models::GpuMemory::Dedicated { bytes } => lines.push(format!(
            "NODE_GPU uuid={uuid} dedicated={}",
            detected(bytes, ToString::to_string)
        )),
        nervix_models::GpuMemory::Partitioned { bytes, partitions } => {
            lines.push(format!(
                "NODE_GPU uuid={uuid} partitioned={} partitions={}",
                detected(bytes, ToString::to_string),
                detected(partitions, |partitions| partitions
                    .as_slice()
                    .len()
                    .to_string())
            ));
            let nervix_models::Detected::Value(partitions) = partitions else {
                return;
            };
            for partition in partitions.as_slice() {
                lines.push(format!(
                    "NODE_GPU_PARTITION uuid={} instance={} memory={}",
                    detected(&partition.uuid, |uuid| text(&uuid.to_string())),
                    detected(&partition.instance, ToString::to_string),
                    detected(&partition.memory_bytes, ToString::to_string)
                ));
            }
        }
        nervix_models::GpuMemory::HostRam => {
            lines.push(format!("NODE_GPU uuid={uuid} host_ram"));
        }
    }
}

fn render_restore_report(report: &RestoreReport, lines: &mut Vec<String>) {
    let users = match &report.users {
        Some(users) => format!(
            "created:{},skipped:{},replaced:{}",
            users.created, users.skipped, users.replaced
        ),
        None => "none".to_string(),
    };
    lines.push(format!(
        "RESTORE mode={:?} total_bytes={} digest={} captured_at={} users={users}",
        report.mode,
        report.archive.total_bytes,
        hex(report.archive.digest.as_bytes()),
        report.captured_at.unix_nanos()
    ));
    for domain in &report.domains {
        let planned = match &domain.planned_models {
            Some(_) => "present",
            None => "none",
        };
        lines.push(format!(
            "RESTORE_DOMAIN source={} domain={} resource_versions={} models={} \
             planned_models={planned}",
            domain.source.as_str(),
            domain.domain.as_str(),
            domain.resource_versions,
            domain.models
        ));
        if let Some(warnings) = &domain.applied_memory_warnings {
            render_memory_warnings(warnings, lines);
        }
    }
    for step in &report.steps {
        let (kind, domain) = match &step.step {
            RestoreStep::Users => ("Users", "none"),
            RestoreStep::CreateDomain(domain) => ("CreateDomain", domain.as_str()),
            RestoreStep::ImportResources(domain) => ("ImportResources", domain.as_str()),
            RestoreStep::ApplyModels(domain) => ("ApplyModels", domain.as_str()),
        };
        lines.push(format!(
            "RESTORE_STEP kind={kind} domain={domain} outcome={:?}",
            step.outcome
        ));
    }
}

fn render_cluster_status(status: &ClusterStatus, lines: &mut Vec<String>) {
    let loaded = match status.graphs.loaded_revision {
        Some(revision) => revision.to_string(),
        None => "none".to_string(),
    };
    lines.push(format!(
        "CLUSTER_STATUS node={} loaded_revision={loaded}",
        status.node
    ));
    if let Some(refused) = &status.graphs.refused {
        lines.push(format!(
            "REFUSED_GRAPHS revision={} domain={} reason={}",
            refused.revision,
            refused.domain,
            text(&refused.reason)
        ));
    }
    for entry in &status.under_replicated_units {
        lines.push(format!(
            "UNDER_REPLICATED domain={} entity={:?}/{} placement={} replicas={} \
             requested_replicas={}",
            entry.domain,
            entry.node.kind,
            entry.node.identifier,
            state_placement(entry.unit),
            entry.replicas,
            entry.requested_replicas,
        ));
    }
}

fn render_drop_report(report: &DropReport, lines: &mut Vec<String>) {
    let mut unreported = report
        .unreported
        .iter()
        .map(|node| node.as_str())
        .collect::<Vec<_>>()
        .join(",");
    if unreported.is_empty() {
        unreported = "none".to_string();
    }
    lines.push(format!("DROP unreported={unreported}"));
    for (entity, discarded) in &report.entities {
        lines.push(format!(
            "DROPPED entity={:?}/{}",
            entity.kind, entity.identifier
        ));
        for (kind, items) in discarded {
            lines.push(format!("DISCARDED kind={kind:?} items={items}"));
        }
    }
}

fn render_stop_report(report: &StopReport, lines: &mut Vec<String>) {
    let ending = match &report.ending {
        StopEnding::Completed => "completed".to_string(),
        StopEnding::Enforced {
            by: StopRequestId::Operator(reference),
        } => format!("enforced by=operator:{reference}"),
        StopEnding::Enforced {
            by: StopRequestId::Licensing,
        } => "enforced by=licensing".to_string(),
    };
    lines.push(format!(
        "STOP domain={} ending={ending}",
        report.domain.as_str()
    ));
    for (node, teardown) in &report.teardown.nodes {
        let cuts = match teardown {
            NodeStopReport::Reported { cuts } => cuts,
            NodeStopReport::Unreported => {
                lines.push(format!("STOP_NODE name={node} cuts=unreported"));
                continue;
            }
        };
        let cuts = cuts.list();
        lines.push(format!("STOP_NODE name={node} cuts={}", cuts.len()));
        for cut in cuts {
            lines.push(format!(
                "STOP_CUT entity={:?}/{} kind={:?} items={}",
                cut.entity.kind, cut.entity.identifier, cut.kind, cut.items
            ));
        }
    }
}

fn render_state_change(report: &StateChangeReport, lines: &mut Vec<String>) {
    lines.push(format!(
        "STATE_CHANGE entity={:?}/{} table={} operation={:?}",
        report.target.kind,
        report.target.identifier,
        report.table.name(),
        report.operation
    ));
    for change in &report.partitions {
        let outcome = match change.outcome {
            PartitionChangeOutcome::Applied => "applied".to_string(),
            PartitionChangeOutcome::Cancelled(cause) => format!("cancelled cause={cause:?}"),
            PartitionChangeOutcome::Failed(failure) => format!("failed failure={failure:?}"),
        };
        lines.push(format!(
            "STATE_CHANGE_UNIT placement={} branches_examined={} branches_changed={} \
             rows_changed={} rows_in_flight={} outcome={outcome}",
            state_placement(change.unit),
            change.counts.branches_examined,
            change.counts.branches_changed,
            change.counts.rows_changed,
            change.counts.rows_in_flight
        ));
    }
    for failed in report.failed_branches.shown() {
        let branch = match &failed.branch {
            Some(branch) => hex(branch.fingerprint()),
            None => "unparametrized".to_string(),
        };
        lines.push(format!(
            "STATE_CHANGE_FAILED placement={} branch={branch} failure={:?}",
            state_placement(failed.unit),
            failed.failure
        ));
    }
    lines.push(format!(
        "STATE_CHANGE_NOT_SHOWN branches={}",
        report.failed_branches.not_shown()
    ));
}

/// What a change is planned to need that its servers lack, and what is not known yet.
fn render_memory_warnings(warnings: &MemoryWarnings, lines: &mut Vec<String>) {
    for shortfall in &warnings.shortfalls {
        let bound = match &shortfall.room.bound {
            MemoryRoomBound::Data => "data".to_string(),
            MemoryRoomBound::AvailableRam => "available_ram".to_string(),
            MemoryRoomBound::ControlGroup(group) => control_group(group),
        };
        lines.push(format!(
            "MEMORY_SHORT server={} room={} bound={bound}",
            shortfall.server, shortfall.room.bytes
        ));
        for missing in &shortfall.room.missing {
            let figure = match &missing.figure {
                MemoryFigure::AvailableRam => "available_ram".to_string(),
                MemoryFigure::ControlGroups => "control_groups".to_string(),
                MemoryFigure::ControlGroupLimit(group) => format!("Limit:{}", control_group(group)),
                MemoryFigure::ControlGroupUsage(group) => format!("Usage:{}", control_group(group)),
                MemoryFigure::ControlGroupFileCache(group) => {
                    format!("FileCache:{}", control_group(group))
                }
            };
            lines.push(format!(
                "MEMORY_ROOM_MISSING figure={figure} reason={}",
                schema_name(wire::NodeUnmeasuredReason::from(missing.reason).variant_name())
            ));
        }
        for node in &shortfall.nodes {
            let elsewhere = match &node.elsewhere {
                Some(server) => server.as_str(),
                None => "none",
            };
            lines.push(format!(
                "MEMORY_SHORT_NODE entity={:?}/{} units={} {} basis={:?} elsewhere={elsewhere}",
                node.node.kind,
                node.node.identifier,
                node.units,
                planned_memory(node.planned),
                node.basis
            ));
        }
    }
    for awaiting in &warnings.awaiting {
        lines.push(format!(
            "MEMORY_AWAITING entity={:?}/{} {} basis={:?}",
            awaiting.node.kind,
            awaiting.node.identifier,
            planned_memory(awaiting.planned),
            awaiting.basis
        ));
    }
    for crowded in &warnings.crowded {
        lines.push(crowded_parametrizer(crowded));
    }
}

fn crowded_parametrizer(crowded: &CrowdedParametrizer) -> String {
    format!(
        "MEMORY_CROWDED parametrizer={} partitions={} max_branches={}",
        crowded.parametrizer, crowded.partitions, crowded.max_branches
    )
}

fn planned_memory(planned: PlannedMemory) -> String {
    format!(
        "planned={} at_least={}",
        planned.known_bytes(),
        planned.is_partial()
    )
}

fn control_group(group: &ControlGroup) -> String {
    format!(
        "{}:{}",
        schema_name(wire::NodeControlGroupHierarchy::from(group.hierarchy).variant_name()),
        text(&group.path)
    )
}

fn render_upload(message: &UploadMessage, lines: &mut Vec<String>) {
    match message {
        UploadMessage::Start(start) => lines.push(format!(
            "UPLOAD_START request={} domain={} resource={} identity={} total_bytes={}",
            start.request_id,
            start.domain,
            start.resource,
            start.upload_identity,
            start.total_bytes,
        )),
        UploadMessage::Chunk(chunk) => {
            lines.push(format!("UPLOAD_CHUNK bytes={}", hex(chunk.bytes())))
        }
    }
}

fn render_upload_reply(reply: &UploadReply, lines: &mut Vec<String>) {
    let request = match reply.request_id {
        Some(request) => request.to_string(),
        None => "none".to_string(),
    };
    let disposition = match &reply.disposition {
        UploadDisposition::Installed {
            upload_identity,
            version,
            origin,
        } => format!("INSTALLED identity={upload_identity} version={version} origin={origin:?}"),
        UploadDisposition::Failed {
            upload_identity,
            failure,
            assigned_version,
        } => {
            let identity = match upload_identity {
                Some(identity) => identity.as_str(),
                None => "none",
            };
            let version = match assigned_version {
                Some(version) => version.to_string(),
                None => "none".to_string(),
            };
            format!("FAILED identity={identity} failure={failure:?} version={version}")
        }
        UploadDisposition::NotLeader(LeaderRedirect {
            leader: Some(leader),
        }) => {
            let uri = |uri: &Option<url::Url>| match uri {
                Some(uri) => uri.as_str().to_string(),
                None => "none".to_string(),
            };
            format!(
                "NOT_LEADER leader={} grpc={} console={}",
                leader.node,
                uri(&leader.grpc_uri),
                uri(&leader.web_console_uri)
            )
        }
        UploadDisposition::NotLeader(LeaderRedirect { leader: None }) => {
            "NOT_LEADER leader=none".to_string()
        }
    };
    lines.push(format!(
        "UPLOAD_REPLY {request} {disposition} message={}",
        text(&reply.message)
    ));
    for diagnostic in &reply.diagnostics {
        let span = match diagnostic.span {
            Some(span) => format!("{}..{}", span.start(), span.end()),
            None => "none".to_string(),
        };
        lines.push(format!(
            "DIAGNOSTIC span={span} message={}",
            text(&diagnostic.message)
        ));
    }
}

fn render_restore(message: &RestoreMessage, lines: &mut Vec<String>) {
    match message {
        RestoreMessage::Start(start) => lines.push(format!(
            "RESTORE_START request={} reference={} statement={} total_bytes={} digest={}",
            start.request_id.get(),
            start.execution_reference.as_str(),
            text(&start.statement),
            start.archive.total_bytes,
            hex(start.archive.digest.as_bytes())
        )),
        RestoreMessage::Chunk(chunk) => {
            lines.push(format!("RESTORE_CHUNK bytes={}", hex(chunk.bytes())));
        }
    }
}

fn render_restore_reply(reply: &RestoreReply, lines: &mut Vec<String>) {
    let request = match reply.request_id {
        Some(request) => request.get().to_string(),
        None => "none".to_string(),
    };
    match &reply.disposition {
        RestoreDisposition::Outcome(outcome) => {
            render_command(&format!("RESTORE_REPLY {request} COMMAND"), outcome, lines);
        }
        RestoreDisposition::UploadFailed { failure, message } => lines.push(format!(
            "RESTORE_REPLY {request} FAILED failure={failure:?} message={}",
            text(message)
        )),
    }
}

fn render_download_request(request: &BackupDownloadRequest, lines: &mut Vec<String>) {
    lines.push(format!(
        "REQUEST DOWNLOAD_BACKUP reference={}",
        request.execution_reference.as_str()
    ));
}

fn render_download(message: &BackupDownloadMessage, lines: &mut Vec<String>) {
    match message {
        BackupDownloadMessage::Start(start) => lines.push(format!(
            "DOWNLOAD START total_bytes={} digest={}",
            start.total_bytes,
            hex(start.digest.as_bytes())
        )),
        BackupDownloadMessage::Chunk(chunk) => {
            lines.push(format!("DOWNLOAD CHUNK bytes={}", hex(chunk.bytes())));
        }
        BackupDownloadMessage::Complete => lines.push("DOWNLOAD COMPLETE".to_string()),
        BackupDownloadMessage::Failed(failed) => lines.push(format!(
            "DOWNLOAD FAILED failure={:?} message={}",
            failed.failure,
            text(&failed.message)
        )),
        BackupDownloadMessage::NotLeader(LeaderRedirect {
            leader: Some(leader),
        }) => lines.push(format!("DOWNLOAD LEADER {}", endpoints_text(leader))),
        BackupDownloadMessage::NotLeader(LeaderRedirect { leader: None }) => {
            lines.push("DOWNLOAD LEADER none".to_string());
        }
        BackupDownloadMessage::Holder(holder) => {
            lines.push(format!("DOWNLOAD HOLDER {}", endpoints_text(holder)));
        }
    }
}

/// A node and the endpoints it advertises, as a download redirect or holder answer names them.
fn endpoints_text(endpoints: &NodeEndpoints) -> String {
    let uri = |uri: &Option<url::Url>| match uri {
        Some(uri) => uri.as_str().to_string(),
        None => "none".to_string(),
    };
    format!(
        "node={} grpc={} console={}",
        endpoints.node.as_str(),
        uri(&endpoints.grpc_uri),
        uri(&endpoints.web_console_uri)
    )
}

/// The report of the frames as they are checked in.
fn report_of(frames: &[(&'static str, Bytes)]) -> String {
    let mut lines = Vec::new();
    for (file, bytes) in frames {
        lines.push(format!("FRAME {file}"));
        if file.ends_with(".nxum") {
            let frame = VerifiedFrame::<UploadFrame>::verify(bytes.clone(), &limits())
                .assured("a corpus upload frame verifies");
            let message = UploadMessage::decode(&frame).assured("a corpus upload frame decodes");
            render_upload(&message, &mut lines);
        } else if file.ends_with(".nxur") {
            let frame = VerifiedFrame::<UploadReplyFrame>::verify(bytes.clone(), &limits())
                .assured("a corpus upload reply verifies");
            let reply = UploadReply::decode(&frame).assured("a corpus upload reply decodes");
            render_upload_reply(&reply, &mut lines);
        } else if file.ends_with(".nxbq") {
            let frame =
                VerifiedFrame::<BackupDownloadRequestFrame>::verify(bytes.clone(), &limits())
                    .assured("a corpus download request verifies");
            let request =
                BackupDownloadRequest::decode(&frame).assured("a corpus download request decodes");
            render_download_request(&request, &mut lines);
        } else if file.ends_with(".nxbd") {
            let frame = VerifiedFrame::<BackupDownloadFrame>::verify(bytes.clone(), &limits())
                .assured("a corpus download frame verifies");
            let message =
                BackupDownloadMessage::decode(&frame).assured("a corpus download frame decodes");
            render_download(&message, &mut lines);
        } else if file.ends_with(".nxrm") {
            let frame = VerifiedFrame::<RestoreFrame>::verify(bytes.clone(), &limits())
                .assured("a corpus restore frame verifies");
            let message = RestoreMessage::decode(&frame).assured("a corpus restore frame decodes");
            render_restore(&message, &mut lines);
        } else if file.ends_with(".nxrr") {
            let frame = VerifiedFrame::<RestoreReplyFrame>::verify(bytes.clone(), &limits())
                .assured("a corpus restore reply verifies");
            let reply = RestoreReply::decode(&frame).assured("a corpus restore reply decodes");
            render_restore_reply(&reply, &mut lines);
        } else if file.ends_with(".nxcm") {
            let frame = VerifiedFrame::<ClientFrame>::verify(bytes.clone(), &limits())
                .assured("a corpus client frame verifies");
            let message = ClientMessage::decode(&frame).assured("a corpus client frame decodes");
            render_client(&message, &mut lines);
        } else {
            let frame = VerifiedFrame::<ServerFrame>::verify(bytes.clone(), &limits())
                .assured("a corpus server frame verifies");
            let message = ServerMessage::decode(&frame).assured("a corpus server frame decodes");
            render_server(&message, &mut lines);
        }
    }
    let mut report = lines.join("\n");
    report.push('\n');
    report
}

#[test]
fn the_checked_in_corpus_is_what_the_encoder_writes_and_reads() {
    let directory = corpus_directory();
    let written = corpus_frames();
    if std::env::var_os(UPDATE_ENV).is_some() {
        fs::create_dir_all(&directory).assured("the corpus directory can be created");
        for (file, bytes) in &written {
            fs::write(directory.join(file), bytes).assured("a corpus frame can be written");
        }
        fs::write(directory.join(REPORT), report_of(&written))
            .assured("the corpus report can be written");
    }
    let mut checked_in = Vec::new();
    for (file, bytes) in &written {
        let stored = fs::read(directory.join(file)).unwrap_or_else(|error| {
            panic!("corpus frame {file} is missing ({error}); run `just update-client-wire-corpus`")
        });
        assert_eq!(
            stored.as_slice(),
            bytes.as_ref(),
            "corpus frame {file} is not what the encoder writes; run `just \
             update-client-wire-corpus` and review the report"
        );
        checked_in.push((*file, Bytes::from(stored)));
    }
    let mut files: Vec<String> = fs::read_dir(&directory)
        .assured("the corpus directory is readable")
        .map(|entry| {
            entry
                .assured("a corpus directory entry is readable")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|file| file != REPORT)
        .collect();
    files.sort();
    let expected: Vec<&str> = written.iter().map(|(file, _)| *file).collect();
    assert_eq!(
        files, expected,
        "the corpus holds exactly the frames this test writes"
    );
    let report = fs::read_to_string(directory.join(REPORT)).assured("the corpus report exists");
    assert_eq!(report_of(&checked_in), report);
}

fn render_state_inspection(state: &crate::StateInspection, lines: &mut Vec<String>) {
    match &state.entity {
        crate::StateInspectionEntity::DomainNode(entity) => lines.push(format!(
            "STATE domain={} kind={:?} name={}",
            entity.domain,
            entity.kind(),
            entity.identifier()
        )),
        crate::StateInspectionEntity::ClusterLicense => {
            lines.push("STATE scope=cluster_license kind=LICENSE".to_string())
        }
        crate::StateInspectionEntity::ClusterOperations => {
            lines.push("STATE scope=cluster_operations kind=OPERATIONS".to_string())
        }
    }
    match &state.result {
        crate::StateInspectionResult::Rejected(refusal) => {
            match &refusal.detail {
                Some(detail) => {
                    lines.push(format!("STATE_REFUSED {:?} {detail}", refusal.reason));
                }
                None => lines.push(format!("STATE_REFUSED {:?}", refusal.reason)),
            }
            return;
        }
        crate::StateInspectionResult::Table(table) => {
            lines.push(format!(
                "STATE_TABLE table={} rows={} continuation={}",
                table.table,
                table.rows,
                table.continuation.as_deref().unwrap_or("none")
            ));
            for column in &table.columns {
                lines.push(field_line(
                    &format!("COLUMN {:?}", column.scope),
                    &column.field,
                ));
            }
            let fields: Vec<SchemaField> = table
                .columns
                .iter()
                .map(|column| column.field.clone())
                .collect();
            for frame in &table.frames {
                for row in frame.batch().rows() {
                    lines.push(format!("ROW [] {}", cells(row, &fields)));
                }
            }
            return;
        }
        crate::StateInspectionResult::Page(_) => {}
    }
    let crate::StateInspectionResult::Page(page) = &state.result else {
        unreachable!()
    };
    lines.push(format!(
        "STATE_PAGE branches={} rows={} bytes={} units={} continuation={}",
        page.counts.branches,
        page.counts.rows,
        page.counts.bytes,
        page.unit_count,
        page.continuation.as_deref().unwrap_or("none")
    ));
    for unit in &page.units {
        render_state_unit_header(unit, lines);
        for section in &unit.sections {
            lines.push(format!(
                "STATE_SECTION name={} omitted={} watermarks={}",
                section.name,
                section.omitted_rows,
                section
                    .watermarks
                    .map(|watermarks| format!("{},{}", watermarks.low, watermarks.high))
                    .unwrap_or_else(|| "none".to_string())
            ));
            schema_lines(&section.schema, lines);
            for frame in &section.frames {
                let batch = frame.batch();
                let key = match (batch.branch_key(), &section.schema.parametrization) {
                    (Some(key), Some(parametrization)) => cells(key, parametrization.fields()),
                    _ => String::new(),
                };
                for row in batch.rows() {
                    lines.push(format!(
                        "ROW [{key}] {}",
                        cells(row, &section.schema.fields)
                    ));
                }
            }
        }
    }
}

fn render_entity_labels(value: &nervix_models::EntityLabelsInspection, lines: &mut Vec<String>) {
    let entity = value.entity();
    let policy = value.policy();
    lines.push(format!(
        "ENTITY_LABELS domain={} kind={} name={} policy={} limits={}/{}/{}/{}",
        entity.domain().map_or("none", |domain| domain.as_str()),
        entity
            .keyword_phrase()
            .replace(' ', "")
            .to_ascii_lowercase(),
        entity.name(),
        policy.revision,
        policy.limits.count,
        policy.limits.key_bytes,
        policy.limits.value_bytes,
        policy.limits.bytes
    ));
    match value.view() {
        nervix_models::EntityLabelView::Committed { revision } => {
            lines.push(format!("LABEL_VIEW committed revision={revision}"))
        }
        nervix_models::EntityLabelView::Staged { preview } => lines.push(format!(
            "LABEL_VIEW staged transaction={} position={} basis={}",
            text(&preview.transaction_id),
            preview.position.accepted_operations(),
            hex(preview.planning_basis.fingerprint())
        )),
    }
    for (key, value) in value.labels().iter() {
        lines.push(format!(
            "LABEL key={} value={}",
            text(key.as_str()),
            text(value)
        ));
    }
}

fn render_user_inspection(value: &nervix_models::UserInspection, lines: &mut Vec<String>) {
    match value {
        nervix_models::UserInspection::Directory(page) => {
            lines.push(format!(
                "USER_DIRECTORY revision={} next_after={}",
                page.revision(),
                page.next_after().map_or("none", |name| name.as_str())
            ));
            for entry in page.users() {
                lines.push(format!(
                    "USER_ENTRY name={} status={}",
                    entry.name.as_str(),
                    schema_name(wire::UserAccessStatus::from(entry.status).variant_name())
                ));
            }
        }
        nervix_models::UserInspection::CurrentUser(current) => {
            lines.push(format!(
                "USER_CURRENT current_user={}",
                current.current_user.as_str()
            ));
        }
        nervix_models::UserInspection::Description(description) => {
            let policy = description.policy();
            lines.push(format!(
                "USER_DESCRIPTION name={} status={} revision={} policy={} limits={}/{}/{}/{}",
                description.name().as_str(),
                schema_name(wire::UserAccessStatus::from(description.status()).variant_name()),
                description.revision(),
                policy.revision,
                policy.limits.count,
                policy.limits.key_bytes,
                policy.limits.value_bytes,
                policy.limits.bytes
            ));
            for (key, value) in description.labels().iter() {
                lines.push(format!(
                    "USER_LABEL key={} value={}",
                    text(key.as_str()),
                    text(value)
                ));
            }
        }
        nervix_models::UserInspection::CreateDeclaration(created) => {
            let policy = created.policy();
            lines.push(format!(
                "USER_CREATE_DECLARATION name={} status={} revision={} policy={} \
                 limits={}/{}/{}/{} declaration={}",
                created.name().as_str(),
                schema_name(wire::UserAccessStatus::from(created.status()).variant_name()),
                created.revision(),
                policy.revision,
                policy.limits.count,
                policy.limits.key_bytes,
                policy.limits.value_bytes,
                policy.limits.bytes,
                text(created.declaration())
            ));
            for (key, value) in created.labels().iter() {
                lines.push(format!(
                    "USER_LABEL key={} value={}",
                    text(key.as_str()),
                    text(value)
                ));
            }
        }
        nervix_models::UserInspection::Refused(refused) => {
            let detail = match &refused.detail {
                Some(detail) => text(detail),
                None => "none".to_string(),
            };
            lines.push(format!(
                "USER_REFUSED reason={} detail={detail}",
                schema_name(wire::UserInspectionRefusal::from(refused.reason).variant_name())
            ));
        }
    }
}

fn state_placement(unit: nervix_models::Unit) -> String {
    match unit.kind() {
        nervix_models::UnitKind::Single => "single".to_string(),
        nervix_models::UnitKind::Partition(index) => format!("partition:{index}"),
        nervix_models::UnitKind::Instance(index) => format!("instance:{index}"),
    }
}

fn render_state_unit_header(unit: &crate::StateInspectionUnit, lines: &mut Vec<String>) {
    let placement = state_placement(unit.unit);
    lines.push(format!("STATE_PLACEMENT {placement}"));
    lines.push(format!(
        "STATE_UNIT owner={} replicas={} node={} incarnation={} fingerprint={} generation={} \
         revision={} stage={:?} branches={} rows={} bytes={}",
        unit.owner,
        unit.replicas
            .iter()
            .map(|name| name.as_str())
            .collect::<Vec<_>>()
            .join(","),
        unit.origin.node.node_id(),
        unit.origin.node.incarnation(),
        hex(&unit.origin.fingerprint),
        unit.origin.generation,
        unit.origin.revision,
        unit.origin.stage,
        unit.counts.branches,
        unit.counts.rows,
        unit.counts.bytes
    ));
}

fn render_wasm_state_record(id: u64, record: &crate::WasmStateRecord, lines: &mut Vec<String>) {
    use crate::WasmStateRecord;

    match record {
        WasmStateRecord::Started {
            entity,
            binding,
            unit_count,
            statement,
            format,
        } => {
            lines.push(format!(
                "REPLY {id} WASM_STATE_STARTED statement={statement} format={format:?} \
                 units={unit_count}"
            ));
            lines.push(format!(
                "STATE domain={} kind={:?} name={}",
                entity.domain,
                entity.kind(),
                entity.identifier()
            ));
            lines.push(format!(
                "STATE_WASM_BINDING resource={} version={} file={}",
                binding.resource, binding.version, binding.file
            ));
        }
        WasmStateRecord::Unit(unit) => {
            lines.push(format!("REPLY {id} WASM_STATE_UNIT"));
            render_state_unit_header(unit, lines);
            render_wasm_unit_state(
                unit.wasm
                    .as_ref()
                    .assured("a streamed unit carries WASM facts"),
                lines,
            );
        }
        WasmStateRecord::Branch {
            unit,
            entry,
            continuation,
        } => {
            lines.push(format!(
                "REPLY {id} WASM_STATE_BRANCH placement={} continuation={continuation}",
                state_placement(*unit)
            ));
            render_wasm_branch(entry, lines);
        }
        WasmStateRecord::Completed {
            counts,
            continuation,
        } => {
            lines.push(format!(
                "REPLY {id} WASM_STATE_COMPLETED branches={} rows={} bytes={} continuation={}",
                counts.branches,
                counts.rows,
                counts.bytes,
                continuation.as_deref().unwrap_or("none")
            ));
        }
    }
}

/// One part of a streamed `DESCRIBE`: its kind under the request it answers, the typed facts it
/// carries, then each line a reader prints for it. The request's terminal outcome is rendered as
/// every command outcome is, so a reader that took a part for the answer prints another report.
fn render_describe_record(id: u64, record: &crate::DescribeRecord, lines: &mut Vec<String>) {
    use crate::{DescribeRecord, DescribeUnitResult};

    match record {
        DescribeRecord::Started {
            entity,
            statement,
            unit_count,
            lines: shown,
        } => {
            lines.push(format!(
                "REPLY {id} DESCRIBE_STARTED statement={statement} units={unit_count}"
            ));
            lines.push(format!(
                "STATE domain={} kind={:?} name={}",
                entity.domain,
                entity.kind(),
                entity.identifier()
            ));
            describe_lines(shown, lines);
        }
        DescribeRecord::Unit {
            unit,
            owner,
            result,
            lines: shown,
        } => {
            lines.push(format!(
                "REPLY {id} DESCRIBE_UNIT placement={} owner={}",
                state_placement(*unit),
                optional_text(owner.as_ref().map(|owner| owner.as_str()))
            ));
            match result {
                DescribeUnitResult::Counts(counts) => lines.push(format!(
                    "DESCRIBE_COUNTS branches={} rows={} bytes={} resident_memory={}",
                    counts.branches,
                    counts.rows,
                    counts.bytes,
                    match counts.resident_memory {
                        Some(memory) => format!(
                            "private:{},shared_input:{}",
                            memory.private_bytes, memory.shared_input_bytes
                        ),
                        None => "none".to_string(),
                    }
                )),
                DescribeUnitResult::Inferencer(summary) => {
                    lines.push(format!(
                        "DESCRIBE_INFERENCER branches={} state_bytes={} sessions={} \
                         session_bytes={} run_bytes={} published_revision={} persisted_revision={}",
                        summary.branches,
                        summary.state_bytes,
                        summary.sessions,
                        summary.session_bytes,
                        summary.run_bytes,
                        optional_text(summary.published_revision),
                        optional_text(summary.persisted_revision)
                    ));
                    for replica in &summary.replicas {
                        lines.push(format!(
                            "DESCRIBE_REPLICA node={} replicated_revision={}",
                            replica.node.as_str(),
                            optional_text(replica.replicated_revision)
                        ));
                    }
                }
                DescribeUnitResult::Refused(reason) => {
                    lines.push(format!("DESCRIBE_REFUSED reason={reason:?}"));
                }
            }
            describe_lines(shown, lines);
        }
        DescribeRecord::Metrics { lines: shown } => {
            lines.push(format!("REPLY {id} DESCRIBE_METRICS"));
            describe_lines(shown, lines);
        }
        DescribeRecord::Details { lines: shown } => {
            lines.push(format!("REPLY {id} DESCRIBE_DETAILS"));
            describe_lines(shown, lines);
        }
        DescribeRecord::ParametrizerOwner {
            owner,
            units,
            lines: shown,
        } => {
            lines.push(format!(
                "REPLY {id} DESCRIBE_PARAMETRIZER_OWNER owner={}",
                optional_text(owner.as_ref().map(|owner| owner.as_str()))
            ));
            for report in units {
                let result = match &report.result {
                    Ok(counts) => format!(
                        "held={} claiming={} waiting={} claimed={}",
                        counts.held, counts.claiming, counts.waiting, counts.claimed
                    ),
                    Err(reason) => format!("refused={reason:?}"),
                };
                lines.push(format!(
                    "DESCRIBE_PARAMETRIZER_UNIT kind={:?} name={} placement={} {result}",
                    report.unit.node.kind,
                    report.unit.node.identifier,
                    state_placement(report.unit.unit)
                ));
            }
            describe_lines(shown, lines);
        }
        DescribeRecord::ParametrizerTotals {
            result,
            lines: shown,
        } => {
            let totals = match result {
                Ok(totals) => format!("pending={} claimed={}", totals.pending, totals.claimed),
                Err(reason) => format!("refused={reason:?}"),
            };
            lines.push(format!("REPLY {id} DESCRIBE_PARAMETRIZER_TOTALS {totals}"));
            describe_lines(shown, lines);
        }
    }
}

/// The lines a reader prints for one part of a `DESCRIBE`, as UTF-8 bytes.
fn describe_lines(shown: &[String], lines: &mut Vec<String>) {
    lines.extend(
        shown
            .iter()
            .map(|line| format!("DESCRIBE_LINE {}", text(line))),
    );
}

fn render_wasm_unit_state(state: &nervix_models::WasmUnitStateInspection, lines: &mut Vec<String>) {
    let counts = &state.checkpoints;
    lines.push(format!(
        "STATE_WASM_UNIT default_generation={} entries={} total={} empty={} awaiting_storage={} \
         awaiting_replicas={} failed={} published={} persisted={} replicas={} attempted={} \
         recovered={} recovery_failed={}",
        state.default_generation,
        state.entries,
        counts.total,
        counts.empty,
        counts.awaiting_storage,
        counts.awaiting_replicas,
        counts.failed,
        optional_text(state.progress.published_revision),
        optional_text(state.progress.persisted_revision),
        wasm_replicas(&state.progress.replicas),
        state.recoveries.attempted,
        state.recoveries.recovered,
        state.recoveries.failed
    ));
    if let Some(reset) = &state.reset {
        let scope = match reset.reset.scope() {
            nervix_models::WasmStateResetScope::Unparametrized => "unparametrized".to_string(),
            nervix_models::WasmStateResetScope::Branch(branch) => format!("branch:{branch}"),
            nervix_models::WasmStateResetScope::AllBranches => "all_branches".to_string(),
        };
        lines.push(format!(
            "STATE_WASM_RESET request={} scope={scope} phase={:?} reason={:?} generation={} \
             readiness={:?}",
            reset.reset.request().as_str(),
            reset.reset.phase(),
            reset.reset.reason(),
            reset.generation(),
            reset.readiness
        ));
    }
}

/// The replicas of a unit or of a branch's newest save, each with the revision it reported.
fn wasm_replicas(replicas: &[nervix_models::WasmReplicaProgress]) -> String {
    replicas
        .iter()
        .map(|replica| {
            format!(
                "{}:{}",
                replica.node.as_str(),
                optional_text(replica.replicated_revision)
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn render_wasm_branch(entry: &nervix_models::WasmBranchStateInspection, lines: &mut Vec<String>) {
    let branch = match &entry.branch {
        Some(branch) => branch.to_string(),
        None => "unparametrized".to_string(),
    };
    if let Some(checkpoint) = &entry.checkpoint {
        lines.push(format!(
            "STATE_WASM_CHECKPOINT branch={branch} generation={} published={} persisted={} \
             replicas={} latest_save_failed={}",
            checkpoint.generation,
            optional_text(checkpoint.published_revision),
            optional_text(checkpoint.persisted_revision),
            wasm_replicas(&checkpoint.replicas),
            checkpoint.latest_save_failed
        ));
    }
    if let Some(recovery) = &entry.recovery {
        lines.push(format!(
            "STATE_WASM_RECOVERY branch={branch} generation={} rejection={:?} request={} \
             outcome={:?}",
            recovery.generation,
            recovery.rejection,
            recovery.request.as_str(),
            recovery.outcome
        ));
    }
    if let Some(description) = &entry.description {
        render_wasm_description(&branch, description, lines);
    }
}

/// A guest-state description: its restored generation and revision, then either its sections,
/// each with its fields, or the stage and diagnostic of its failed render.
fn render_wasm_description(
    branch: &str,
    description: &nervix_models::WasmGuestStateDescription,
    lines: &mut Vec<String>,
) {
    let restored = format!(
        "STATE_WASM_DESCRIPTION branch={branch} generation={} revision={}",
        description.generation,
        optional_text(description.revision)
    );
    match &description.render {
        nervix_models::WasmGuestStateRender::Described { sections } => {
            lines.push(format!(
                "{restored} outcome=described sections={}",
                sections.len()
            ));
            for section in sections {
                lines.push(format!(
                    "STATE_WASM_SECTION branch={branch} name={} rows={} fields={}",
                    section.name.as_str(),
                    section.rows,
                    section.fields.len()
                ));
                for field in &section.fields {
                    let row_field = SchemaField {
                        name: field.name.clone(),
                        ty: field.ty.clone(),
                        optional: field.optional,
                        sensitive: true,
                    };
                    lines.push(field_line("STATE_WASM_FIELD", &row_field));
                }
            }
        }
        nervix_models::WasmGuestStateRender::Failed { stage, diagnostic } => {
            lines.push(format!(
                "{restored} outcome=failed stage={stage:?} diagnostic={}",
                text(diagnostic)
            ));
        }
    }
}

fn optional_text(value: Option<impl std::fmt::Display>) -> String {
    match value {
        Some(value) => value.to_string(),
        None => "none".to_string(),
    }
}

//! Loading a hash map lookup from its resource file.
//!
//! Layer: data plane.
//! - **Owns.** Reading a lookup's resource file through its codec into the lookup's record batch
//!   and key index, and naming where in the file each entry came from.
//! - **Depends on.** The resource store's content paths, the shared payload decoding and the
//!   compiled codec.
//! - **Must not know.** Plexus parsing, registry validation, placement, or the graph nodes that
//!   call the lookup.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;

use super::*;

pub(in crate::runtime) type LookupRuntimeResult<T> = Result<T, Report<LookupRuntimeError>>;

#[derive(Debug, Error)]
pub(in crate::runtime) enum LookupRuntimeError {
    #[error("resource store is not attached")]
    ResourceStoreUnavailable,
    #[error(
        "failed to resolve path '{path}' in resource '{resource}' for lookup '{lookup}' in domain \
         '{domain}'"
    )]
    ResolveContentPath {
        domain: DomainName,
        lookup: LookupName,
        resource: ResourceName,
        path: String,
    },
    #[error("failed to open lookup file '{path}' for lookup '{lookup}' in domain '{domain}'")]
    OpenFile {
        domain: DomainName,
        lookup: LookupName,
        path: PathBuf,
    },
    #[error("failed to read lookup file '{path}' for lookup '{lookup}'")]
    ReadFile { lookup: LookupName, path: PathBuf },
    #[error("failed to decode lookup '{lookup}' line {line}")]
    DecodeLine { lookup: LookupName, line: usize },
    #[error("the node's bounded execution did not unfold lookup '{lookup}' line {line}")]
    UnfoldLine { lookup: LookupName, line: usize },
    #[error("failed to build lookup '{lookup}' record batch")]
    BuildBatch { lookup: LookupName },
    #[error("failed to read lookup '{lookup}' key field '{key}' at line {line}")]
    ReadKey {
        lookup: LookupName,
        line: usize,
        key: FieldName,
    },
    #[error("lookup '{lookup}' line {line} is missing key field '{key}'")]
    MissingKey {
        lookup: LookupName,
        line: usize,
        key: FieldName,
    },
}

impl Runtime {
    pub(in crate::runtime) async fn load_lookup_runtime(
        &self,
        lookup: LookupResourcePlan,
        codec: Arc<CompiledCodec>,
    ) -> LookupRuntimeResult<LookupRuntime> {
        let domain = &lookup.resource.domain;
        let Some(resource_store) = self.inner.resource_store.load_full() else {
            return Err(Report::new(LookupRuntimeError::ResourceStoreUnavailable));
        };
        let path = resource_store
            .resolve_content_path(&lookup.resource, &lookup.path)
            .change_context(LookupRuntimeError::ResolveContentPath {
                domain: domain.clone(),
                lookup: lookup.name.clone(),
                resource: lookup.resource.identifier.clone(),
                path: lookup.path.clone(),
            })?;
        let file = tokio::fs::File::open(&path).await.map_err(|source| {
            Report::new(LookupRuntimeError::OpenFile {
                domain: domain.clone(),
                lookup: lookup.name.clone(),
                path: path.clone(),
            })
            .attach_printable(source.to_string())
        })?;
        let mut lines = tokio::io::BufReader::new(file).lines();
        let schema = codec.schema();
        // The whole file is one batch, so it is decoded into one set of Arrow columns rather than
        // one batch per line. Blank lines are skipped and a JAQ-backed codec may unfold one line
        // into any number of rows, so each row remembers the line it came from for the diagnostics
        // below.
        let mut builder = schema.batch_builder(0);
        let mut decoder = JsonDecoder::default();
        let mut row_lines = Vec::new();
        let mut line_number = 0usize;
        while let Some(line) = lines.next_line().await.map_err(|source| {
            Report::new(LookupRuntimeError::ReadFile {
                lookup: lookup.name.clone(),
                path: path.clone(),
            })
            .attach_printable(source.to_string())
        })? {
            nervix_primitives::task::consume_budget().await;
            line_number += 1;
            if line.trim().is_empty() {
                continue;
            }
            let decoded = decode_whole_payload(
                self.executor(),
                &codec,
                line.as_bytes(),
                &mut decoder,
                &mut builder,
            )
            .await;
            let messages = match decoded {
                Ok(messages) => messages,
                Err(PayloadDecodeFailure::Codec(report)) => {
                    return Err(report.change_context(LookupRuntimeError::DecodeLine {
                        lookup: lookup.name.clone(),
                        line: line_number,
                    }));
                }
                Err(PayloadDecodeFailure::NotAdmitted(report)) => {
                    return Err(report.change_context(LookupRuntimeError::UnfoldLine {
                        lookup: lookup.name.clone(),
                        line: line_number,
                    }));
                }
            };
            row_lines.extend(std::iter::repeat_n(line_number, messages));
        }

        let batch = builder
            .finish()
            .change_context(LookupRuntimeError::BuildBatch {
                lookup: lookup.name.clone(),
            })?;
        let mut entries = HashMap::new();
        for (row, line_number) in row_lines.into_iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let Some(value) = batch.value(row, lookup.key_field.as_str()).change_context(
                LookupRuntimeError::ReadKey {
                    lookup: lookup.name.clone(),
                    line: line_number,
                    key: lookup.key_field.clone(),
                },
            )?
            else {
                return Err(Report::new(LookupRuntimeError::MissingKey {
                    lookup: lookup.name.clone(),
                    line: line_number,
                    key: lookup.key_field.clone(),
                }));
            };
            entries.insert(value.to_key_fragment(), row);
        }

        let dispatcher = self.inner.remote_dispatcher.load();
        let physical_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let metrics = self.inner.metrics.resolve_global_node_message_metrics(
            domain,
            ModelKind::Lookup,
            &ModelName::from(&lookup.name),
            physical_node_id,
            "received",
        );
        Ok(LookupRuntime {
            plan: lookup,
            schema,
            batch: Arc::new(batch),
            entries: Arc::new(entries),
            metrics,
        })
    }
}

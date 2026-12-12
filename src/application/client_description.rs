//! Inspection of a configured connector client.
//!
//! Layer: edges.
//! - **Owns.** Rendering a client's public configuration and its node-local request use.
//! - **Depends on.** The registry, the runtime's request-place observation and client vocabulary.
//! - **Must not know.** Connector drivers or how the runtime admits requests.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns session configured-client inspection")
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::{ClientConfigBlock, DescribeClient, DomainName, ModelKind, ModelName};

use super::{
    command_result::CommandResult,
    model_mutation::{command_error, command_ok},
    session_service::SessionServiceImpl,
};
use crate::registry::RegistryError;

impl SessionServiceImpl {
    pub(in crate::application) fn describe_client(
        &self,
        domain: &DomainName,
        describe: DescribeClient,
    ) -> CommandResult {
        let model = match self.inner.registry.get_of_kind(
            domain,
            ModelKind::Client,
            ModelName::from(&describe.name),
        ) {
            Ok(Some(model)) => model,
            Ok(None) => {
                return command_error(format!("client '{}' not found", describe.name.as_str()));
            }
            Err(error) => return command_error(format!("{error:#}")),
        };
        // Client is a shared Model kind, so its connector-specific variant is selected here.
        let Some(client) = model.configured_client() else {
            let error = Report::new(RegistryError::StoredModelKindMismatch {
                domain: domain.as_str().to_string(),
                identifier: describe.name.as_str().to_string(),
                expected_kind: ModelKind::Client.as_str(),
                stored_kind: model.kind().as_str(),
            });
            return command_error(format!("{error:#}"));
        };
        let schema = client
            .connector
            .client()
            .assured("every configured client has a connector declaration")
            .config;
        let mut lines = vec![
            format!("client: {}", client.name.as_str()),
            format!("connector: {}", client.connector.keyword()),
        ];
        if let Some(maximum) = model.client_max_requests() {
            lines.push(format!("max requests: {maximum}"));
            let (running, waiting) = match self
                .inner
                .runtime
                .client_request_places(domain, client.name)
            {
                Some(used) => (used.running, used.waiting),
                None => (0, 0),
            };
            lines.push(format!("requests in use on this node: {running}"));
            lines.push(format!("requests waiting on this node: {waiting}"));
        }
        for block in ClientConfigBlock::ALL {
            let written = client.config.block(block);
            let entries = written.unwrap_or_default();
            let effective = schema.effective_block_entries(block, entries);
            if written.is_none() && effective.is_empty() {
                continue;
            }
            let authored: BTreeSet<_> = entries.iter().map(|entry| entry.key.as_str()).collect();
            let inspected: BTreeMap<_, _> = schema
                .inspection_entries(&effective)
                .into_iter()
                .map(|entry| (entry.key, entry.value))
                .collect();
            lines.push(format!("{}:", block.keyword().to_ascii_lowercase()));
            for (key, value) in inspected {
                let origin = if authored.contains(key.as_str()) {
                    ""
                } else {
                    " (default)"
                };
                lines.push(format!("{key}: {value}{origin}"));
            }
        }
        super::describe_output::append_entity_label_lines(&mut lines, model.labels());
        command_ok(lines.join("\n"))
    }
}

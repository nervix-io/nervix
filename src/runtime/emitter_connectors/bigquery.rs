//! BigQuery table emitter composition from its typed start plan.
//!
//! Layer: data plane.
//! - **Owns.** Converting the decided BigQuery table plan to its connector's plan, over the
//!   projected Arrow schema of its mapped columns, and leasing the sign-in the emitters of one
//!   client share, for a client that names a service account.
//! - **Depends on.** The composition path, the connector and the decided start plan.
//! - **Must not know.** Models, placement, buffering, flush cadence or retry scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{EmitterHost, EmitterStartResult, WithoutPool};
use nervix_connector_bigquery::{BigQuerySignIn, BigQueryTableEmitter, BigQueryTableEmitterConfig};

use super::{
    super::*,
    composition::{EmitterComposition, EmitterUnit, MappedEmitter, MappedRowWrites},
};

const _: () = assert!(matches!(
    BigQueryTableEmitter::KIND,
    nervix_models::EmitterEntityKind::BigQuery(nervix_models::BigQueryEmitterEntity::Table)
));

impl MappedEmitter for BigQueryTableEmitterPlan {
    fn mapping(&self) -> &MappedValuesPlan {
        &self.mapping
    }
}

impl EmitterComposition for BigQueryTableEmitterPlan {
    type Connector = BigQueryTableEmitter;
    type Input = MappedRowWrites;

    /// Every emitter waits for its client's request places. The emitters of a client that names a
    /// service account also share the one sign-in that keeps its token current on this node.
    async fn host(&self, unit: &EmitterUnit<'_>) -> EmitterRuntimeResult<EmitterHost> {
        let host = unit
            .context
            .emitter_host_with_client_places(&self.client.name, Some(self.max_requests))
            .await?;
        if !BigQuerySignIn::serves(&self.client.config.entries) {
            return Ok(host);
        }
        unit.context.interactions.register_sign_in();
        unit.leasing::<BigQuerySignIn>(host, &self.client, WithoutPool)
            .await
    }

    fn connector_plan(
        &self,
        _unit: &EmitterUnit<'_>,
        input: &MappedRowWrites,
    ) -> EmitterStartResult<BigQueryTableEmitterConfig> {
        Ok(self.connector_config(input.projection.value_schema()))
    }
}

impl BigQueryTableEmitterPlan {
    /// The plan the connector opens with: the client's entries in their order, the table, the
    /// mapped Arrow schema, and the `BATCH` limits every append keeps to.
    pub(super) fn connector_config(
        &self,
        mapped_schema: nervix_primitives::sync::StdArc<arrow_schema::Schema>,
    ) -> BigQueryTableEmitterConfig {
        BigQueryTableEmitterConfig {
            config: self.client.config.entries.clone(),
            table: self.table.clone(),
            target_columns: self.mapping.columns.clone(),
            mapped_schema,
            batch: self.batch,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::task::Poll;

    use futures::FutureExt as _;
    use nervix_connector::HostServiceError;
    use nervix_models::{BatchMessageLimit, EmitterBatchPolicy};
    use nonzero_ext::nonzero;

    use super::*;
    use crate::runtime::{
        emitter_connectors::tests::{client, mapping, plan},
        shared_clients::ObservedClient,
        test_fixtures::{emitter_context, emitter_context_on, input_schema, runtime_with_dns},
    };

    const COMMON: [(&str, &str); 6] = [
        ("endpoint", "https://bigquery.googleapis.com"),
        ("project", "nervix-test"),
        ("dataset", "lab"),
        ("connect_timeout_ms", "5000"),
        ("write_endpoint", "https://bigquerystorage.googleapis.com"),
        ("timeout_ms", "30000"),
    ];

    /// The handle the host gives an emitter whose client has one request place and signs in with
    /// the setting `sign_in`.
    async fn handle(context: &EmitterConnectorContext, sign_in: (&str, &str)) -> EmitterHost {
        let mut entries = COMMON.to_vec();
        entries.push(sign_in);
        let table = BigQueryTableEmitterPlan {
            max_requests: nonzero!(1u32),
            client: client(&entries),
            table: nervix_models::BigQueryTableName::parse("Readings")
                .assured("the fixture table is a valid name"),
            mapping: mapping("input.value"),
            batch: EmitterBatchPolicy {
                max_messages: BatchMessageLimit::try_from(10u32)
                    .assured("ten messages are a valid limit"),
                max_size: "1MiB".parse().assured("one mebibyte is a valid size"),
            },
        };
        let start = plan(EmitterConnectorPlan::BigQuery(BigQueryEmitterPlan::Table(
            table.clone(),
        )));
        let schema = input_schema();
        let unit = EmitterUnit {
            plan: &start,
            context,
            input_schema: &schema,
            output_schema: &schema,
            codec: None,
        };
        match table.host(&unit).await {
            Ok(host) => host,
            Err(error) => panic!("the host composes the emitter's handle: {error:#}"),
        }
    }

    fn names_a_sign_in(context: &EmitterConnectorContext) -> bool {
        context
            .interactions
            .describe_lines()
            .iter()
            .any(|line| line.contains("_sign_in_"))
    }

    /// The emitters of a client that names a service account wait for the client's request places
    /// and use one sign-in, so a node asks Google once for all of them. The sign-in is no pool of
    /// connections: a report finds one open instance without the bounds of a pool, and the wait an
    /// emitter publishes stays the one for a request place.
    #[nervix_primitives::test]
    async fn emitters_of_a_service_account_client_share_its_places_and_one_sign_in() {
        let runtime = runtime_with_dns().await;
        let archive = emitter_context_on(&runtime, "archive_readings");
        let mirror = emitter_context_on(&runtime, "mirror_readings");
        let account = (
            "workload_service_account",
            "writer@nervix-test.iam.gserviceaccount.com",
        );
        let archive_host = handle(&archive, account).await;
        let mirror_host = handle(&mirror, account).await;

        let archive_sign_in = archive_host
            .pool::<BigQuerySignIn>()
            .assured("the host leased the first emitter its client's sign-in");
        let mirror_sign_in = mirror_host
            .pool::<BigQuerySignIn>()
            .assured("the host leased the second emitter the same sign-in");
        assert!(std::ptr::eq(
            archive_sign_in.client(),
            mirror_sign_in.client()
        ));
        assert!(names_a_sign_in(&archive) && names_a_sign_in(&mirror));
        assert_eq!(
            runtime.observed_client(&archive.domain, &client(&[]).name),
            Some(ObservedClient { pool: None })
        );

        let archive_places = archive_host
            .client_places()
            .assured("the host leased the first emitter its client's places");
        let mirror_places = mirror_host
            .client_places()
            .assured("the host leased the second emitter the same places");
        let held = archive_places.client().acquire().await;
        {
            let mut waiting = Box::pin(mirror_places.checkout(mirror_places.client().acquire()));
            assert!(matches!(futures::poll!(waiting.as_mut()), Poll::Pending));
            let wait = runtime
                .pool_wait(&mirror.registry_key())
                .assured("the emitter that finds no place free publishes its wait");
            assert!(
                wait.describe().contains("request place"),
                "{}",
                wait.describe()
            );
        }
        drop(held);
        assert!(mirror_places.client().acquire().now_or_never().is_some());
    }

    /// A client with a token file has nothing to sign in to, so its emitters share its request
    /// places alone and no metric names a sign-in.
    #[nervix_primitives::test]
    async fn an_emitter_with_a_token_file_shares_its_clients_places_alone() {
        let context = emitter_context();
        let host = handle(&context, ("token_file", "/mount/token")).await;

        assert!(host.client_places().is_some());
        let refused = host
            .pool::<BigQuerySignIn>()
            .err()
            .assured("the host leased no sign-in for a token file");
        assert_eq!(
            *refused.current_context(),
            HostServiceError::PooledClientNotLeased
        );
        assert!(!names_a_sign_in(&context));
    }
}

//! Outside the layer order: per-run, per-attempt isolated Snowflake database and schema scopes.
//!
//! - **Owns.** Generating isolated database/schema identifiers, provisioning them through the
//!   public SQL API v2 client, formatting quoted table references and dropping the scope on every
//!   ending.
//! - **Depends on.** [`super::client::SnowflakeClient`] and [`super::encoding::SnowflakeIdentifier`].
//! - **Must not know.** Nervix product connectors, container lifecycle or live Snowflake accounts.

use error_stack::{Result, ResultExt as _};
use meticulous::OptionExt as _;
use uuid::Uuid;

use super::{
    client::{
        CompletedStatement, ExecutionOptions, SnowflakeClient, SnowflakeClientError,
        StatementOutcome, StatementRequest,
    },
    encoding::SnowflakeIdentifier,
};

/// An isolated Snowflake database and schema owned by a single test run and attempt.
#[derive(Debug)]
pub struct SnowflakeScope {
    client: SnowflakeClient,
    database: SnowflakeIdentifier,
    schema: SnowflakeIdentifier,
}

impl SnowflakeScope {
    /// Provision a new isolated database and schema for `(run, attempt)`.
    pub async fn create(
        client: SnowflakeClient,
        run: &str,
        attempt: u32,
    ) -> Result<Self, SnowflakeClientError> {
        let suffix = Uuid::now_v7().simple().to_string().to_ascii_uppercase();
        let suffix_start = suffix
            .len()
            .checked_sub(12)
            .assured("a simple UUID hex string is always 32 ASCII characters");
        let short_suffix = &suffix[suffix_start..];
        let sanitized_run = sanitize_label(run);
        let database_name = format!("NVX_{sanitized_run}_A{attempt}_{short_suffix}");
        let schema_name = format!("S_A{attempt}_{short_suffix}");
        let database = SnowflakeIdentifier::new(database_name).change_context(
            SnowflakeClientError::MalformedResponse {
                reason: "generated database identifier was invalid",
            },
        )?;
        let schema = SnowflakeIdentifier::new(schema_name).change_context(
            SnowflakeClientError::MalformedResponse {
                reason: "generated schema identifier was invalid",
            },
        )?;

        let create_db = StatementRequest::new(format!("CREATE DATABASE {}", database.quote()));
        client
            .execute(&create_db, &ExecutionOptions::default())
            .await?
            .into_completed()?;

        let create_schema = StatementRequest::new(format!(
            "CREATE SCHEMA {}.{}",
            database.quote(),
            schema.quote()
        ));
        if let Err(error) = client
            .execute(&create_schema, &ExecutionOptions::default())
            .await
            .and_then(StatementOutcome::into_completed)
        {
            let drop_schema = StatementRequest::new(format!(
                "DROP SCHEMA IF EXISTS {}.{} CASCADE",
                database.quote(),
                schema.quote()
            ));
            let _cleanup = client
                .execute(&drop_schema, &ExecutionOptions::default())
                .await;
            return Err(error);
        }

        Ok(Self {
            client,
            database,
            schema,
        })
    }

    /// The isolated database name.
    #[must_use]
    pub fn database(&self) -> &str {
        self.database.as_str()
    }

    /// The isolated schema name.
    #[must_use]
    pub fn schema(&self) -> &str {
        self.schema.as_str()
    }

    /// Build a fully qualified, properly double-quoted `database.schema.table` reference.
    pub fn qualified_table(&self, table: &str) -> Result<String, SnowflakeClientError> {
        let table_ident = SnowflakeIdentifier::new(table).change_context(
            SnowflakeClientError::MalformedResponse {
                reason: "table identifier must be non-empty and free of NUL bytes",
            },
        )?;
        Ok(format!(
            "{}.{}.{}",
            self.database.quote(),
            self.schema.quote(),
            table_ident.quote()
        ))
    }

    /// Execute a statement scoped to this database and schema.
    pub async fn execute(
        &self,
        request: StatementRequest,
        options: &ExecutionOptions,
    ) -> Result<StatementOutcome, SnowflakeClientError> {
        let scoped = request.with_scope(self.database.as_str(), self.schema.as_str());
        self.client.execute(&scoped, options).await
    }

    /// Execute a statement scoped to this database and schema and expect HTTP 200 completion.
    pub async fn execute_ok(
        &self,
        request: StatementRequest,
    ) -> Result<CompletedStatement, SnowflakeClientError> {
        self.execute(request, &ExecutionOptions::default())
            .await?
            .into_completed()
    }

    /// Drop the isolated schema and every table and object inside it.
    ///
    /// Fakesnow 0.15.0 does not implement `DROP DATABASE` (DuckDB rejects it with SQLSTATE
    /// `42000`), so per-scope teardown removes every schema and object via `DROP SCHEMA IF EXISTS
    /// ... CASCADE`, while ephemeral container teardown removes the whole in-memory catalog.
    pub async fn cleanup(self) -> Result<(), SnowflakeClientError> {
        let drop_schema = StatementRequest::new(format!(
            "DROP SCHEMA IF EXISTS {}.{} CASCADE",
            self.database.quote(),
            self.schema.quote()
        ));
        self.client
            .execute(&drop_schema, &ExecutionOptions::default())
            .await?
            .into_completed()?;
        Ok(())
    }
}

fn sanitize_label(label: &str) -> String {
    let mut sanitized = String::new();
    for ch in label.chars().take(16) {
        if ch.is_ascii_alphanumeric() {
            sanitized.push(ch.to_ascii_uppercase());
        } else {
            sanitized.push('_');
        }
    }
    if sanitized.is_empty() {
        "TEST".to_string()
    } else {
        sanitized
    }
}

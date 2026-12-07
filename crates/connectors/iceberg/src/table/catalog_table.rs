//! The catalog table an Iceberg emitter verifies before it writes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Loading the catalog table the statement names, checking its location and describing
//!   a missing namespace, missing table, refused lookup or unavailable catalog.
//! - **Depends on.** The Iceberg catalog interface, the connector verification contract, the
//!   connector's outcome classifier and the vocabulary's catalog names.
//! - **Must not know.** Staging, commits, acknowledgements, host scheduling or the policy that
//!   retries transport acquisition.
//!
//! Nervix creates nothing in a catalog. A REST catalog answers the load of a table whose namespace
//! does not exist exactly as it answers the load of a table that does not exist, with
//! `404 Not Found`, so a table the catalog does not hold is told apart by asking the catalog for its
//! namespace.

#![cfg_attr(
    nervix_lint,
    nervix::input(
        plans,
        reason = "the emitter verifies the table its validated plan names"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use ::iceberg::{
    Catalog, Error as IcebergError, ErrorKind as IcebergErrorKind, NamespaceIdent, TableIdent,
    table::Table,
};
use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_connector::{EntityVerificationError, MissingExternalEntity};
use nervix_models::{ConnectorOutcome, IcebergNamespace, IcebergTableName};

use super::{IcebergEmitterError, outcomes};

/// The table an Iceberg emitter writes, as its statement names it.
pub(super) struct IcebergCatalogTable {
    pub(super) namespace: IcebergNamespace,
    pub(super) table: IcebergTableName,
    pub(super) location: String,
}

impl IcebergCatalogTable {
    /// The catalog's identifier of the table.
    pub(super) fn ident(&self) -> TableIdent {
        let namespace = NamespaceIdent::from_strs(self.namespace.levels())
            .assured("a validated Iceberg namespace has at least one nonempty level");
        TableIdent::new(namespace, self.table.as_str().to_string())
    }

    fn namespace_entity(&self) -> MissingExternalEntity {
        MissingExternalEntity {
            kind: "namespace",
            name: self.namespace.to_string(),
        }
    }

    pub(super) fn table_entity(&self) -> MissingExternalEntity {
        MissingExternalEntity {
            kind: "table",
            name: format!("{}.{}", self.namespace, self.table),
        }
    }

    pub(super) fn incompatible(&self) -> EntityVerificationError {
        let MissingExternalEntity { kind, name } = self.table_entity();
        EntityVerificationError::Incompatible { kind, name }
    }

    /// Loads the table through the established catalog connection. On an absent table, a read of
    /// its namespace tells the operator exactly which entity must be provisioned.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "loads table metadata through the external Iceberg catalog \
                                   driver's object-safe SDK contract; it calls no Nervix \
                                   runtime owner")
    )]
    pub(super) async fn load(
        &self,
        catalog: &dyn Catalog,
    ) -> error_stack::Result<Table, EntityVerificationError> {
        let ident = self.ident();
        let error = match catalog.load_table(&ident).await {
            Ok(table) => return Ok(table),
            Err(error) => error,
        };
        match error.kind() {
            IcebergErrorKind::TableNotFound | IcebergErrorKind::NamespaceNotFound => {
                Err(self.missing_entity(catalog, ident.namespace(), error).await)
            }
            _ => Err(lookup_failure(error, self.table_entity())),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "asks the external Iceberg catalog driver for namespace \
                                   metadata through its SDK contract; it calls no Nervix \
                                   runtime owner")
    )]
    async fn missing_entity(
        &self,
        catalog: &dyn Catalog,
        namespace: &NamespaceIdent,
        table_error: IcebergError,
    ) -> Report<EntityVerificationError> {
        match catalog.get_namespace(namespace).await {
            Ok(_) => Report::new(table_error)
                .change_context(EntityVerificationError::Missing(self.table_entity())),
            Err(error) if error.kind() == IcebergErrorKind::NamespaceNotFound => Report::new(error)
                .change_context(EntityVerificationError::Missing(self.namespace_entity())),
            Err(error) => lookup_failure(error, self.namespace_entity()),
        }
    }

    pub(super) fn check_location(
        &self,
        table: &Table,
    ) -> error_stack::Result<(), IcebergLocationMismatch> {
        if table.metadata().location() == self.location {
            return Ok(());
        }
        Err(Report::new(IcebergLocationMismatch {
            registered: table.metadata().location().to_string(),
            configured: self.location.clone(),
        }))
    }
}

fn lookup_failure(
    error: IcebergError,
    entity: MissingExternalEntity,
) -> Report<EntityVerificationError> {
    let MissingExternalEntity { kind, name } = entity;
    let (outcome, report) = outcomes::classify(error);
    let context = if outcome == ConnectorOutcome::Misconfiguration {
        EntityVerificationError::Refused { kind, name }
    } else {
        EntityVerificationError::Unavailable { kind, name }
    };
    report
        .change_context(IcebergEmitterError::LookupCatalog)
        .change_context(context)
}

#[derive(Debug, thiserror::Error)]
#[error("the catalog registers the table at '{registered}', but the emitter uses '{configured}'")]
pub(super) struct IcebergLocationMismatch {
    registered: String,
    configured: String,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "catalog_table_tests.rs"]
mod tests;

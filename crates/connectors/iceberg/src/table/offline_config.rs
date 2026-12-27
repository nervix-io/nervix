//! Network-free inspection of Iceberg storage properties before a client is committed.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The check of a storage client's file I/O properties, and of the storage properties a
//!   catalog client delegates for every backend, through the same readers that configure the object
//!   store's operator, and the refusals those readers return, naming the key.
//! - **Depends on.** The `storage` module's property readers, the vocabulary's client entries and
//!   storage backends, the connector contract's offline refusal, the `iceberg` crate's property
//!   names, `ahash` and `error-stack`.
//! - **Must not know.** Configuration Models, a table location, an operator, credentials or a
//!   connection, resource resolution, transaction admission or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns network-free storage configuration inspection")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies resolved client entries")
)]

use ahash::HashMap;
use error_stack::Report;
use iceberg::io::{ADLS_CONNECTION_STRING, S3_SSE_TYPE};
use nervix_connector::{ClientConfigReader, OfflineClientConfigError};
use nervix_connector_iceberg_declarations::IcebergDeclarations;
use nervix_models::{ClientConfigEntry, ConnectorKind, IcebergStorageBackend};

use super::storage;

/// Interpret the properties that do not require a table location or an initialized operator.
/// This opens no transport, credential provider or OpenDAL operator.
pub fn validate_client_configuration(
    backend: IcebergStorageBackend,
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    let reader = ClientConfigReader::for_client::<IcebergDeclarations>(backend.connector(), config);
    let mut properties = HashMap::default();
    for key in reader.schema().keys() {
        if let Some(property) = backend.file_io_property(key.name)
            && let Some(value) = reader.optional(key)
        {
            properties.insert(property.to_string(), value.to_string());
        }
    }
    for (key, value) in reader.delegated_entries() {
        properties.insert(key.to_string(), value.to_string());
    }
    validate_storage_properties(backend, &properties)
}

/// A catalog can supply storage properties for any supported backend to its table's file I/O:
/// the keys of each backend's delegated namespaces, as written.
pub fn validate_catalog_configuration(
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    let reader =
        ClientConfigReader::for_client::<IcebergDeclarations>(ConnectorKind::IcebergRest, config);
    for backend in [
        IcebergStorageBackend::S3,
        IcebergStorageBackend::Gcs,
        IcebergStorageBackend::AzureBlob,
    ] {
        let mut properties = HashMap::default();
        for (key, value) in reader.delegated_entries() {
            if backend.delegates(key) {
                properties.insert(key.to_string(), value.to_string());
            }
        }
        validate_storage_properties(backend, &properties)?;
    }
    Ok(())
}

/// Runs the storage reader of `backend` over file I/O properties without building an operator.
fn validate_storage_properties(
    backend: IcebergStorageBackend,
    properties: &HashMap<String, String>,
) -> error_stack::Result<(), OfflineClientConfigError> {
    match backend {
        IcebergStorageBackend::S3 => {
            storage::s3_config(properties).map_err(|source| {
                Report::new(source).change_context(OfflineClientConfigError::key(S3_SSE_TYPE))
            })?;
        }
        IcebergStorageBackend::Gcs => {}
        IcebergStorageBackend::AzureBlob => {
            storage::azure_config(properties).map_err(|source| {
                Report::new(source)
                    .change_context(OfflineClientConfigError::key(ADLS_CONNECTION_STRING))
            })?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the production offline reader without transport"
    )
)]
mod tests {
    //! Layer: test harness.
    //! - **Owns.** Offline refusal and typed-cause evidence.
    //! - **Depends on.** The connector's production configuration readers.
    //! - **Must not know.** Nodes, transactions or transport fixtures.

    use super::*;

    #[test]
    fn storage_and_catalog_checks_preserve_their_typed_driver_refusal() {
        for (backend, key, value) in [
            (
                IcebergStorageBackend::S3,
                S3_SSE_TYPE,
                "not-an-encryption-kind",
            ),
            (
                IcebergStorageBackend::AzureBlob,
                ADLS_CONNECTION_STRING,
                "opaque",
            ),
        ] {
            let entries = [ClientConfigEntry {
                key: key.to_string(),
                value: value.to_string(),
            }];
            let refusal = validate_client_configuration(backend, &entries)
                .expect_err("the production storage reader refuses this property");
            assert!(refusal.contains::<iceberg::Error>());
            assert!(matches!(
                refusal.current_context(),
                OfflineClientConfigError::InvalidKey { key: found } if found == key
            ));
            assert!(!refusal.to_string().contains(value));
            let refusal = validate_catalog_configuration(&entries)
                .expect_err("catalog file-I/O properties use the same reader");
            assert!(refusal.contains::<iceberg::Error>());
            assert_eq!(
                refusal.to_string(),
                format!("invalid client config key '{key}'")
            );
        }
    }

    #[test]
    fn an_offline_check_needs_no_bucket_or_credentials() {
        for backend in [
            IcebergStorageBackend::S3,
            IcebergStorageBackend::Gcs,
            IcebergStorageBackend::AzureBlob,
        ] {
            validate_client_configuration(backend, &[])
                .expect("the table and credential provider are initialization concerns");
        }
        validate_catalog_configuration(&[ClientConfigEntry {
            key: S3_SSE_TYPE.to_string(),
            value: "s3".to_string(),
        }])
        .expect("the storage reader accepts its declared encryption selection");
    }
}

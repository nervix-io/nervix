use std::{
    fs,
    path::{Path, PathBuf},
};

use meticulous::ResultExt as _;
use nervix_execution::Executor;
use nervix_models::{Timestamp, WasmProcessorLimits};
use nervix_wasm::{
    WasmBranchInit, WasmExecutionContext, WasmProcessorField, WasmProcessorSchema,
    WasmProcessorType, WasmRuntime, WasmRuntimeConfig, WasmStateScanRequest,
};
use nonzero_ext::nonzero;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn read_guest(path: &Path) -> Vec<u8> {
    fs::read(path).verified("example guest WASM artifact must exist")
}

fn rust_guest_path() -> PathBuf {
    repo_root().join(
        "examples/wasm-processors/rust-guest/target/wasm32-unknown-unknown/release/\
         nervix_wasm_processor_rust_guest.wasm",
    )
}

fn go_guest_path() -> PathBuf {
    repo_root().join("examples/wasm-processors/go-guest/nervix_wasm_processor_go_guest.wasm")
}

fn limits() -> WasmProcessorLimits {
    WasmProcessorLimits {
        max_fuel: nonzero!(1_000_000_000u64),
        max_memory_bytes: nonzero!(67_108_864u64),
        max_table_elements: 4_096,
    }
}

fn sample_init() -> WasmBranchInit {
    WasmBranchInit {
        domain_name: "test_domain".to_owned(),
        domain_type: "unpaced".to_owned(),
        branch_key: None,
        input_schema: WasmProcessorSchema {
            name: "metric".to_owned(),
            fields: vec![
                WasmProcessorField {
                    name: "value".to_owned(),
                    ty: WasmProcessorType::I32,
                    optional: false,
                    sensitive: false,
                },
                WasmProcessorField {
                    name: "tenant".to_owned(),
                    ty: WasmProcessorType::String,
                    optional: false,
                    sensitive: false,
                },
            ],
        },
        output_schemas: vec![WasmProcessorSchema {
            name: "filtered_metrics".to_owned(),
            fields: vec![WasmProcessorField {
                name: "value".to_owned(),
                ty: WasmProcessorType::I32,
                optional: false,
                sensitive: false,
            }],
        }],
    }
}

#[nervix_primitives::test]
async fn rust_example_guest_declares_and_scans_progress_table() {
    let runtime = WasmRuntime::new(WasmRuntimeConfig::default()).verified("runtime initializes");
    let compiled = runtime
        .compile_processor(&Executor::default(), read_guest(&rust_guest_path()))
        .await
        .verified("rust guest compiles");
    let declared = compiled
        .declare_state_tables(
            &Executor::default(),
            limits(),
            WasmExecutionContext::new(Timestamp::from_unix_nanos(0)),
        )
        .await
        .verified("rust guest declares state tables");
    assert_eq!(declared.tables.len(), 3);
    assert_eq!(declared.tables[0].schema.name, "progress");

    let mut branch = compiled
        .instantiate_branch(
            &Executor::default(),
            limits(),
            sample_init(),
            WasmExecutionContext::new(Timestamp::from_unix_nanos(0)),
            None,
        )
        .await
        .verified("rust guest instantiates");
    let reply = branch
        .scan_state_table_in_context(
            &WasmStateScanRequest {
                table: "progress".to_owned(),
                position: None,
                max_rows: 10,
            },
            WasmExecutionContext::new(Timestamp::from_unix_nanos(0)),
        )
        .await
        .verified("rust guest scans progress");
    assert!(!reply.arrow_ipc_batch.is_empty());
    assert!(reply.next_position.is_none());
}

#[nervix_primitives::test]
async fn go_example_guest_declares_and_scans_progress_table() {
    let runtime = WasmRuntime::new(WasmRuntimeConfig::default()).verified("runtime initializes");
    let compiled = runtime
        .compile_processor(&Executor::default(), read_guest(&go_guest_path()))
        .await
        .verified("go guest compiles");
    let declared = compiled
        .declare_state_tables(
            &Executor::default(),
            limits(),
            WasmExecutionContext::new(Timestamp::from_unix_nanos(0)),
        )
        .await
        .verified("go guest declares state tables");
    assert_eq!(declared.tables.len(), 1);
    assert_eq!(declared.tables[0].schema.name, "progress");

    let mut branch = compiled
        .instantiate_branch(
            &Executor::default(),
            limits(),
            sample_init(),
            WasmExecutionContext::new(Timestamp::from_unix_nanos(0)),
            None,
        )
        .await
        .verified("go guest instantiates");
    let reply = branch
        .scan_state_table_in_context(
            &WasmStateScanRequest {
                table: "progress".to_owned(),
                position: None,
                max_rows: 10,
            },
            WasmExecutionContext::new(Timestamp::from_unix_nanos(0)),
        )
        .await
        .verified("go guest scans progress");
    assert!(!reply.arrow_ipc_batch.is_empty());
    assert!(reply.next_position.is_none());
}

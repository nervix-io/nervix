//! WASM guests that a test compiles: from their whole source, or from a few instructions.
//!
//! Layer: test harness.
//! - **Owns.** The compilation of a test's guest, and a guest whose every export succeeds, except those
//!   whose instructions a test chooses, with what an instance of one of its branches starts from.
//! - **Depends on.** The WASM runtime and the runtime's test names.
//! - **Must not know.** What a test does with the guest.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// `wat` compiled as the module of a WASM processor.
pub(in crate::runtime) async fn compiled_wasm_guest(
    executor: &nervix_execution::Executor,
    wat: String,
) -> WasmCompiledBranchProcessor {
    let runtime = nervix_wasm::WasmRuntime::new(nervix_wasm::WasmRuntimeConfig::default())
        .assured("the default WASM runtime configures");
    let compiled = runtime
        .compile_processor(executor, wat)
        .await
        .assured("the fixture module compiles");
    WasmCompiledBranchProcessor {
        compiled: Arc::new(compiled),
    }
}

/// A compiled guest of the unparametrized `counting_guest` processor, with what an instance of one
/// of its branches starts from.
pub(in crate::runtime) struct CountingGuest {
    pub(in crate::runtime) compiled: WasmCompiledBranchProcessor,
    pub(in crate::runtime) module: WasmBranchModule,
    pub(in crate::runtime) limits: nervix_models::WasmProcessorLimits,
    pub(in crate::runtime) init: nervix_wasm::WasmBranchInit,
}

/// The instructions of the exports in which one test guest differs from another.
pub(in crate::runtime) struct GuestBodies<'a> {
    /// What `nervix_load_state` runs.
    pub(in crate::runtime) load: &'a str,
    /// What `nervix_dump_state` runs.
    pub(in crate::runtime) dump: &'a str,
    /// What `nervix_flush` runs.
    pub(in crate::runtime) flush: &'a str,
}

impl CountingGuest {
    /// Compiles a guest whose `nervix_load_state` and `nervix_dump_state` run `load` and `dump`, and
    /// whose every other export succeeds without emitting anything.
    pub(in crate::runtime) async fn compile(
        executor: &nervix_execution::Executor,
        load: &str,
        dump: &str,
    ) -> Self {
        let bodies = GuestBodies {
            load,
            dump,
            flush: "i32.const 0",
        };
        Self::compile_bodies(executor, bodies).await
    }

    /// Compiles a guest that runs `bodies`. Its every other export succeeds without emitting
    /// anything. Its memory starts with one page, and its buffer begins at offset 1024.
    pub(in crate::runtime) async fn compile_bodies(
        executor: &nervix_execution::Executor,
        bodies: GuestBodies<'_>,
    ) -> Self {
        let GuestBodies { load, dump, flush } = bodies;
        let wat = format!(
            r#"
            (module
                (memory (export "memory") 1)
                (func (export "nervix_buffer_ptr") (result i32) i32.const 1024)
                (func (export "nervix_alloc") (param i32) (result i32) i32.const 1024)
                (func (export "nervix_init") (param i32 i32) (result i32) i32.const 0)
                (func (export "nervix_current_domain_time_nanos") (result i64) i64.const 0)
                (func (export "nervix_process_batch") (param i32 i32) (result i32) i32.const 0)
                (func (export "nervix_on_timeout") (param i64) (result i32) i32.const 0)
                (func (export "nervix_flush") (result i32) {flush})
                (func (export "nervix_read_emit") (result i32) i32.const 0)
                (func (export "nervix_dump_state") (result i32) {dump})
                (func (export "nervix_load_state") (param i32 i32) (result i32) {load})
                (func (export "nervix_reset_state") (result i32) i32.const 0)
                (func (export "nervix_state_tables") (result i32) i32.const 0)
                (func (export "nervix_scan_state_table") (param i32 i32) (result i32) i32.const -5)
                (func (export "nervix_delete_state_rows") (param i32 i32) (result i32) i32.const -5)
                (func (export "nervix_update_state_rows") (param i32 i32) (result i32) i32.const -5)
                (func (export "nervix_global_error_ptr") (result i32) i32.const 2048)
                (func (export "nervix_global_error_len") (result i32) i32.const 0)
                (func (export "nervix_clear_global_error") (result i32) i32.const 0)
            )
            "#
        );
        Self {
            compiled: compiled_wasm_guest(executor, wat).await,
            module: WasmBranchModule {
                processor: named("counting_guest"),
                branch: None,
                lifetime: nervix_branches::BranchLifetime::new(None),
                resource: nervix_models::ResourceId::new(
                    named("events"),
                    named("counting_guest"),
                    1,
                ),
                file: "guest.wasm".to_string(),
            },
            limits: nervix_models::WasmProcessorLimits {
                max_fuel: nonzero_ext::nonzero!(1_000_000u64),
                max_memory_bytes: nonzero_ext::nonzero!(16_777_216u64),
                max_table_elements: 0,
            },
            init: nervix_wasm::WasmBranchInit {
                domain_name: "events".to_string(),
                domain_type: "runtime".to_string(),
                branch_key: None,
                input_schema: nervix_wasm::WasmProcessorSchema {
                    name: "counts".to_string(),
                    fields: Vec::new(),
                },
                output_schemas: Vec::new(),
            },
        }
    }

    /// An instance that starts without a saved state and takes its memory from `executor`.
    pub(in crate::runtime) async fn instance(
        &self,
        executor: &nervix_execution::Executor,
    ) -> WasmLiveInstance {
        self.compiled
            .instantiate_branch(
                executor,
                self.module.clone(),
                self.limits,
                self.init.clone(),
                Timestamp::from_unix_nanos(0),
                None,
            )
            .await
            .assured("a guest whose exports succeed starts")
    }
}

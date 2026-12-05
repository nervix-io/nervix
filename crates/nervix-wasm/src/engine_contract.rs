//! The engine behavior every node fixes for WASM guests.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Every Wasmtime option with an effect in Nervix's build that is neither a node setting
//!   nor the guest's feature set: what a unit of fuel buys, the bits of a computed NaN, how guest
//!   memories, tables and stacks are allocated and initialized, what a trap records, and how a
//!   module is compiled.
//! - **Depends on.** Wasmtime's configuration.
//! - **Must not know.** Node settings, which processor or branch a module belongs to, or how a
//!   failed call is classified.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the fixed behavior of the WASM engine")
)]

use std::num::NonZeroUsize;

use nonzero_ext::nonzero;
use wasmtime::{
    Config, Inlining, InstanceAllocationStrategy, OperatorCost, RegallocAlgorithm, Strategy,
    VariableOperatorCost, WasmBacktraceDetails,
};

/// Whether every NaN a guest computes has one canonical bit pattern on every host instead of the
/// bits the node's processor produces.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Floating-Point NaN Bits section of the WASM Processor Guests contract gives \
                  a computed NaN the bits of the node's processor, without the check after every \
                  float operation that canonical bits cost"
    )
)]
const NAN_CANONICALIZATION: bool = false;

/// The most guest frames one trap records.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Node Settings chapter bounds a trap's backtrace to the innermost 20 guest \
                  frames, which a diagnostic needs and a deep recursion cannot enlarge"
    )
)]
const TRAP_BACKTRACE_FRAMES: NonZeroUsize = nonzero!(20usize);

/// The largest span of initialized memory a module always gets a copy-on-write image for, however
/// sparse its data segments are.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Node Settings chapter bounds the sparse memory image one compiled module \
                  may hold to 16 MiB"
    )
)]
const GUARANTEED_MEMORY_IMAGE_BYTES: u64 = 16 << 20;

/// The fuel one instruction costs beside its [`FUEL_PER_UNIT_OF_WORK`]: instructions that generate
/// no work of their own are free, and every other one costs one unit.
macro_rules! instruction_fuel {
    (Nop) => {
        0
    };
    (Drop) => {
        0
    };
    (Block) => {
        0
    };
    (Loop) => {
        0
    };
    (Unreachable) => {
        0
    };
    (Return) => {
        0
    };
    (Else) => {
        0
    };
    (End) => {
        0
    };
    ($instruction:ident) => {
        1
    };
}

macro_rules! define_operator_fuel {
    ($(
        @$proposal:ident $instruction:ident $({ $($argument:ident: $type:ty),* })?
            => $visit:ident ($($annotation:tt)*)
    )*) => {
        /// What every instruction costs. A processor's `MAX FUEL` is counted in these units.
        #[cfg_attr(
            nervix_lint,
            nervix::constant(
                fixed,
                reason = "the Execution Limits section of the WASM Processor Guests contract \
                          defines the unit MAX FUEL is counted in"
            )
        )]
        const OPERATOR_FUEL: OperatorCost = OperatorCost {
            $($instruction: instruction_fuel!($instruction),)*
            variable: FUEL_PER_UNIT_OF_WORK,
        };
    };
}

/// What an instruction over a run of bytes, pages, slots or elements costs for each of them.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Execution Limits section of the WASM Processor Guests contract charges a \
                  bulk instruction one unit of fuel for each byte, page or slot it works on"
    )
)]
const FUEL_PER_UNIT_OF_WORK: VariableOperatorCost = VariableOperatorCost {
    memory_copy_per_byte: 1,
    memory_fill_per_byte: 1,
    memory_init_per_byte: 1,
    memory_grow_per_page: 1,
    table_copy_per_element: 1,
    table_fill_per_element: 1,
    table_init_per_element: 1,
    table_grow_per_element: 1,
    array_copy_per_element: 1,
    array_fill_per_element: 1,
    array_new_data_per_element: 1,
    array_init_data_per_element: 1,
    array_new_elem_per_element: 1,
    array_init_elem_per_element: 1,
    array_new_default_per_element: 1,
    array_new_per_element: 1,
};

wasmtime::wasmparser::for_each_operator!(define_operator_fuel);

/// Sets every fixed option, so none is left at the default of the Wasmtime version.
pub(crate) fn configure(config: &mut Config) {
    configure_guest_semantics(config);
    configure_allocation(config);
    configure_traps(config);
    configure_compilation(config);
}

/// What a guest can observe.
fn configure_guest_semantics(config: &mut Config) {
    config.cranelift_nan_canonicalization(NAN_CANONICALIZATION);
    config.operator_cost(OPERATOR_FUEL);
}

/// How a branch's memory, table and call stacks are allocated and initialized.
fn configure_allocation(config: &mut Config) {
    // A pool has a fixed number of slots and refuses the instance that finds none free. Each branch
    // allocates its own instead, bounded by its processor's declared limits.
    config.allocation_strategy(InstanceAllocationStrategy::OnDemand);
    // A memory that outgrows its reservation moves, so a zero reservation still grows to MAX MEMORY.
    config.memory_may_move(true);
    // A branch pays only for the memory pages it writes; the rest is the module's shared image.
    config.memory_init_cow(true);
    config.memory_guaranteed_dense_image_size(GUARANTEED_MEMORY_IMAGE_BYTES);
    // Instantiating a branch does not pay for table slots the guest never calls through.
    config.table_lazy_init(true);
    // On-demand call stacks are mapped fresh, so no guest is handed a stack another one used.
    config.async_stack_zeroing(false);
}

/// How a trap is raised and what it records.
fn configure_traps(config: &mut Config) {
    // The guard around a memory replaces the bounds checks of the accesses it covers, which only
    // works when the fault in the guard is caught as a trap.
    config.signals_based_traps(true);
    config.wasm_backtrace_max_frames(Some(TRAP_BACKTRACE_FRAMES));
    // Wasmtime would otherwise read WASMTIME_BACKTRACE_DETAILS from the node's environment.
    config.wasm_backtrace_details(WasmBacktraceDetails::Disable);
    // A trap names the module offset of each frame it records.
    config.generate_address_map(true);
    // A Rust backtrace taken in a host function unwinds through the guest frames below it.
    config.native_unwind_info(true);
}

/// How a module is compiled, which decides its compile time and the code a node keeps for it.
fn configure_compilation(config: &mut Config) {
    config.strategy(Strategy::Cranelift);
    config.cranelift_regalloc_algorithm(RegallocAlgorithm::Backtracking);
    // Inlining enlarges the code and omits inlined frames from a trap's backtrace.
    config.compiler_inlining(Inlining::No);
    config.wasm_branch_hinting(false);
    config.debug_info(false);
    config.debug_symbols(true);
}

#[cfg(test)]
mod tests {
    use std::hint::black_box;

    use meticulous::ResultExt as _;
    use wasmtime::{Engine, Instance, Module, Store, WasmBacktrace, WasmParams, WasmResults};

    use super::*;
    use crate::{WasmEngineSettingOverrides, WasmEngineSettings, WasmRuntime, WasmRuntimeConfig};

    const FUEL: u64 = 1_000_000;

    fn runtime() -> WasmRuntime {
        WasmRuntime::new(WasmRuntimeConfig::default()).expect("the default engine starts")
    }

    struct Guest {
        store: Store<()>,
        instance: Instance,
    }

    impl Guest {
        fn new(engine: &Engine, wat: &str) -> Self {
            let module = Module::new(engine, wat).expect("the guest compiles");
            let mut store = Store::new(engine, ());
            store.set_fuel(FUEL).expect("the engine counts fuel");
            store.set_epoch_deadline(u64::MAX / 2);
            let instance = Instance::new(&mut store, &module, &[]).expect("the guest instantiates");
            Self { store, instance }
        }

        fn call<P: WasmParams, R: WasmResults>(
            &mut self,
            export: &str,
            parameters: P,
        ) -> wasmtime::Result<R> {
            let function = self
                .instance
                .get_typed_func::<P, R>(&mut self.store, export)
                .expect("the guest exports the function");
            function.call(&mut self.store, parameters)
        }

        /// The fuel one successful call of `export` uses.
        fn fuel_of(&mut self, export: &str) -> u64 {
            self.store.set_fuel(FUEL).expect("the engine counts fuel");
            self.call::<(), ()>(export, ()).expect("the call succeeds");
            let left = self.store.get_fuel().expect("the engine counts fuel");
            FUEL.checked_sub(left).expect("a call only uses fuel")
        }
    }

    /// Wasmtime reports an engine's complete configuration, defaults included. Every option here is
    /// one `WasmRuntime::new` sets, so an upgrade that changes one fails this test.
    #[test]
    fn the_engine_runs_with_every_fixed_option() {
        let runtime = runtime();
        let engine = &runtime.engine;
        assert_eq!(engine.get_cranelift_nan_canonicalization(), Some(false));
        assert!(engine.get_pooling_config().is_none());
        assert!(engine.get_memory_may_move());
        assert!(engine.get_memory_init_cow());
        assert_eq!(
            engine.get_memory_guaranteed_dense_image_size(),
            16 * 1024 * 1024
        );
        assert!(engine.get_table_lazy_init());
        assert!(!engine.get_async_stack_zeroing());
        assert!(engine.get_signals_based_traps());
        assert_eq!(engine.get_wasm_backtrace_max_frames(), 20);
        assert!(engine.get_generate_address_map());
        assert_eq!(engine.get_native_unwind_info(), Some(true));
        assert_eq!(engine.get_strategy(), Some(Strategy::Cranelift));
        assert!(matches!(
            engine.get_cranelift_regalloc_algorithm(),
            Some(RegallocAlgorithm::Backtracking)
        ));
        assert_eq!(engine.get_compiler_inlining(), Inlining::No);
        assert!(!engine.get_wasm_branch_hinting());
        assert!(!engine.get_debug_info());
        assert!(engine.get_debug_symbols());
    }

    const NAN_WASM: &str = r#"
        (module
            (func (export "divide") (param f64 f64) (result i64)
                (i64.reinterpret_f64 (f64.div (local.get 0) (local.get 1))))
            (func (export "divide_single") (param f32 f32) (result i32)
                (i32.reinterpret_f32 (f32.div (local.get 0) (local.get 1))))
            (func (export "add_to_bits") (param i64) (result i64)
                (i64.reinterpret_f64
                    (f64.add (f64.reinterpret_i64 (local.get 0)) (f64.const 1)))))
    "#;

    #[test]
    fn a_nan_a_guest_computes_has_the_bits_of_the_nodes_processor() {
        let mut guest = Guest::new(&runtime().engine, NAN_WASM);

        let bits: i64 = guest.call("divide", (0.0f64, 0.0f64)).expect("0/0 is NaN");
        let native = black_box(0.0f64) / black_box(0.0f64);
        assert_eq!(bits.cast_unsigned(), native.to_bits());

        let bits: i32 = guest
            .call("divide_single", (0.0f32, 0.0f32))
            .expect("0/0 is NaN");
        let native = black_box(0.0f32) / black_box(0.0f32);
        assert_eq!(bits.cast_unsigned(), native.to_bits());

        // A quiet NaN's payload survives arithmetic on every supported processor. Canonical bits
        // would drop it.
        let payload = 0x7ff8_0000_0000_1234i64;
        let bits: i64 = guest.call("add_to_bits", payload).expect("NaN + 1 is NaN");
        assert_eq!(bits, payload);
    }

    #[test]
    fn max_fuel_is_counted_in_the_contracts_units() {
        let mut guest = Guest::new(
            &runtime().engine,
            r#"
            (module
                (memory 1 4)
                (table 4 funcref)
                (data $bytes "0123456789")
                (func (export "empty"))
                (func (export "free")
                    nop (block nop) (loop nop) (drop (i32.const 0)) return)
                (func (export "add") (drop (i32.add (i32.const 1) (i32.const 2))))
                (func (export "copy")
                    (memory.copy (i32.const 0) (i32.const 100) (i32.const 64)))
                (func (export "fill")
                    (memory.fill (i32.const 0) (i32.const 1) (i32.const 64)))
                (func (export "init")
                    (memory.init $bytes (i32.const 0) (i32.const 0) (i32.const 10)))
                (func (export "grow") (drop (memory.grow (i32.const 2))))
                (func (export "table_fill")
                    (table.fill (i32.const 0) (ref.null func) (i32.const 3))))
            "#,
        );
        // Entering a function costs one unit. Beyond it only the constants, the named instruction
        // and the bytes, pages or slots it works on are counted.
        let entry = guest.fuel_of("empty");
        assert_eq!(entry, 1);
        assert_eq!(guest.fuel_of("free"), entry + 1);
        assert_eq!(guest.fuel_of("add"), entry + 3);
        assert_eq!(guest.fuel_of("copy"), entry + 4 + 64);
        assert_eq!(guest.fuel_of("fill"), entry + 4 + 64);
        assert_eq!(guest.fuel_of("init"), entry + 4 + 10);
        assert_eq!(guest.fuel_of("grow"), entry + 2 + 2);
        assert_eq!(guest.fuel_of("table_fill"), entry + 4 + 3);
    }

    #[test]
    fn a_memory_without_a_reservation_grows_and_keeps_its_bytes() {
        let engine = WasmEngineSettings::resolve(WasmEngineSettingOverrides {
            memory_reservation_bytes: Some(0),
            memory_growth_reservation_bytes: Some(0),
            ..WasmEngineSettingOverrides::default()
        })
        .assured("a zero reservation is valid");
        let runtime = WasmRuntime::new(WasmRuntimeConfig {
            engine,
            ..WasmRuntimeConfig::default()
        })
        .expect("an engine without reservations starts");
        let mut guest = Guest::new(
            &runtime.engine,
            r#"
            (module
                (memory 1)
                (func (export "grow_to_17_pages") (result i32)
                    (i32.store (i32.const 65532) (i32.const 1234))
                    (drop (memory.grow (i32.const 16)))
                    (i32.store (i32.const 1114108) (i32.const 1))
                    (i32.add
                        (i32.load (i32.const 65532))
                        (memory.size))))
            "#,
        );

        let sum: i32 = guest
            .call("grow_to_17_pages", ())
            .expect("the memory grows");

        assert_eq!(sum, 1234 + 17);
    }

    #[test]
    fn a_trap_records_the_contracts_frames_of_a_deeper_stack() {
        let mut guest = Guest::new(
            &runtime().engine,
            r#"
            (module
                (func $descend (export "descend") (param $left i32)
                    (if (i32.eqz (local.get $left)) (then unreachable))
                    (call $descend (i32.sub (local.get $left) (i32.const 1)))))
            "#,
        );

        let trap = guest
            .call::<_, ()>("descend", 100)
            .expect_err("the deepest frame traps");

        let backtrace = trap
            .downcast_ref::<WasmBacktrace>()
            .expect("a trap carries its backtrace");
        assert_eq!(backtrace.frames().len(), TRAP_BACKTRACE_FRAMES.get());
        assert!(
            backtrace
                .frames()
                .iter()
                .all(|frame| frame.module_offset().is_some())
        );
    }
}

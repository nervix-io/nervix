set minimum-version := "1.56.0"
set unstable
set lists

export RUSTUP_AUTO_INSTALL := "0"

# CI builds do not need incremental compilation artifacts.
export CARGO_INCREMENTAL := if env("CI", []) != [] { "0" } else { env("CARGO_INCREMENTAL", []) }

rust_toolchain_version := shell("python3 -c 'import pathlib, tomllib; print(tomllib.loads(pathlib.Path(\"rust-toolchain.toml\").read_text())[\"toolchain\"][\"channel\"])'")
rustflags := env('RUSTFLAGS', '')
# The one nightly the repository uses, for formatting, Miri, the analysis driver with its tooling
# workspace and Bolero's sanitizer campaigns. Product builds stay on the stable toolchain, and no
# recipe names the floating `nightly` channel.
nightly_toolchain := "nightly-2026-11-21"
# A nightly rustc solves every trait goal with the next-generation solver by default, which a
# stable rustc uses for coherence alone; under that default the server library's analysis needs
# about four times the memory. Every recipe that compiles on the nightly passes these flags to
# rustc and rustdoc, which then compile with the stable compiler's solver.
nightly_flags := "-Znext-solver=coherence"
# The RUSTFLAGS of a Cargo build on the nightly: the caller's flags, then the nightly's.
nightly_rustflags := trim(rustflags + " " + nightly_flags)
# The RUSTDOCFLAGS of documentation tests on the nightly: rustdoc passes its own `-Z` flags on to
# the compiler of each doctest.
nightly_rustdocflags := trim(env('RUSTDOCFLAGS', '') + " " + nightly_flags)
build_mode := "debug"
release_flag := if build_mode == "release" { "--release" } else { "" }
cargo_target_dir := env("CARGO_TARGET_DIR", justfile_directory() + "/target")
# Java fixtures belong to the caller's build root, including when LLVM or Bolero builds Rust
# in a separate instrumented directory.
export NERVIX_CLIENT_JVM_TEST_ARTIFACTS := env("NERVIX_CLIENT_JVM_TEST_ARTIFACTS", cargo_target_dir + "/client-conformance/java")
export NERVIX_CLIENT_SUITE_ROOT := justfile_directory()
export NERVIX_CLIENT_C_TEST_ARTIFACTS := cargo_target_dir + "/client-conformance"
export NERVIX_CLIENT_CONFORMANCE_DIR := env("NERVIX_CLIENT_CONFORMANCE_DIR", cargo_target_dir + "/client-conformance")
turmoil_failures := cargo_target_dir + "/turmoil-failures"
coverage_tools_dir := cargo_target_dir + "/llvm-cov-tools"
scenario_playwright_driver_dir := cargo_target_dir + "/llvm-cov-target/playwright-driver"
explicit_recipe_jobs := num_jobs() || ""
build_parallelism := quote(env("NERVIX_PARALLELISM_PYTHON", "python3")) + " " + quote(justfile_directory() / "scripts/build_parallelism.py")
validation_step := build_parallelism + " step"
# Start a test runner with the CPUs the sizing owner grants it right before it starts: libtest gets
# one test thread per granted CPU unless the caller set `RUST_TEST_THREADS`, and a runner that
# declares its own per-CPU property reads the grant from `NERVIX_PARALLELISM_CPUS`.
test_runner := build_parallelism + " runner"

# Show the documented recipes, including the Bolero property and fuzz commands.
help:
    just --list

# Build the pinned Kani driver with the configured compiler wrapper intact. The sizing owner sizes
# each Cargo invocation from the machine right before it starts, the verifier's own build included.
install-kani: (run-with-jobs "install-kani-targets" "")

[private]
install-kani-targets:
    bash tools/kani/install.sh

# Validate proof registrations without running the solver.
validate-kani:
    {{ validation_step }} validate-kani -- python3 scripts/kani_runner.py validate

# Verify the selected proof and retain typed evidence and the raw log under target/. The sizing
# owner sizes each Cargo invocation from the machine right before it starts, including the builds
# the verifier starts for each proof. The proofs run one at a time.
test-kani filter="": (run-with-jobs "test-kani-targets" "" filter)

[private]
test-kani-targets filter="":
    python3 scripts/kani_runner.py test {{ quote(filter) }}

# Verify every registered proof after the proof packages' unit tests, and also keep the run's
# record at the given path, as the `kani` CI job does. The sizing owner sizes each Cargo invocation
# from the machine right before it starts, and grants the unit tests their threads.
test-kani-inventory record: (run-with-jobs "test-kani-inventory-targets" "" record)

[private]
test-kani-inventory-targets record:
    python3 scripts/kani_runner.py test --owner-tests --record {{ quote(record) }}

# Judge a run record: every registered proof discovered and verified on the given revision of a
# clean checkout, with its evidence beside the record.
verify-kani-record record revision:
    python3 scripts/kani_runner.py verify {{ quote(record) }} --revision {{ quote(revision) }}

# Run a recipe, with its dependencies and arguments, in a run of the sizing owner, which admits each
# step and Cargo invocation right before it starts and sizes its compiler jobs from the machine.
# Keep the caller's repository overrides. The owner's run is installed before Just expands the
# graph. An explicit job count keeps Just's own cap for the entire invocation.
[private]
run-with-jobs recipe jobs *args:
    {{ build_parallelism }} run --target-dir {{ quote(cargo_target_dir) }} --recipe-jobs {{ quote(recipe_job_override(jobs)) }} -- \
        {{ quote(just_executable()) }} --justfile {{ quote(justfile()) }} {{ if recipe_job_override(jobs) == "" { "" } else { "--jobs " + quote(recipe_job_override(jobs)) } }} \
        rust_toolchain_version={{ quote(rust_toolchain_version) }} \
        rustflags={{ quote(rustflags) }} \
        build_mode={{ quote(build_mode) }} \
        release_flag={{ quote(release_flag) }} \
        cargo_target_dir={{ quote(cargo_target_dir) }} \
        turmoil_failures={{ quote(turmoil_failures) }} \
        {{ quote(recipe) }} {{ quote(args) }}

recipe_job_override(jobs) := if jobs == "" { explicit_recipe_jobs } else { jobs }

# Run any recipe, with its dependencies and arguments, in a run of the sizing owner, which admits
# each Cargo invocation it starts and sizes its compiler jobs from the machine right before it
# starts. CI starts a recipe this way when the recipe does not size itself.
sized recipe *args: (run-with-jobs recipe "" args)

# Install the qualified CLI version with only the libFuzzer engine.
install-cargo-bolero:
    cargo install --locked --version 0.13.4 --no-default-features --features libfuzzer cargo-bolero

# Build the pinned cargo-crap, which the complexity count and the CRAP report run, into a root of its
# own below the target directory. nervix-ratchet crap declares the version; a build already there
# is kept.
install-cargo-crap: build-ratchet-runner
    {{ quote(cargo_target_dir / "typed-ratchet/source/debug/nervix-ratchet") }} crap install --root {{ quote(justfile_directory()) }} --target-dir {{ quote(cargo_target_dir) }}

# Server library properties embed the same real console assets as the product.
bolero-deps: build-web-console

# Prepare one declared sanitizer target through the shared build path, without a campaign.
prepare-bolero target: bolero-deps
    BOLERO_BUILD_TIMEOUT_SECONDS=7200 python3 -m scripts.bolero prepare {{ quote(target) }}

# Prepare the inventory's declared harnesses that one sanitizer shard, NUMBER/COUNT, builds. The
# sizing owner sizes each Cargo invocation from the machine right before it starts.
prepare-bolero-shard shard: (run-with-jobs "prepare-bolero-shard-targets" "" shard)

[private]
prepare-bolero-shard-targets shard: bolero-deps
    BOLERO_BUILD_TIMEOUT_SECONDS=7200 python3 -m scripts.bolero prepare-shard {{ quote(shard) }}

# Show how COUNT sanitizer shards divide the inventory's harnesses and targets.
fuzz-plan count="3":
    python3 -m scripts.bolero plan {{ quote(count) }}

# The window count properties share this declared server library and feature set.
prepare-archive-counts-fuzz: (prepare-bolero "runtime-window-archived-counts")

# Run all registered properties with bounded randomized cases and source-adjacent corpus replay.
# Native snapshot properties load the CPU runtime in their test process.
test-bolero filter="": bolero-deps download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    ORT_DYLIB_PATH="${ORT_DYLIB_PATH:-$(bash scripts/download_onnxruntime.sh --print-path)}"
    export ORT_DYLIB_PATH
    python3 -m scripts.bolero test {{ quote(filter) }}

# Run selected registered owners with their canonical case, corpus and execution checks. Global
# compiled discovery stays with validate-bolero and CI; local qualification builds only its owners.
test-bolero-focused +filters: bolero-deps
    python3 -c 'import sys; from scripts.bolero import load_inventory, select, test_targets; inventory = load_inventory(); selected = {target.id: target for query in sys.argv[1:] for target in select(inventory, query)}; test_targets(inventory, tuple(selected.values()))' {{ quote(filters) }}

# Prepare only selected ordinary owners, leaving compiled inventory discovery to CI.
build-bolero-focused +filters: bolero-deps
    python3 -c 'import sys; from scripts.bolero import load_inventory, select, build_targets; inventory = load_inventory(); selected = {target.id: target for query in sys.argv[1:] for target in select(inventory, query)}; build_targets(tuple(selected.values()))' {{ quote(filters) }}

# Compile every ordinary harness `test-bolero` runs, as it builds them, without running a property.
# The sizing owner sizes each Cargo invocation from the machine right before it starts.
build-bolero filter="": (run-with-jobs "build-bolero-targets" "" filter)

[private]
build-bolero-targets filter="": bolero-deps
    python3 -m scripts.bolero build {{ quote(filter) }}

# List every compiled, registered Bolero target after checking the inventory.
fuzz-list: bolero-deps
    python3 -m scripts.bolero list

# Run one target through sanitizer-backed libFuzzer. Duration is in seconds.
fuzz target duration="30": bolero-deps
    python3 -m scripts.bolero fuzz {{ quote(target) }} {{ quote(duration) }}

# Run every target, or one shard NUMBER/COUNT of them, through sanitizer-backed libFuzzer.
# Duration is per target in seconds.
fuzz-all duration="30" shard="1/1": bolero-deps
    python3 -m scripts.bolero fuzz-all {{ quote(duration) }} --shard {{ quote(shard) }}

# Replay the exact saved input through its ordinary property assertion.
fuzz-replay target failure: bolero-deps
    python3 -m scripts.bolero replay {{ quote(target) }} {{ quote(failure) }}

# Replay the exact saved input once through its instrumented sanitizer build, which a sanitizer
# finding needs: the ordinary build does not detect it.
fuzz-replay-sanitizer target failure: bolero-deps
    python3 -m scripts.bolero replay-sanitizer {{ quote(target) }} {{ quote(failure) }}

# Check that the shard campaign records under `evidence` ran every registered target once, then
# write their combined record and merged Rust source report to `output`.
combine-bolero-fuzz evidence output:
    python3 -m scripts.bolero combine {{ quote(evidence) }} {{ quote(output) }}

# Minimize a saved failure with libFuzzer and verify the minimized input still fails.
fuzz-reduce target failure: bolero-deps
    python3 -m scripts.bolero reduce {{ quote(target) }} {{ quote(failure) }}

# Compare the inventory, package declarations, test harness and compiled Bolero targets.
validate-bolero: bolero-deps
    python3 -m scripts.bolero validate

# Check the dedicated Bolero workflow with the pinned Actions linter.
validate-bolero-workflow: (validate-workflows ".github/workflows/bolero.yaml")

# Check selected Actions workflows, or all workflows when no paths are supplied.
validate-workflows *workflows:
    go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12 {{ workflows }}

# Exercise deployment identity, rollout observations, failure cleanup and the publication gate.
test-operator-deployment:
    python3 -m unittest scripts.tests.test_operator_deployment

# Deploy one operator revision's image, chart and example against one immutable server image, then
# remove the test cluster.
operator-deployment-check image revision architecture operator_image operator_source output:
    python3 -m scripts.operator_deployment check --image {{ quote(image) }} --revision {{ quote(revision) }} --architecture {{ quote(architecture) }} --operator-image {{ quote(operator_image) }} --operator-source {{ quote(operator_source) }} --output {{ quote(output) }}

# Publish one run's server manifest and, for a run on operator main, move al2023-latest and the
# operator's latest together to the pair both architectures' deployment checks verified.
operator-pair-publish records build_id timestamp image operator_revision operator_task="" summary="":
    python3 -m scripts.operator_deployment publish --records {{ quote(records) }} --build-id {{ quote(build_id) }} --timestamp {{ quote(timestamp) }} --image {{ quote(image) }} --operator-revision {{ quote(operator_revision) }} --operator-task {{ quote(operator_task) }} --summary {{ quote(summary) }}

# Keep the deployment controller's ordinary Python counters beside the other tooling reports.
coverage-operator-deployment:
    mkdir -p "{{ cargo_target_dir }}/operator-deployment-coverage"
    uvx --from coverage==7.11.0 coverage run --data-file "{{ cargo_target_dir }}/operator-deployment-coverage/python.coverage" --branch --source=scripts.operator_deployment,scripts.tests.test_operator_deployment -m unittest scripts.tests.test_operator_deployment
    uvx --from coverage==7.11.0 coverage lcov --data-file "{{ cargo_target_dir }}/operator-deployment-coverage/python.coverage" -o "{{ cargo_target_dir }}/operator-deployment-coverage/python.lcov"

# Exercise exact-source CI selection and strict property gates, including validation-only reruns.
test-ci-selection:
    python3 -m unittest scripts.tests.test_ci_test_selection scripts.tests.test_bolero_coverage

# Keep Python policy/contract coverage separate from product property campaigns.
coverage-ci-selection:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p target/ci-selection
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file target/ci-selection/python.coverage --branch --source=scripts.ci_test_selection,scripts.tests.test_ci_test_selection,scripts.tests.test_bolero_coverage -m unittest scripts.tests.test_ci_test_selection scripts.tests.test_bolero_coverage
    "${coverage[@]}" lcov --data-file target/ci-selection/python.coverage -o target/ci-selection/python.lcov
    "${coverage[@]}" report --data-file target/ci-selection/python.coverage --include=scripts/ci_test_selection.py --fail-under=90

# Qualify every way a run must fail: a property mismatch, a sanitizer finding, a case timeout, an
# engine failure, discovery of ignored, unregistered and missing targets, a selection of nothing
# and a corrupt replay record, with saved inputs, minimization and exact replay.
qualify-bolero: bolero-deps
    python3 -m scripts.bolero qualify

# Check registrations and documented domains without preparing console assets.
test-bolero-inventory:
    python3 -m unittest --quiet scripts.tests.test_bolero.InventoryTests

# Exercise the inventory and runner's validation and failure paths, and the runner load recorder
# the sanitizer shards keep their measurements with.
test-bolero-runner: build-web-console
    python3 -m unittest scripts.tests.test_bolero scripts.tests.test_bolero_coverage scripts.tests.test_ci_test_selection scripts.tests.test_record_runner_load scripts.tests.test_wasm_bindgen

# Measure runner edits without launching unrelated product fuzz campaigns.
coverage-bolero-runner:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p target/bolero
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file target/bolero/runner.coverage --branch --source=scripts.bolero,scripts.bolero_coverage,scripts.build_web_console,scripts.wasm_bindgen,scripts.tests.test_bolero,scripts.tests.test_bolero_coverage -m unittest scripts.tests.test_bolero scripts.tests.test_bolero_coverage scripts.tests.test_wasm_bindgen
    "${coverage[@]}" lcov --data-file target/bolero/runner.coverage -o target/bolero/python-runner.lcov

# Collect distinct Python runner and live Rust source reports, then qualify failure retention.
# The duration is per product target; CI passes 30 and its shard NUMBER/COUNT on PRs labeled `fuzz`.
coverage-bolero duration="2" shard="1/1": bolero-deps
    #!/usr/bin/env bash
    set -euo pipefail
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" erase
    "${coverage[@]}" run --branch --source=scripts.bolero,scripts.bolero_coverage,scripts.build_web_console,scripts.wasm_bindgen,scripts.tests.test_bolero,scripts.tests.test_bolero_coverage -m unittest scripts.tests.test_bolero scripts.tests.test_bolero_coverage scripts.tests.test_wasm_bindgen
    "${coverage[@]}" run --branch -a --source=scripts.bolero,scripts.bolero_coverage,scripts.build_web_console,scripts.wasm_bindgen,scripts.tests.test_bolero,scripts.tests.test_bolero_coverage -m scripts.bolero fuzz-all {{ quote(duration) }} --shard {{ quote(shard) }}
    "${coverage[@]}" run --branch -a --source=scripts.bolero,scripts.bolero_coverage,scripts.build_web_console,scripts.wasm_bindgen,scripts.tests.test_bolero,scripts.tests.test_bolero_coverage -m scripts.bolero qualify
    mkdir -p target/bolero
    "${coverage[@]}" lcov -o target/bolero/python.lcov
    "${coverage[@]}" report --fail-under=80

# Qualify the restore installation properties while measuring the runner during focused iteration.
coverage-bolero-restore duration="30": build-web-console
    #!/usr/bin/env bash
    set -euo pipefail
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" erase
    "${coverage[@]}" run --branch --source=scripts.bolero -m unittest scripts.tests.test_bolero scripts.tests.test_bolero_coverage
    "${coverage[@]}" run --branch -a -m scripts.bolero test restore-installation
    for target in restore-installation-wire restore-installation-storage; do
        "${coverage[@]}" run --branch -a -m scripts.bolero fuzz "${target}" {{ quote(duration) }}
    done
    "${coverage[@]}" run --branch -a -m scripts.bolero qualify
    mkdir -p target/bolero
    "${coverage[@]}" lcov -o target/bolero/python.lcov
    "${coverage[@]}" report --fail-under=80

build-deps: generate-test-onnx download-onnxruntime build-web-console wasm-processor-guests

tests-deps: build-deps build-plexus-format build-test-cli build-paced-simulation build-deadlock-report (install-client-python (cargo_target_dir + "/paced-simulation/wheels"))

build-deadlock-report:
    CARGO_TARGET_DIR={{ cargo_target_dir }} cargo build --package nervix-deadlock --features report-tool --bin nervix-deadlock-report

deadlock-report *args:
    cargo run --quiet --package nervix-deadlock --features report-tool --bin nervix-deadlock-report -- {{ args }}

build-test-cli:
    CARGO_TARGET_DIR={{ cargo_target_dir }} cargo build --package nervix-cli --bin nervix-cli

# Build the runnable drivers and install the native Python package before any scenario starts.
build-paced-simulation: build-paced-simulation-python
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} cargo build --package nervix-paced-simulation

# Build the Python driver's wheel in the selected Rust profile and target directory. The wheel
# is the generated input carried to scenario shards; their install step compiles nothing.
build-paced-simulation-python profile="dev" target_dir=cargo_target_dir:
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/paced-simulation") }}
    uv venv --clear --quiet --python 3.12 "${artifacts}/python"
    rm -rf "${artifacts}/wheels"
    CARGO_TARGET_DIR={{ quote(target_dir) }} uvx --from maturin==1.16.0 maturin build \
        --manifest-path crates/client-python/Cargo.toml --profile {{ quote(profile) }} \
        --interpreter "${artifacts}/python/bin/python" --out "${artifacts}/wheels"
    just cargo_target_dir={{ quote(cargo_target_dir) }} install-paced-simulation-python

# Install only the built wheel and the Python coverage runtime. This also runs after restoring
# the scenario archive, so its shards need neither Rust nor a wheel build.
install-paced-simulation-python:
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/paced-simulation") }}
    wheels=("${artifacts}"/wheels/nervix_client-*.whl)
    if [[ "${#wheels[@]}" != 1 || ! -f "${wheels[0]}" ]]; then
        echo "expected exactly one built Python driver wheel in ${artifacts}/wheels" >&2
        exit 1
    fi
    uv venv --clear --quiet --python 3.12 "${artifacts}/python"
    uv pip install --quiet --python "${artifacts}/python/bin/python" \
        coverage==7.11.0 "${wheels[0]}"
    "${artifacts}/python/bin/python" -c 'import nervix_client'

# Run the unit tests of both paced simulation drivers.
test-paced-simulation *args: test-paced-simulation-python
    cargo test --package nervix-paced-simulation -- {{ args }}

test-paced-simulation-python: build-paced-simulation-python
    {{ quote(cargo_target_dir + "/paced-simulation/python/bin/python") }} -m unittest discover -s examples/paced-simulation/python -p 'test_*.py'

# Deterministic application-open coverage, including refusal and deadline outcomes.
coverage-paced-simulation-python: build-paced-simulation-python
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{ quote(cargo_target_dir + "/paced-simulation") }}
    export COVERAGE_FILE="{{ cargo_target_dir }}/paced-simulation/python.coverage"
    {{ quote(cargo_target_dir + "/paced-simulation/python/bin/python") }} -m coverage run --branch \
        --source=examples/paced-simulation/python,scripts/paced_simulation_coverage \
        -m unittest discover -s examples/paced-simulation/python -p 'test_*.py'
    uvx --from coverage==7.11.0 coverage lcov -o "{{ cargo_target_dir }}/paced-simulation/python.lcov"

# Run the paced simulation's Rust driver against a running node, for example
# `just paced-simulation --server http://127.0.0.1:47391 --ticks 100`.
paced-simulation *args:
    cargo run --release --package nervix-paced-simulation -- {{ args }}

# Run the Python driver through the native package, with the Rust driver's application options.
paced-simulation-python *args:
    just cargo_target_dir={{ quote(cargo_target_dir) }} build-paced-simulation-python release
    {{ quote(cargo_target_dir + "/paced-simulation/python/bin/python") }} examples/paced-simulation/python/paced_simulation.py {{ quote(args) }}

test: tests-deps build-client-jvm-tests build-client-ruby build-client-c-suites
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    # Execution-mode features replace primitives and are valid only inside their runner, and the
    # modes cannot be enabled together. Test the packages that own a mode with ordinary primitives
    # here; `test-shuttle`, `test-loom`, `test-turmoil`, `test-deloxide` and `test-primitives`
    # exercise the modes.
    mode_packages=(
        nervix-client-core
        'nervix-connector*'
        nervix-consensus
        nervix-deadlock
        nervix-dns
        nervix-execution
        nervix-interconnect
        nervix-model-harness
        nervix-paced-simulation
        nervix-primitives
        nervix-rate-limit
        nervix-relay-channel
        nervix-staging-room
        nervix-storage-keys
        nervix-tls
        nervix-scenarios
        nervix-server
        nervix-wasm
    )
    workspace_exclusions=()
    for package in "${mode_packages[@]}"; do
        workspace_exclusions+=(--exclude "${package}")
    done
    # Each invocation is a test runner the owner sizes right before it starts. The scenario suite
    # asks the owner itself for its run slots once it is built.
    {{ test_runner }} "unit tests (workspace)" -- \
        cargo test --all-targets --all-features --workspace "${workspace_exclusions[@]}"
    {{ test_runner }} "unit tests (nervix-server testing)" -- \
        cargo test --lib --features testing --package nervix-server
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    {{ test_runner }} "unit tests (nervix-scenarios)" -- cargo test --all-targets --package nervix-scenarios
    {{ test_runner }} "unit tests (mode packages)" -- cargo test --all-targets \
        --package nervix-client-core \
        --package 'nervix-connector*' \
        --package nervix-consensus \
        --package nervix-deadlock \
        --package nervix-dns \
        --package nervix-execution \
        --package nervix-interconnect \
        --package nervix-model-harness \
        --package nervix-paced-simulation \
        --package nervix-rate-limit \
        --package nervix-relay-channel \
        --package nervix-staging-room \
        --package nervix-storage-keys \
        --package nervix-tls \
        --package nervix-wasm
    {{ test_runner }} "unit tests (nervix-primitives native)" -- \
        cargo test --all-targets --features native --package nervix-primitives
    just test-capability-docs
    just test-turmoil
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-jvm-api-run
    just test-client-suite-actions

# Check capability examples with rustdoc, including runtime exports enabled only for tests.
test-capability-docs: build-web-console
    {{ test_runner }} "capability doctests" -- \
        cargo test --package nervix-server --package nervix-roto --package nervix-vm --package nervix-models \
        --package nervix-consensus --package nervix-interconnect --package nervix-dns --package nervix-recovery \
        --package nervix-simd-kernels --package nervix-client-core \
        --features nervix-server/testing,nervix-client-core/arrow --doc

# Check the caller-independent IPC decoder and its host argument/delivery classification.
test-client-ipc:
    cargo test --package nervix-client-core --features arrow --lib emitter_batch
    cargo test --package nervix-client-host --lib batch

# Check the decoder's typed public contract without building unrelated capability examples.
test-client-ipc-docs:
    cargo test --package nervix-client-core --features arrow --doc

# Collect focused ordinary coverage for the shared IPC decoder and host batch boundary.
coverage-client-ipc output:
    cargo llvm-cov --no-report --package nervix-client-core --package nervix-client-host --features nervix-client-core/arrow --lib -- emitter_batch
    cargo llvm-cov --no-report --package nervix-client-core --package nervix-client-host --features nervix-client-core/arrow --lib -- batch::tests
    cargo llvm-cov report --package nervix-client-core --package nervix-client-host --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }}

# Exercise scenario argument forwarding without compiling or starting dependencies.
test-scenario-arguments:
    python3 -m unittest scripts.tests.test_scenario_arguments

# Qualify the generated inputs and binary archive restored by scenario shards.
test-scenario-shards:
    python3 -m unittest scripts.tests.test_scenario_shards

# Exercise the compiled runner's expected-empty failures; no scenario workload is qualified.
test-scenario-selection-guards binary="" evidence="":
    #!/usr/bin/env bash
    set -euo pipefail
    binary={{ quote(binary) }}
    evidence={{ quote(evidence) }}
    if [[ -z "$binary" ]]; then binary="$(python3 -m scripts.scenario_shards executable)"; fi
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    if [[ -z "$evidence" ]]; then
        evidence="$(mktemp -d {{ quote(cargo_target_dir + "/scenario-selection-guards.XXXXXXXX") }})"
    fi
    python3 -m scripts.scenario_selection_qualification "$binary" "$evidence"

# Prepare the public scenario executable without spending a runtime check's execution budget.
build-scenarios: tests-deps
    cargo test --package nervix-scenarios --test scenarios --no-run

# --input accepts a feature file, directory or quoted glob, relative to the workspace or absolute.
# A selection that executes no scenarios fails, including an empty name, tag or shard filter.
test-scenarios *args: tests-deps test-client-python-api-run
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- {{ quote(args) }}

# Exercise exact window collections through restart, promotion, handoff and restore.
test-window-collection-recovery *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/cluster/window_collection_recovery{,}.feature") }} {{ quote(args) }}

# Measure the same focused recovery paths without building unrelated host bindings.
coverage-window-collection-recovery output *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo llvm-cov --package nervix-scenarios --test scenarios --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- --input {{ quote(justfile_directory() / "tests/features/cluster/window_collection_recovery{,}.feature") }} {{ quote(args) }}

# Exercise the records a correlator holds through owner loss, a crash restart and planned changes.
test-correlator-recovery *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/cluster/correlator_{copy_recovery,restart}.feature") }} {{ quote(args) }}

# Native panics in real server processes: a panic in a detached task, a CPU or blocking job, the
# main thread or an ordinary stop ends the process with one record and a failure status.
test-native-panic *args: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/native_panic.feature {{ quote(args) }}

# Node record cases: tags, detected properties and the record's lifecycle on in-process nodes,
# and the refused start of one server process.
test-node-record *args: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/node_record.feature {{ quote(args) }}

# The memory every server names and the room it shows: Data, available RAM or a control-group limit
# as the tightest bound, a figure no source serves, and cards told apart by their identifiers.
test-memory-room *args: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/memory_room.feature {{ quote(args) }}

# The memory a graph is planned to hold: the figure of every kind of graph node, a memory request and
# its alterations, each partition's share of the branches, the server a figure chooses, the warning
# of a change that does not fit, Kafka partitions that are reported late, and a restore.
test-memory-planning *args: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/memory_planning.feature {{ quote(args) }}

# Per-domain measurements, coverage and connector buffer limits on one or three servers.
test-domain-memory *args: build-deps build-test-cli (test-domain-memory-run "tests/features/cluster/domain_memory.feature" args)

[private]
test-domain-memory-run feature *args:
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(feature) }} {{ quote(args) }}

# The native libraries a node loads before it serves: a node without ONNX Runtime refuses to start,
# a FIPS server refuses a replacement library, and a ready server process's dynamic loader opens
# no library while the node runs an inferencer.
test-native-libraries *args: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/native_libraries.feature {{ quote(args) }}

# Payloads that wait for a data-path permit instead of being refused: every ingestor
# family, the transports kept connected meanwhile, and the planned stop that waits for them.
test-unfolding-backpressure *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/bounded_execution.feature {{ quote(args) }}

# Work the node already accepted that waits for a place in a full worker class: relay slices and
# subscription deliveries, checkpoints, captures and partition moves, committed compilation, and
# the resource store, each seen waiting and then completing once after its class is released.
test-full-queue-waits *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/full_queue_waits.feature {{ quote(args) }}

# Exercise fixed window collection and its sampled-sequence tensor consumer.
test-window-collection-arrays *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/runtime/window_collect_array.feature {{ quote(args) }}

# Complete codec and relay references through the public CLI, against the rules the forms apply.
test-reference-completion *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/tools/cli_reference_completion{,}.feature") }} {{ quote(args) }}

# Complete the collection aggregates of window routes through the public CLI, against each window
# bound and expression position.
test-window-collection-completion *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/tools/cli_window_collection_completion{,}.feature") }} {{ quote(args) }}

# Observe released and installed processor keys through bounded public inspection pages.
test-partition-state-inspection *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/partition_state_inspection{,}.feature") }} {{ quote(args) }}

# Read the state of every kind of entity through its public statements: in key order and in small
# replies, by conditions on the branch key, and while keys move between partitions.
test-state-reads *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/{state_reads_in_key_order,state_table_inspection,state_inspection_continuations,materialized_state_inspection,processor_state_inspection,published_processor_state_inspection,inferencer_state_inspection,wasm_state_inspection,partition_state_inspection}.feature") }} {{ quote(args) }}

# Exercise domain entity metadata through the public command path.
test-entity-labels *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input "{{ justfile_directory() }}/tests/features/runtime/entity_labels.feature" {{ quote(args) }}

# Exercise the storage key document on one and three nodes: derivation, replacement and reporting.
test-storage-keys-scenarios *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input "{{ justfile_directory() }}/tests/features/cluster/storage_keys.feature" {{ quote(args) }}

# Exercise authenticated producer metadata without preparing unrelated host-language drivers.
test-client-producer-metadata *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() + "/tests/features/runtime/{client_producer_metadata,client_producer_metadata}.feature") }} {{ quote(args) }}

# Exercise transport payload facts without unrelated paced client-driver preparation.
test-ingestor-payload *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input 'tests/features/runtime/ingestor_payload*.feature' {{ quote(args) }}

# Exercise unkeyed ingestor rate limits through every public outline on one and three nodes.
test-ingestor-rate-limit *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input 'tests/features/runtime/ingestor_rate_limit.feature' {{ quote(args) }}

# Exercise RATE LIMIT through its owners: the allowance engine, the clause grammar and its
# declaration-driven conformance, the vocabulary, the typed plan and its validation, the broker
# loop's holds, the describe envelope and the console's rows.
test-ingestor-rate-limit-owners: download-onnxruntime build-web-console
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-rate-limit --lib
    cargo test --package nervix-plexus --lib ingestor::
    cargo test --package nervix-plexus --lib canonical_round_trip_tests::
    cargo test --package nervix-models --lib
    cargo test --package nervix-arbitrary --lib
    cargo test --package nervix-server --features testing --lib -- rate_limit runtime::ingestors::connector::read_tests:: describe_output:: registry::validation::connector
    cargo test --package nervix-web-console --bin nervix-web-console create_dialog::ingestor

# Verify payload syntax and declaration-driven completion through the composed Plexus grammar.
test-ingestor-payload-language:
    cargo test --package nervix-plexus --lib semantic_program::tests::payload_
    cargo test --package nervix-plexus --lib client_statement::connector_completion_tests::
    cargo test --package nervix-plexus --lib lexer::tests::the_generators_spell_a_name_like_every_keyword

# Verify current metadata/capability declarations and every keyword-shaped generated name.
test-ingestor-payload-declarations:
    cargo test --package nervix-models --test connectors --features arrow -- --skip bolero
    cargo test --package nervix-arbitrary --lib a_name_spells_every_keyword

# Verify the complete Syslog message handover through the production retention boundary.
test-ingestor-payload-syslog:
    cargo test --package nervix-connector-syslog --lib listener::tests::a_message_hands_over_every_declared_field_and_names_its_peer_position -- --exact

# Qualify this registered handoff owner with package-scoped discovery and both Shuttle runs.
test-ingestor-payload-syslog-shuttle:
    #!/usr/bin/env bash
    set -euo pipefail
    export CARGO_TARGET_DIR="{{ cargo_target_dir }}/shuttle"
    export SHUTTLE_RANDOM_SEED=8601
    python3 - <<'PY'
    import os
    from pathlib import Path
    from scripts import shuttle_checks

    root = Path.cwd()
    inventory = shuttle_checks.parse_inventory((root / shuttle_checks.INVENTORY).read_text())
    package = "nervix-connector-syslog"
    scope = shuttle_checks.Inventory(checks={package: inventory.checks[package]})
    target = Path(os.environ["CARGO_TARGET_DIR"]).resolve()
    target.mkdir(parents=True, exist_ok=True)
    report = Path(os.environ.get("NERVIX_MODEL_EVIDENCE", str(target / "ingestor-payload-syslog.json")))
    raise SystemExit(shuttle_checks.run_checks(
        shuttle_checks.Commands(root), scope, target,
        "listener::tests::shuttle_a_decoded_frame_racing_suspension_is_handed_off_once",
        report=report,
    ))
    PY

# Exercise lazy payload projection, registry admission and scalar retention through their owners.
test-ingestor-payload-owners: download-onnxruntime build-web-console
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --features testing --lib -- ingest_payload --skip bolero
    cargo test --package nervix-server --features testing --lib -- runtime::ingest_metadata::tests:: --skip bolero
    cargo test --package nervix-connector --lib -- ingest_metadata::tests:: --skip bolero

# Password-policy cases use in-process nodes and the native session client.
test-password-credentials *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/password_credentials.feature {{ quote(args) }}

# Build the focused public settings scenario owner separately from its runtime budget.
build-control-plane-settings: build-deps build-plexus-format build-test-cli build-deadlock-report
    cargo test --package nervix-scenarios --test scenarios --no-run

# Check the typed capability and wire-bound owners without building the server graph.
check-operational-settings:
    cargo check --package nervix-models --package nervix-client-wire --features nervix-client-wire/grpc

# Check native per-call opening and client bounds without building the server graph.
check-client-session-open:
    cargo check --package nervix-client-core --features arrow,autocomplete

# Check public control-plane cadence, session bounds, reconnects and forwarding links.
test-control-plane-settings *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/cluster/{control_plane_settings,control_plane_settings}.feature") }} {{ quote(args) }}

# Check the node's capability-derived execution and memory settings through its public surface.
test-execution-capabilities *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/execution_capabilities.feature {{ quote(args) }}

# Exercise retained relay delivery and typed refusal across different node capabilities.
test-relay-capability-delivery *args: build-deps build-codec-tools
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input {{ quote(justfile_directory() / "tests/features/cluster/node_capability_delivery*.feature") }} \
        {{ quote(args) }}

# Public listener bounds use in-process nodes and native HTTP fixtures.
test-listener-bounds *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/runtime/listener_bounds.feature {{ quote(args) }}

# Exercise domain pause recovery with ordinary assets and the shared native tool graph.
test-client-wire-pause-recovery *args: build-deps build-codec-tools
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/runtime/client_wire_pause_recovery.feature {{ quote(args) }}

# Read/poll interaction regressions use in-process nodes and native transport fixtures.
test-ingestor-read-metrics *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/{ingestor_read_metrics,ingestor_read_metrics}.feature") }} {{ quote(args) }}

# Endpoint request outcome regressions use in-process nodes and the public HTTP listener.
test-endpoint-request-metrics *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/{endpoint_request_metrics,endpoint_request_metrics}.feature") }} {{ quote(args) }}

# Declared connector events use the real Redis fixture and native client producers.
test-connector-events *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/connector_events*.feature") }} {{ quote(args) }}

# Exercise retained interaction metrics and the native ingestor owners without client fixtures.
test-ingestor-interactions filter="runtime::ingestors::connector::" *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --features testing --lib {{ quote(filter) }} -- {{ quote(args) }}

# Endpoint declarations and scrapes use in-process nodes and their public listeners.
test-endpoint-heads *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input 'tests/features/runtime/{kinded_endpoint_heads,prometheus_exposition_endpoint}.feature' {{ quote(args) }}

# Qualify all three Prometheus exposition features together (endpoint, emitter, lifecycle) with zero retries.
[positional-arguments]
test-prometheus-exposition *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input {{ quote(justfile_directory() / "tests/features/{runtime/prometheus_exposition_endpoint,runtime/prometheus_exposition_emitter,cluster/prometheus_exposition_lifecycle}.feature") }} \
        --retry 0 "$@"

# Qualify live outward TLS policy without preparing unrelated paced client drivers.
test-outward-tls-policy *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/outward_tls_policy.feature {{ quote(args) }}

# Sign Kafka ingestors and emitters in over TLS with the certificate authority alone, a SCRAM-SHA-512
# password and an OIDC token, without preparing unrelated paced client drivers, on one AWS-LC build:
# `ordinary`, or `fips`, the server's FIPS build, whose librdkafka and the libcurl beneath its OIDC
# token requests run on AWS-LC's FIPS module.
test-kafka-sign-in build="ordinary" *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    ORT_DYLIB_PATH="$({{ scenario_onnxruntime_path_command(build) }})"
    export ORT_DYLIB_PATH
    cargo test --package nervix-scenarios --test scenarios {{ server_build_features(build) }} -- \
        --input {{ quote(justfile_directory() / "tests/features/runtime/kafka_{authentication,tls_resource_mounts}.feature") }} \
        {{ quote(args) }}

server_build_features(build) := if build == "ordinary" { "" } else if build == "fips" { "--features nervix-server/fips" } else { error("the AWS-LC build is ordinary or fips, not " + build) }

scenario_onnxruntime_path_command(build) := if build == "fips" { "bash scripts/require_packaged_onnxruntime.sh" } else { "bash scripts/download_onnxruntime.sh --print-path" }

# Guard Kafka OIDC sign-in when curl opens sockets above FD_SETSIZE.
test-kafka-sign-in-high-fd: build-deps build-plexus-format build-test-cli build-deadlock-report
    python3 scripts/test_kafka_sign_in_high_fd.py

# Exercise the WASM engine settings and guest limits through their server owners: the command
# line, DESCRIBE CLUSTER, DESCRIBE WASM PROCESSOR and the runtime.
test-wasm-engine-owners *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --features testing --lib -- application::cli:: application::cluster_description application::describe_output runtime::runtime_settings runtime::wasm {{ args }}

# Exercise TLS seeds and their command-line round trip through the production settings owner.
test-outward-tls-seeds *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    BOLERO_RANDOM_ITERATIONS=0 cargo test --package nervix-server --features testing --lib -- application::cli:: {{ quote(args) }}

# Check the independent restricted peer's HTTP/2 support without preparing paced drivers.
test-outward-tls-peer *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test harness_liveness -- a_tls_receiver_offering_http2 {{ quote(args) }}

# Exercise the maintained TLS dependency's connection configuration API from a supplied source tree.
test-tls-configuration-source source filter="configuration_refresh" *args:
    cargo test --manifest-path {{ quote(source / "rustls/Cargo.toml") }} --package rustls --no-default-features --features aws_lc_rs,std,tls12 --test api {{ quote(filter) }} {{ quote(args) }}

# Keep the dependency extension usable without std or a selected cryptographic backend.
check-tls-configuration-source source:
    cargo check --manifest-path {{ quote(source / "rustls/Cargo.toml") }} --package rustls --lib --no-default-features --features custom-provider

fmt-tls-configuration-source source:
    cargo fmt --manifest-path {{ quote(source / "rustls/Cargo.toml") }} --package rustls

# Verify licensing policy, request ownership and observations through their production owners.
test-licensing-owners *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --lib -- licensing:: {{ quote(args) }}

# Verify durable transaction refusal projection and the preceding BEGIN through their owners.
test-command-transaction-owners *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --lib application::command_execution::tests:: -- {{ quote(args) }}
    cargo test --package nervix-server --lib application::transaction::tests::process_command_rejects_domain_and_user_creation_inside_a_transaction -- --exact {{ quote(args) }}

# The licensing matrix, the free policy included, uses the native session client.
test-licensing-free *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input "$(pwd)/tests/features/licensing/*.feature" {{ quote(args) }}

# Ephemeral expiry closes the licensing stop gate; a new activation lifts it.
test-licensing-expiry *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/licensing/ephemeral_expiry{,}.feature") }} {{ quote(args) }}

# One- and three-node clusters activate the production smoke-test account against
# licensing.nervix.io and show licensing.dummy enabled. NERVIX_LICENSING_SMOKE_KEY holds the
# account's license key, which no step prints; ordinary runs exclude the scenarios by their tag. The
# sizing owner sizes each Cargo invocation from the machine right before it starts.
test-licensing-production-smoke *args: (run-with-jobs "test-licensing-production-smoke-targets" "" args)

[private]
test-licensing-production-smoke-targets *args: licensing-smoke-key build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/licensing/production_smoke{,}.feature") }} --tags @production_licensing {{ quote(args) }}

# Refuse to build anything for the production smoke test without the account's license key.
[private]
licensing-smoke-key:
    #!/usr/bin/env bash
    set -euo pipefail
    if [[ -z "${NERVIX_LICENSING_SMOKE_KEY:-}" ]]; then
        echo "NERVIX_LICENSING_SMOKE_KEY must hold the production smoke-test account's license key" >&2
        exit 1
    fi

# DESCRIBE LICENSE lists every catalog capability; a license can enable licensing.dummy,
# storage.encryption, each of its external key providers, audit.log and audit.log.streaming on its
# own, and a removed one stays permitted until its own grace ends.
test-licensing-capabilities *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/licensing/{capabilities,storage_encryption,external_key_providers,audit_log}.feature") }} {{ quote(args) }}

# Verify a maintained SSE parser source tree with its dependency-owner regressions.
test-licensing-parser-source source *args:
    cargo test --manifest-path {{ quote(source / "Cargo.toml") }} --lib {{ quote(args) }}

# Verify a production licensing owner directly through an isolated source harness.
test-licensing-owner-source source *args:
    cargo test --manifest-path {{ quote(source / "Cargo.toml") }} --lib {{ quote(args) }}

# Verify licensed leader streams, cursor reconciliation and independent polling through HTTPS.
test-licensing-notifications *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input "$(pwd)/tests/features/licensing/notifications*.feature" {{ quote(args) }}

# Cluster identity, replication and restore checks use the native session client.
test-cluster-identity *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    # Absolute globs keep Cucumber's file walk within the feature directory.
    cargo test --package nervix-scenarios --test scenarios -- --input "$(pwd)/tests/features/runtime/cluster_identity*.feature" {{ quote(args) }}

# Node prerequisite scenarios: join refusals and the leader's judgment of every run, including the
# refusals it keeps while a stopped run stays in gossip, on native nodes and the session client.
test-node-prerequisites *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input "$(pwd)/tests/features/cluster/node_prerequisites.feature" {{ quote(args) }}

# Membership limit scenarios: a node that would exceed the largest membership is refused as it
# joins, on native nodes and the session client.
test-membership-limit *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input "$(pwd)/tests/features/cluster/membership_limit.feature" {{ quote(args) }}

# Verify infrastructure capacities and derived liveness through native nodes and public clients.
test-infrastructure-settings *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input "$(pwd)/tests/features/cluster/infrastructure_settings*.feature" {{ quote(args) }}

# Placement and console scenarios use native nodes and public clients, without paced simulation.
test-partition-placement feature="tests/features/cluster/partition_placement.feature" *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(feature) }} {{ quote(args) }}

# Exercise inherited branch topology through native nodes and Kafka and Pulsar brokers.
test-inherited-partitions *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/inherited_partitions*.feature") }} {{ quote(args) }}

# Exercise local engine admission and CLI settings through public node and REPL interfaces.
test-engine-settings *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/cluster/engine_settings.feature {{ quote(args) }}

# Exercise emitter destination keys and partitions without unrelated client-tool preparation.
test-emitter-destinations *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/emitter_destinations*.feature") }} {{ quote(args) }}

# Exercise Kafka emission, what a stopping emitter's producer still holds and what a kept producer does
# when its broker restarts, without unrelated client-tool preparation.
test-kafka-emission *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/kafka_emission*.feature") }} {{ quote(args) }}

# Exercise Pulsar emission and what an emitter's retained producer does when its broker drops it,
# without unrelated client-tool preparation.
test-pulsar-emission *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/pulsar_emission*.feature") }} {{ quote(args) }}

# Qualify SYSLOG's existing batch outline and exact single-message and singleton-batch bytes.
test-syslog-encoding *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/{emitter_batch_containers,syslog_encoding}.feature") }} --tags '@emitter_batch_syslog or @syslog_encoding' {{ quote(args) }}

# These checks reuse the scenario executable for both embedded nodes and a server process.
test-inferencer-state *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input 'tests/features/runtime/inferencer_state*.feature' {{ quote(args) }}

# Exercise inferencer archive capture and fresh-cluster installation through the public CLI.
test-inferencer-backup *args: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/debug/nervix-cli") }}
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/cluster/inferencer_backup*.feature") }} {{ quote(args) }}

# Inspect inference configuration and state summaries through the public session.
check-inferencer-describe:
    cargo check --package nervix-server --features testing --lib

test-inferencer-describe *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/inferencer_describe*.feature") }} {{ quote(args) }}

# Run every inferencer through admission-time inference: one model run per input batch for every
# route, a refused row failing alone, a route failure's original input, and BATCH models over the
# batch COLLECT FOR releases.
test-inferencer-admission *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/inferencer_admission*.feature") }} {{ quote(args) }}

# Run the inferencer owner tests: the session and its model runs, tensor columns, carried state and
# its publication, and admission through one branch.
test-inferencer-owners filter="runtime::inferencer" *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --features testing --lib {{ quote(filter) }} -- {{ quote(args) }}

# Run the command completion owner tests: the revision barrier, the held answers of a node's record
# and of the leader's view, the exchanges a node keeps open for its barriers, and the reporter.
test-completion-owners filter="application::completion" *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --features testing --lib {{ quote(filter) }} -- {{ quote(args) }}

# Run the processor unit owner tests: its supervisor loop and the heavy steps beside it, its branch
# tasks and restores, its partition moves and its part in a WASM reset.
test-processor-unit-owners filter="runtime::processor_" *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --features testing --lib {{ quote(filter) }} -- {{ quote(args) }}

# Verify inference resource replacement without traversing unrelated features or build artifacts.
test-inferencer-rebinding *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/inferencer_state_rebinding*.feature") }} {{ quote(args) }}

# Follow inferencer state through planned handoffs, owner loss and a graceful cluster stop.
test-inferencer-handoff *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/cluster/inferencer_state_handoff*.feature") }} {{ quote(args) }}

# Give both replicas of a busy stateful inferencer a copy of its state in every publication interval.
test-inferencer-replicas *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/cluster/inferencer_state_replicas*.feature") }} {{ quote(args) }}

# Acknowledge every record a stateful inferencer admits in a batch, before and after an owner loss.
test-inferencer-acknowledgement *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/cluster/inferencer_state_acknowledgement*.feature") }} {{ quote(args) }}

# Inspect materialized relay pages through the native client and in-process cluster.
test-state-inspection *args: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/materialized_state_inspection*.feature") }} {{ quote(args) }}

# Replay one affected state-inspection feature, materialized relay or WASM processor state, without
# unrelated binding/tool preparation.
test-state-inspection-feature feature *args: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(feature) }} {{ quote(args) }}

# Verify typed materialized-state diagnostics without preparing unrelated host-language suites.
test-state-inspection-diagnostics: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test harness_liveness -- materialized_state_diagnostics

# Existing Row owner tests qualify the shared column writer without unrelated tool builds.
test-client-row-encoding filter="subscription_row::tests" *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --features testing,benchmarks --lib {{ quote(filter) }} -- {{ quote(args) }}

# Exercise processor and generator partition ownership through the public interface.
test-processor-partitions *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/runtime/processor_partitions.feature {{ quote(args) }}

# Emitter instances against the Kafka test broker, on one and three in-process nodes.
test-emitter-instances *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/runtime/emitter_instances.feature {{ quote(args) }}

# Observe emitter outcomes through public sessions and the owning node's metric endpoint.
test-emitter-outcomes *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/*.feature") }} --tags '@emitter_outcomes' {{ quote(args) }}

# Verify emitter outcome owners and the established interaction instrumentation in isolation.
test-emitter-outcome-owners *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --features testing --lib metrics::connector {{ quote(args) }}
    cargo test --package nervix-server --features testing --lib runtime::emitter_publishing::tests::interaction_metrics {{ quote(args) }}
    cargo test --package nervix-server --features testing --lib runtime::emitter_record_writes {{ quote(args) }}
    cargo test --package nervix-server --features testing --lib runtime::emitter_lost_in_flight {{ quote(args) }}
    cargo test --package nervix-server --features testing --lib runtime::emitter_task::tests::emitter_outcomes {{ quote(args) }}
    cargo test --package nervix-server --features testing --lib runtime::shared_clients::tests {{ quote(args) }}

# Observe batching through the public session and the owning node's metric endpoint.
test-emitter-batch-metrics *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/{emitter_batch_metrics,emitter_batch_metrics}.feature") }} {{ quote(args) }}

# Native measurements keep their existing real transport and payload assertions.
test-emitter-native-metrics *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/{client_emitters,emitter_batch_databases,http_emitter,iceberg_emission,otel_export_retries}.feature") }} --tags '@emitter_payload_observations' {{ quote(args) }}

# Complete batch values and explicit sensitivity leakage through one- and three-node public graphs.
build-emitter-batch-boundaries: build-deps
    cargo test --package nervix-scenarios --test scenarios --no-run

test-emitter-batch-boundaries *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input 'tests/features/runtime/{emitter_batch_containers,sensitive_data}.feature' \
        --name 'ON EMITTING BATCH maps, wraps and expands the array of member values|Sensitive external emission requires explicit leakage' \
        {{ quote(args) }}

# Exercise NATS authentication through real brokers and one-/three-node public graphs.
test-nats-authentication *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/runtime/nats_authentication.feature {{ quote(args) }}

# Exercise node clock delivery without preparing unrelated client drivers or CLI fixtures.
test-domain-clock-delivery *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input tests/features/runtime/domain_clock_delivery_attachment.feature {{ quote(args) }}

# Qualify request-based command progress and clock attachment with in-process node prerequisites.
test-progress-qualification *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input 'tests/features/{cluster/application_progress,cluster/interconnect_health,runtime/domain_clock_delivery_attachment}.feature' \
        {{ quote(args) }}

# Run the native-client and CLI foreign-reference witnesses with only the tools they start.
test-client-foreign-execution: (test-client-recovery-witnesses "client-foreign-execution" "(A native command|The CLI) recovers its own execution after a foreign command reply")

# Run the native-client and CLI reply-kind witnesses with only the tools they start.
test-client-reply-kind: (test-client-recovery-witnesses "client-reply-kind" "(A native command|The CLI) recovers its own execution after a reply of another kind")

# Its output stays under the target directory's `witnesses` folder.
# Run the four one- and three-node native-client and CLI outlines `name` selects, with their tools.
test-client-recovery-witnesses witnesses name: build-web-console download-onnxruntime build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    mkdir -p {{ quote(cargo_target_dir + "/" + witnesses) }}
    output="$(mktemp {{ quote(cargo_target_dir + "/" + witnesses + "/run.XXXXXXXX.log") }})"
    result=0
    cargo test --package nervix-scenarios --test scenarios -- --name {{ quote(name) }} --retry 0 | tee "$output" || result=$?
    python3 - "$output" {{ quote(witnesses) }} <<'PY'
    import re
    import sys
    from pathlib import Path
    output = re.sub(r"\x1b\[[0-9;]*m", "", Path(sys.argv[1]).read_text())
    counts = re.findall(r"^(\d+) scenarios?(?: \(|$)", output, re.MULTILINE)
    if counts != ["4"]:
        raise SystemExit(f"{sys.argv[2]} witnesses must execute four scenarios; reported counts: {counts}")
    PY
    exit "$result"

# Exercise real native/CLI restores through a bounded reply-corrupting peer without preparing
# unrelated simulation drivers. The ordinary scenario runner and its lifecycle stay in charge.
test-restore-codec-replies *args: build-deps build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    mkdir -p {{ quote(cargo_target_dir + "/restore-codec-replies") }}
    restore_codec_log="$(mktemp {{ quote(cargo_target_dir + "/restore-codec-replies/run.XXXXXX.log") }})"
    cargo test --package nervix-scenarios --test scenarios -- --tags @client_restore_codec_rejection {{ quote(args) }} 2>&1 | tee "$restore_codec_log"
    python3 - "$restore_codec_log" <<'PY'
    import re
    import sys
    from pathlib import Path
    output = re.sub(r"\x1b\[[0-9;]*m", "", Path(sys.argv[1]).read_text())
    counts = re.findall(r"^(\d+) scenarios?(?: \(|$)", output, re.MULTILINE)
    if counts != ["8"]:
        raise SystemExit(f"restore reply witnesses must execute eight scenarios; reported counts: {counts}")
    PY

# Exercise later archive failures after a completed restore lost its answer, using only the
# tools these native/CLI cases start and requiring all four topology/client examples.
test-restore-attempt-history *args: build-deps build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    mkdir -p {{ quote(cargo_target_dir + "/restore-attempt-history") }}
    restore_history_log="$(mktemp {{ quote(cargo_target_dir + "/restore-attempt-history/run.XXXXXX.log") }})"
    cargo test --package nervix-scenarios --test scenarios -- --tags @client_restore_uncertainty {{ quote(args) }} 2>&1 | tee "$restore_history_log"
    python3 - "$restore_history_log" <<'PY'
    import re
    import sys
    from pathlib import Path
    output = re.sub(r"\x1b\[[0-9;]*m", "", Path(sys.argv[1]).read_text())
    counts = re.findall(r"^(\d+) scenarios?(?: \(|$)", output, re.MULTILINE)
    if counts != ["4"]:
        raise SystemExit(f"restore attempt witnesses must execute four scenarios; reported counts: {counts}")
    PY

# Exercise restore reply validation through the native client and CLI on one and three nodes.
# These cases start no paced driver or diagnostic report subprocess.
test-client-restore-reply: build-web-console download-onnxruntime build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/client_restore_reply_validation.feature \
        --retry 0

# Prepare codec checks separately so compilation has its own bounded phase.
build-codec-parser-heads:
    cargo test --package nervix-plexus --test kinded_codec_heads --no-run

# Collect the complete codec-head parser and canonical-renderer assertions as ordinary coverage.
coverage-codec-heads output="target/codec-heads.lcov":
    cargo llvm-cov --package nervix-plexus --test kinded_codec_heads --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }}

# Unify the native tool graph so each shared vocabulary dependency is prepared once.
build-codec-tools:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} cargo build --package nervix-plexus-format --bin nervix-plexus-format --package nervix-cli --bin nervix-cli --package nervix-deadlock --features nervix-deadlock/report-tool --bin nervix-deadlock-report

# Prepare the ordinary assets and tools the codec public scenarios execute.
build-codec-heads: generate-test-onnx download-onnxruntime build-web-console wasm-processor-guests build-codec-tools
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios --no-run

# Public codec-head inspection and completion through the real native session and CLI.
test-codec-heads: (test-codec-scenarios (justfile_directory() + "/tests/features/runtime/kinded_codec_heads.feature"))

# Qualify endpoint and codec heads together with processor/emitter body acknowledgement modes.
[positional-arguments]
test-kinded-heads *args: build-codec-heads
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input {{ quote(justfile_directory() / "tests/features/runtime/{kinded_endpoint_heads,kinded_codec_heads,acknowledgement_clause}.feature") }} \
        --retry 0 "$@"

# Exercise CLI stream recovery and terminal endings without unrelated client probes.
test-cli-streams *args: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/tools/cli_session*.feature") }} --tags '@cli_stream_termination or @cli_stream_recovery' {{ quote(args) }}

# Observe interactive output without sending keys to wake the prompt or preparing unrelated guests.
test-cli-repl tags="@cli_repl_output" *args: build-web-console download-onnxruntime build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/tools/cli_session*.feature") }} --tags {{ quote(tags) }} {{ quote(args) }}

# Select codec round trips or browser cases with the same ordinary runner and prepared tools.
test-codec-scenarios input *args: build-codec-heads
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input {{ quote(input) }} --retry 0 {{ quote(args) }}

# Qualify the real failed-step after hook; deliberate Cucumber failures stay failures.
# This supervision check has its own verdict, outside ordinary coverage reports.
test-backup-cut-cleanup: build-deps build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/debug/nervix-cli") }}
    evidence="$(mktemp -d {{ quote(cargo_target_dir + "/backup-cut-cleanup.XXXXXXXX") }})"
    # Reuse the ordinary scenario build in CI without mixing qualification profiles into it.
    instrumentation="$(CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/llvm-cov-target") }} cargo llvm-cov show-env --sh)"
    eval "$instrumentation"
    export LLVM_PROFILE_FILE="$evidence/qualification-%p-%m.profraw"
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/llvm-cov-target") }} \
        cargo test --package nervix-scenarios --test scenarios --no-run --message-format=json > "$evidence/build.jsonl"
    python3 -m scripts.backup_cut_cleanup "$evidence"

# Qualify ten consecutive three-node native metadata restores, retaining every attempt without retries.
test-native-metadata-restore-repeat: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    evidence_root={{ quote(cargo_target_dir + "/native-metadata-restore") }}
    mkdir -p "$evidence_root"
    attempt=$(mktemp -d "$evidence_root/run.XXXXXXXX")
    git rev-parse HEAD > "$attempt/source-revision.txt"
    git diff HEAD -- > "$attempt/source.patch"
    for repetition in {1..10}; do
        log="$attempt/repetition-$repetition.log"
        status=0
        cargo test --package nervix-scenarios --test scenarios -- \
            --input tests/features/cluster/backup_metadata.feature \
            --name '^Native lifecycle and Kafka metadata above the bulk budget on 3 nodes restore exactly$' \
            --retry 0 > "$log" 2>&1 || status=$?
        if [[ -f tests/logs/scenarios.log ]]; then
            cp tests/logs/scenarios.log "$attempt/repetition-$repetition-scenarios.log"
        fi
        if [[ "$status" != 0 ]] || ! rg -q '^1 scenario \(1 passed\)$' "$log"; then
            cat "$log"
            printf 'Native metadata restore repetition %s failed; evidence: %s\n' "$repetition" "$attempt" >&2
            exit 1
        fi
        printf 'Native metadata restore repetition %s/10 passed\n' "$repetition"
    done
    printf '10 consecutive three-node scenarios passed with retry 0\n' > "$attempt/completion.txt"
    printf 'Native metadata restore qualification complete; evidence: %s\n' "$attempt"

# Replay a compiled scenario binary, including a saved pre-fix reproducer, without rebuilding it.
[positional-arguments]
test-scenarios-binary binary *args: download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    exec "$@"

# Replay a compiled unit-test executable against its frozen source without a Cargo rebuild.
[positional-arguments]
test-unit-binary binary *args:
    #!/usr/bin/env bash
    set -euo pipefail
    exec "$@"

# Replay a compiled ONNX inspection owner with an explicit runtime library.
test-onnx-owner-binary binary library *args:
    ORT_DYLIB_PATH={{ quote(library) }} {{ quote(binary) }} {{ quote(args) }}

# Prepare diagnostic scenario executables for a supervised public replay.
build-diagnostic-scenarios selection: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    case {{ quote(selection) }} in
        deloxide|deloxide-order|deloxide-stress) ;;
        *) echo "expected deloxide, deloxide-order or deloxide-stress" >&2; exit 2 ;;
    esac
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/deloxide") }} cargo test --no-run --package nervix-server --features {{ quote("testing," + selection) }} --lib
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/deloxide") }} cargo test --no-run --package nervix-scenarios --features {{ quote(selection) }} --test scenarios

# Reproduce a focused public scenario in one diagnostic selection, with the same prerequisites
# as the complete lane. This does not replace the lane's inventory and evidence qualification.
test-diagnostic-scenarios selection feature *args: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    case {{ quote(selection) }} in
        deloxide|deloxide-order|deloxide-stress) ;;
        *) echo "expected deloxide, deloxide-order or deloxide-stress" >&2; exit 2 ;;
    esac
    diagnostic_feature="$(realpath -- {{ quote(feature) }})"
    if [[ ! -f "$diagnostic_feature" ]]; then
        echo "expected an existing feature file" >&2
        exit 2
    fi
    # A glob component makes Cucumber walk the containing directory and match this exact file.
    diagnostic_input="${diagnostic_feature%/*}/{${diagnostic_feature##*/}}"
    diagnostic_attempts={{ quote(cargo_target_dir + "/deloxide/focused/" + selection) }}
    mkdir -p "$diagnostic_attempts"
    diagnostic_attempt="$(mktemp -d "$diagnostic_attempts/run.XXXXXX")"
    export NERVIX_DEADLOCK_EVIDENCE_DIRECTORY="${NERVIX_DEADLOCK_EVIDENCE_DIRECTORY:-$diagnostic_attempt/evidence}"
    mkdir -p "$NERVIX_DEADLOCK_EVIDENCE_DIRECTORY"
    echo "diagnostic scenario attempt: $diagnostic_attempt"
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/debug/nervix-cli") }}
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/debug/nervix-deadlock-report") }}
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/deloxide") }} cargo test --package nervix-scenarios --features {{ quote(selection) }} --test scenarios -- --input "$diagnostic_input" {{ quote(args) }} 2>&1 | tee "$diagnostic_attempt/scenarios.log"
    if ! rg --quiet '^[1-9][0-9]* scenarios?([ (]|$)' "$diagnostic_attempt/scenarios.log"; then
        echo "diagnostic scenario selection executed no scenarios" >&2
        exit 1
    fi

# Run focused harness regressions against a diagnostic build without changing its execution mode.
test-diagnostic-harness selection *args: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    case {{ quote(selection) }} in
        deloxide|deloxide-order|deloxide-stress) ;;
        *) echo "expected deloxide, deloxide-order or deloxide-stress" >&2; exit 2 ;;
    esac
    harness_attempts={{ quote(cargo_target_dir + "/deloxide/focused/" + selection) }}
    mkdir -p "$harness_attempts"
    harness_attempt="$(mktemp -d "$harness_attempts/harness.XXXXXX")"
    echo "diagnostic harness attempt: $harness_attempt"
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/deloxide") }} cargo test --package nervix-scenarios --features {{ quote(selection) }} --test harness_liveness -- {{ quote(args) }} 2>&1 | tee "$harness_attempt/harness.log"
    if ! rg --quiet '^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;' "$harness_attempt/harness.log"; then
        echo "diagnostic harness selection completed no tests or ignored selected tests" >&2
        exit 1
    fi

# Run focused library owners in a diagnostic selection and qualify their retained process evidence.
test-diagnostic-lib selection test *args: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    case {{ quote(selection) }} in
        deloxide|deloxide-order|deloxide-stress) ;;
        *) echo "expected deloxide, deloxide-order or deloxide-stress" >&2; exit 2 ;;
    esac
    library_attempts={{ quote(cargo_target_dir + "/deloxide/focused/" + selection) }}
    mkdir -p "$library_attempts"
    library_attempt="$(mktemp -d "$library_attempts/library.XXXXXX")"
    export NERVIX_DEADLOCK_EVIDENCE_DIRECTORY="${NERVIX_DEADLOCK_EVIDENCE_DIRECTORY:-$library_attempt/evidence}"
    if [[ -e "$NERVIX_DEADLOCK_EVIDENCE_DIRECTORY" ]] && { [[ ! -d "$NERVIX_DEADLOCK_EVIDENCE_DIRECTORY" ]] || [[ -n "$(ls -A -- "$NERVIX_DEADLOCK_EVIDENCE_DIRECTORY")" ]]; }; then
        echo "diagnostic library evidence directory must be empty" >&2
        exit 2
    fi
    mkdir -p "$NERVIX_DEADLOCK_EVIDENCE_DIRECTORY"
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    echo "diagnostic library attempt: $library_attempt"
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/deloxide") }} cargo test --package nervix-server --features {{ quote("testing," + selection) }} --lib -- --exact {{ quote(test) }} {{ quote(args) }} 2>&1 | tee "$library_attempt/library.log"
    if ! rg --quiet '^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;' "$library_attempt/library.log"; then
        echo "diagnostic library selection completed no tests or ignored selected tests" >&2
        exit 1
    fi
    shopt -s nullglob
    library_evidence=("$NERVIX_DEADLOCK_EVIDENCE_DIRECTORY"/deadlock-*.rkyv)
    if [[ ${#library_evidence[@]} -eq 0 ]]; then
        echo "diagnostic library selection retained no process evidence" >&2
        exit 1
    fi
    for evidence_file in "${library_evidence[@]}"; do
        {{ quote(cargo_target_dir + "/debug/nervix-deadlock-report") }} qualify "$evidence_file"
    done

# Focused kernel tests: every SIMD level the host supports and the forced scalar fallback,
# beside the crate's doctests.
test-simd-kernels *args:
    cargo test --package nervix-simd-kernels -- {{ args }}

# Focused columnar admission kernel and vocabulary tests.
test-admission-kernels *args:
    cargo test --package nervix-simd-kernels --lib -- {{ args }}
    cargo test --package nervix-models --lib -- {{ args }}

bench-window-admission *args:
    cargo bench --package nervix-simd-kernels --bench window_admission -- {{ args }}

# Measure admitting a window's retained rows into its distinct, quantile and top-k pane sketches,
# from a new pane for every row to a thousand rows per pane.
bench-window-sketches *args: build-web-console
    cargo bench --package nervix-server --bench window_sketches --features benchmarks -- {{ args }}

# Measure complete retained collection emissions at 64 and 4,096 rows.
bench-window-collection *args: build-web-console
    cargo bench --package nervix-server --bench window_collection --features benchmarks -- {{ args }}

# Measure admitting rows that each carry an acknowledgement root into a window and stepping past
# them, at 64 and 4,096 rows per batch.
bench-window-row-admission *args: build-web-console
    cargo bench --package nervix-server --bench window_row_admission --features benchmarks -- {{ args }}

# Measure the checked integer SIMD kernels beside the lane loop they replaced, over one 1,024-lane
# run each. Extra arguments are forwarded to Criterion.
bench-checked-lanes *args:
    cargo bench --package nervix-simd-kernels --bench checked_lanes -- {{ args }}

# Compare constant division at every width with scalar reciprocal and checked lane loops.
bench-constant-division *args:
    cargo bench --package nervix-simd-kernels --bench constant_division -- {{ args }}

# Compare the byte-class scans and the XML character check with the scalar loops they replaced.
bench-byte-classes *args:
    cargo bench --package nervix-simd-kernels --bench byte_classes -- {{ args }}

bench-byte-classes-x86-64-v3 *args:
    CARGO_TARGET_DIR="{{ cargo_target_dir }}/simd-kernels-x86-64-v3" RUSTFLAGS="-C target-cpu=x86-64-v3" cargo bench --package nervix-simd-kernels --bench byte_classes -- {{ args }}

# Measure RFC 6587 stream framing over a mebibyte of frames read in a connection's 8 KiB reads.
bench-syslog-framing *args:
    cargo bench --package nervix-connector-syslog --bench stream_framing --features benchmarks -- {{ args }}

# Measure folding one acknowledgement batch's Kafka positions to each partition's latest offset and
# a rejection's to each partition's earliest message, over repeated and distinct partitions.
bench-kafka-offsets *args:
    cargo bench --package nervix-connector-kafka --bench partition_offsets --features benchmarks -- {{ args }}

bench-constant-division-x86-64-v3 *args:
    CARGO_TARGET_DIR="{{ cargo_target_dir }}/simd-kernels-x86-64-v3" RUSTFLAGS="-C target-cpu=x86-64-v3" cargo bench --package nervix-simd-kernels --bench constant_division -- {{ args }}

# The same measurement built for the x86-64-v3 payload the Docker image ships, in its own target
# directory: the lane loop compiles for AVX2 as the payload's does, and the kernels still select
# their level from the CPU at run time.
bench-checked-lanes-x86-64-v3 *args:
    CARGO_TARGET_DIR="{{ cargo_target_dir }}/simd-kernels-x86-64-v3" RUSTFLAGS="-C target-cpu=x86-64-v3" cargo bench --package nervix-simd-kernels --bench checked_lanes -- {{ args }}

test-admission-runtime *args: download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-server --features testing --lib -- {{ args }}

# Explore one runtime owner without unrelated inventory packages. The complete inventory,
# completion and nondeterminism gate remains test-shuttle in CI.
test-runtime-shuttle check: download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/shuttle") }} SHUTTLE_TRACE_DIR={{ quote(cargo_target_dir + "/shuttle-failures/nervix-server/" + check) }} cargo test --package nervix-server --features shuttle --lib {{ quote(check) }} -- --exact --nocapture --test-threads=1

# Explore one registered runtime model with its production harness. The complete inventory and
# weakening/replay qualification remain test-loom and test-loom-qualification in CI.
test-runtime-loom check:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{ quote(cargo_target_dir + "/loom-owner-checks") }}
    checkpoint_dir="$(mktemp -d {{ quote(cargo_target_dir + "/loom-owner-checks/run.XXXXXX") }})"
    printf 'Loom owner checkpoint directory: %s\n' "$checkpoint_dir"
    LOOM_CHECKPOINT_FILE="$checkpoint_dir/checkpoint.json" LOOM_CHECKPOINT_INTERVAL=1 cargo test --profile loom --package nervix-server --features loom --lib {{ quote(check) }} -- --exact --nocapture --test-threads=1

# Exercise committed runtime timings and local capacities through the public interface.
test-runtime-settings *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/cluster/runtime_settings{,}.feature") }} {{ quote(args) }}

# Collect the focused public settings scenarios into the ordinary Rust coverage profile.
# Reset counters with coverage-clean-profiles before a fresh collection; this selector appends.
coverage-runtime-settings output="target/runtime-settings.lcov" *args: build-deps build-plexus-format
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    just coverage-cli-binary
    just coverage-deadlock-report-binary
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-deadlock-report") }}
    install -m 755 {{ quote(cargo_target_dir + "/debug/nervix-plexus-format") }} {{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-plexus-format") }}
    cargo llvm-cov --no-clean --package nervix-scenarios --test scenarios --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- --input {{ quote(justfile_directory() / "tests/features/cluster/runtime_settings{,}.feature") }} {{ quote(args) }}

# Focused ordinary-mode regressions for runtime owners.
test-runtime *args: build-web-console wasm-processor-guests download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-server --features testing --lib -- {{ args }}

# Measure established row publication and immutable captures with bounded allocation evidence.
bench-materialized-state: build-web-console wasm-processor-guests download-onnxruntime bench-materialized-state-bodies

bench-materialized-state-bodies:
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-server --features testing --lib materialized_owner_cost -- --ignored --nocapture

# Measure the owner's record application and the window's publication while state inspection
# reads them near the session reply bound, with and without the concurrent pages.
bench-state-inspection: build-web-console wasm-processor-guests download-onnxruntime bench-state-inspection-bodies

bench-state-inspection-bodies:
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-server --features testing --lib state_inspection_cost -- --ignored --nocapture

# Measure the endpoint's actual request routing and per-thread allocations on the same host.
bench-endpoint-routing: build-web-console download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-server --features testing,benchmarks --lib endpoint_routing_cost -- --ignored --nocapture

test-endpoint-intake *args: build-web-console download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-server --features testing --lib -- {{ args }}

test-web-console *args:
    CARGO_TARGET_DIR={{ cargo_target_dir }} cargo test --package nervix-web-console --bin nervix-web-console -- {{ args }}

test-harness-liveness *args: tests-deps
    cargo test --package nervix-scenarios --test harness_liveness -- {{ args }}

# Exercise command-probe causality through its ordinary owner and the server's assets.
test-command-probes *args: build-web-console wasm-processor-guests download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test harness_liveness -- command_probe_tests {{ quote(args) }}

# Exercise the two committed-batch recovery fixtures through the in-process cluster.
test-command-recovery-scenarios: build-web-console wasm-processor-guests download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/client_wire_failures.feature \
        --tags '@client_wire_transaction_batch_finalization_recovery or @client_wire_applying_probe_recovery' \
        --retry 0

# Exercise list fields of every schemaful wire format through the in-process cluster: AVRO item
# types, list-element ENCODE rules and the refusals of lists a wire type cannot carry.
[positional-arguments]
test-wire-schema-lists *args: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/wire_schema_lists.feature "$@"

# Convert lists with AS and TRY_CAST through the in-process cluster: element and container
# conversions, failed rows, conditional arms, an inferencer input and the refused conversions.
[positional-arguments]
test-list-conversions *args: build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/list_conversions.feature "$@"

# Manage cluster accounts through the web console's Users panel on in-process one- and
# three-node clusters, across independent operator tabs, transactions, failover and recovery.
[positional-arguments]
test-users-panel *args: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input "$PWD/tests/features/web-console/users_panel.feature" "$@"

# Create domains, users and resources through the web console's popup forms on in-process one- and
# three-node clusters, with rejected, queued, recovered and pending submissions, and with only the
# in-process server's prerequisites.
[positional-arguments]
test-visual-create *args: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input "$PWD/tests/features/web-console/visual_create{,}.feature" "$@"

# Create ingestors through the web console's visual form on in-process one- and three-node clusters,
# their RATE LIMIT rows included.
[positional-arguments]
test-visual-create-ingestor *args: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input "$PWD/tests/features/web-console/visual_create_ingestor{,}.feature" "$@"

# Create window processors and correlators through the web console's visual forms on in-process
# one- and three-node clusters, with only the in-process server's prerequisites.
[positional-arguments]
test-visual-window-correlator *args: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/web-console/visual_create_window_correlator.feature "$@"

# Create generators, inferencers and WASM processors through the web console's visual forms on
# in-process one- and three-node clusters, with only the in-process server's prerequisites.
[positional-arguments]
test-visual-generator-inferencer-wasm *args: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/web-console/visual_create_generator_inferencer_wasm.feature "$@"

# Run the server's owner tests of the placement-member rule: registry validation, REPL completion
# and the typed choices that share it, with the rest of the placement and choice-query tests.
[positional-arguments]
test-placement-members *args: build-web-console download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --features testing --lib -- placement configured_choices "$@"

# Create placement rules, use the contextual create actions and build a complete graph in one
# transaction through the web console's visual forms on in-process one- and three-node clusters,
# with only the in-process server's prerequisites.
[positional-arguments]
test-visual-placement-graph *args: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input "$PWD/tests/features/web-console/visual_create_{placement,graph}.feature" "$@"

# Exercise coordinated WASM guest-state resets through in-process nodes: the RESET statement on the
# session's active domain, its retries and refusals, and the operator and guest-requested resets.
[positional-arguments]
test-wasm-state-reset *args: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/wasm_state_reset.feature "$@"

# Hold every node's state-read memory full while WASM guests run on in-process one- and three-node
# clusters: a new branch's guest waits for room and holds its input back while a running branch
# keeps going, then continues and loses nothing once the memory is released.
[positional-arguments]
test-wasm-guest-memory *args: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/wasm_guest_memory.feature "$@"

# Measure the WASM guest memory charge through the configured compiler cache: the WASM host's unit
# and integration tests, the server's WASM owner tests with an ownership move's restore proof, and
# the public scenario that holds every node's state-read memory full.
coverage-wasm-guest-memory output: coverage-clean-profiles build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov --no-report --package nervix-wasm --lib --tests
    cargo llvm-cov --no-report --package nervix-server --features testing --lib -- runtime::wasm runtime::state_replication::wasm_processor_state
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/wasm_guest_memory.feature") }} --retry 0
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }}

# Verify every processor/emitter acknowledgement clause through public CREATE and SHOW CREATE.
[positional-arguments]
test-acknowledgement-clauses *args: generate-test-onnx download-onnxruntime build-web-console wasm-processor-guests build-test-cli
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/acknowledgement_clause.feature \
        --tags @acknowledgement_clause --retry 0 "$@"

# Exercise explicit COMMIT outcome recovery and a recorded failed prefix through in-process nodes.
test-explicit-commit-recovery: build-web-console wasm-processor-guests download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- \
        --input {{ quote(justfile_directory() / "tests/features/runtime/{explicit_commit_recovery,plexus_transactions}.feature") }} \
        --tags '@explicit_commit_recovery or @transaction_failed_resume' \
        --retry 0

# Exercise upload identity conflicts and retained completion through the public session API.
test-resource-upload-identity-scenarios: build-web-console wasm-processor-guests download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/cluster/resource_describe.feature \
        --name 'Upload retry reports one assigned version|An upload whose installing call loses its reply reports its one assigned version' \
        --retry 0

# Exercise multi-span cluster durations with only the in-process server's prerequisites.
test-cluster-duration-scenarios: build-web-console wasm-processor-guests download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/cluster/cluster_parameters.feature \
        --tags @multi_span_cluster_duration --retry 0

# Exercise cluster parameter completion and the refusal of a repeated parameter through the
# session protocol and the Rust client, with only the in-process server's prerequisites.
test-cluster-parameter-completion-scenarios: build-web-console wasm-processor-guests download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/cluster/cluster_parameters.feature \
        --tags @cluster_parameter_completion --retry 0

# Check external dependency startup and observation, including fresh Pulsar namespace readiness.
test-environment *args:
    cargo test --package nervix-test-environment {{ args }}

# Measure the domain lifecycle owners for a patch confined to them, through the configured compiler
# cache: the START command and its consensus write, the transaction queue refusal and planner, and
# the session impact codec, by their unit tests and the server's application and registry tests
# that run a START or a transaction.
coverage-domain-lifecycle output: coverage-clean-profiles download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov --no-report --package nervix-consensus --package nervix-models --package nervix-arbitrary --package nervix-client-wire --lib
    cargo llvm-cov --no-report --package nervix-server --features testing --lib -- application::domain_start application::domain_lifecycle application::command_execution application::start_placement application::transaction registry::transaction
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }}

# Measure native consensus transport regressions through the configured compiler cache.
coverage-consensus output *args:
    cargo llvm-cov --no-clean --package nervix-consensus --features testing --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ args }}

# Measure focused partition decisions, immutable origins and current snapshot/wire owners.
coverage-partitioning output *args: download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov --no-clean --package nervix-server --package nervix-models --package nervix-interconnect --package nervix-backup --package nervix-branches --features nervix-server/testing --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ quote(args) }}

# Measure the WASM guest-state description owners through the configured compiler cache: the guest
# protocol, SDK and host, the vocabulary, the page operation and the session wire with their unit
# tests and properties, the server's render and WASM lifecycle unit tests, and the public
# guest-state description scenarios on one and three nodes, which reach the owner page operation.
coverage-wasm-state-description output: coverage-clean-profiles build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov --no-report --package nervix-wasm-protocol --package nervix-wasm-sdk --package nervix-wasm --package nervix-models --package nervix-interconnect --package nervix-client-wire --lib --tests
    cargo llvm-cov --no-report --package nervix-server --features testing --lib -- runtime::wasm_state_description runtime::wasm_processor
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/runtime/wasm_state_description.feature") }} --retry 0
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }}

# Measure the frame bounds of forwarded client producers and consumers through the configured
# compiler cache: the server's client producer and consumer unit tests and frame properties, and the
# public scenarios that forward a producer and a consumer between nodes whose relay bounds differ,
# which reach both ends of a producer link and a consumer stream. Workspace artifacts are cleaned
# first, because the report reads every instrumented binary in the target directory, and one an
# earlier build left would add the line counters of the source it was built from.
coverage-client-link-frames output: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --package nervix-server --features testing --lib -- application::client_producers application::client_consumers
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "tests/features/cluster/client_link_frame_bounds.feature") }} --retry 0
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }}

# Measure the Rust client library's unit tests, for a patch confined to it, through the configured
# compiler cache.
coverage-client-core output *args:
    cargo llvm-cov --no-clean --package nervix-client-core --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ args }}

# Measure the session wire codec's unit tests and the gRPC and WebSocket sessions that carry its
# frames, for a patch confined to it, through the configured compiler cache.
coverage-client-wire output *args:
    cargo llvm-cov --no-clean --package nervix-client-wire --all-features --all-targets --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ args }}

# Measure selected console request-owner regressions without running unrelated browser tests.
coverage-web-console output *args:
    cargo llvm-cov --package nervix-web-console --bin nervix-web-console --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ quote(args) }}

# Keep the codegen-unit objects of the console's unoptimized test build in a target directory of
# their own and print each object's `.debug_str` size, largest first. These are the debug names the
# linker merges, which a create form multiplies when its view is not erased at its boundary. The
# build is not incremental, so its codegen units are partitioned as CI's are.
measure-web-console-debug-strings target_dir=(cargo_target_dir + "/web-console-debug-strings"):
    #!/usr/bin/env bash
    set -euo pipefail
    export CARGO_TARGET_DIR={{ quote(target_dir) }}
    export CARGO_INCREMENTAL=0
    llvm_bin="$(rustc --print sysroot)/lib/rustlib/$(rustc -vV | sed -n 's/^host: //p')/bin"
    if [[ -d "${CARGO_TARGET_DIR}" ]]; then
        find "${CARGO_TARGET_DIR}" -type f -name 'nervix_web_console-*.rcgu.o' -delete
    fi
    # The objects lie beside the executable among its build unit's results, which Cargo names.
    executable="$(cargo rustc --package nervix-web-console --bin nervix-web-console --profile test \
        --message-format=json-render-diagnostics -- -C save-temps | python3 -c '
    import json
    import sys

    for line in sys.stdin:
        message = json.loads(line)
        if message.get("reason") != "compiler-artifact":
            continue
        if message.get("executable"):
            print(message["executable"])
    ')"
    for object in "$(dirname "${executable}")"/nervix_web_console-*.rcgu.o; do
        "${llvm_bin}/llvm-size" -A "${object}" \
            | awk -v object="${object##*/}" '$1 == ".debug_str" { print $2, object }'
    done | sort -rn

# Measure one connector crate's unit tests, for a patch confined to it, through the configured
# compiler cache.
coverage-connector package output *args:
    cargo llvm-cov --no-clean --package {{ package }} --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ args }}

# Measure the shared licensing protocol and its vocabulary through the configured compiler cache.
coverage-licensing-protocol output *args:
    cargo llvm-cov --no-clean --package nervix-licensing-protocol --package nervix-licensing-vocabulary --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ args }}

# Collect focused unit coverage for the cryptography boundary and its TLS/signing consumers.
coverage-crypto output *args:
    cargo llvm-cov --no-clean --package nervix-crypto --package nervix-interconnect --package nervix-connector --package nervix-connector-nats --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ args }}

test-scenarios-reuse *args: tests-deps test-client-python-api-run
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export NERVIX_TESTCONTAINERS_MODE=reusable
    cargo test --package nervix-scenarios --test scenarios -- {{ quote(args) }}

# Capture the web console images the book publishes. The capture tool starts a real nervix-server,
# seeds it with nervix-cli, and drives the console in a browser, so the images are build output
# rather than repository content and the book stages them from target/.
docs-screenshots: build-web-console download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo build --package nervix-server --bin nervix-server --package nervix-cli --bin nervix-cli
    npm --prefix scripts/console-screenshots ci
    node scripts/console-screenshots/capture.mjs \
      --server "{{ cargo_target_dir }}/debug/nervix-server" \
      --cli "{{ cargo_target_dir }}/debug/nervix-cli" \
      --output "{{ cargo_target_dir }}/docs-screenshots"

test-lib *args: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --features testing --lib -- {{ args }}

# Run the Arrow-to-Row correctness cases and print the typed encoding's allocation evidence.
test-subscription-rows: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --features benchmarks,testing --lib subscription_row:: -- --nocapture

# The page coordination every state inspection shares on the node: what a read keeps between
# pages, and its projection written within the session limit.
test-inspection-pages filter="application::observation::inspection_pages" *args: build-deps
    cargo test --package nervix-server --features testing --lib {{ quote(filter) }} -- {{ quote(args) }}

# Focused production listener owners, without running the full server unit suite.
test-listener-owners *args: build-deps
    cargo test --package nervix-server --features testing --lib {{ args }}

# Measure the same focused listener owners, for a patch confined to the public listeners, through
# the configured compiler cache.
coverage-listener-owners output *args: build-deps
    cargo llvm-cov --no-clean --package nervix-server --features testing --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ args }}

# Type-check one workspace package and all of its targets without building binaries. Extra
# arguments are forwarded to Cargo, so a server check can add `--features testing`.
check-package package *args:
    cargo check --package {{ package }} --all-targets {{ args }}

# Type-check only the library target of one package, leaving its tests, benches and binaries out.
check-package-lib package *args:
    cargo check --package {{ package }} --lib {{ args }}

# Run the unit tests of one workspace package whose tests need no server test dependencies.
test-package-lib package *args:
    cargo test --package {{ package }} --lib -- {{ args }}

# Run the command-line client's unit tests, which live in its binary target.
test-cli-unit *args:
    cargo test --package nervix-cli --bin nervix-cli -- {{ args }}

# Package-scoped local evidence, using the canonical runners and complete registered owner records.
# Normal CI keeps the full model inventories. Deloxide/fuzz CI remain disabled by policy.
test-rate-limit-properties:
    python3 -m scripts.rate_limit_checks properties --target-dir {{ quote(cargo_target_dir + "/rate-limit/properties") }}

# Explore only the registered engine owner through the canonical model runners.
test-rate-limit-model mode:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/rate-limit/" + mode) }} python3 -m scripts.rate_limit_checks {{ quote(mode) }} --target-dir {{ quote(cargo_target_dir + "/rate-limit/" + mode) }}

test-rate-limit-diagnostic selection: build-deadlock-report
    NERVIX_PREPARED_TARGET_DIR={{ quote(cargo_target_dir) }} python3 -m scripts.rate_limit_checks {{ quote(selection) }} --target-dir {{ quote(cargo_target_dir + "/rate-limit/" + selection) }}

# Format the NATS driver package in its checkout.
fmt-nats-driver checkout:
    cargo +{{ nightly_toolchain }} fmt --manifest-path {{ quote(checkout + "/Cargo.toml") }} --package async-nats

# Qualify the pinned NATS driver's flush, ordered headers and borrowed delivery metadata parser.
test-nats-driver checkout *args:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/nats-driver") }} cargo test --manifest-path {{ quote(checkout + "/async-nats/Cargo.toml") }} --package async-nats --no-default-features --features aws-lc-rs,jetstream,server_2_10,server_2_11 --lib -- {{ args }}

# Format the maintained NKey codec package in its checkout.
fmt-nkeys-codec checkout:
    cargo +{{ nightly_toolchain }} fmt --manifest-path {{ quote(checkout + "/Cargo.toml") }}

# Qualify the maintained NKey format boundary without enabling its signing backend.
test-nkeys-codec checkout *args:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/nkeys-codec") }} cargo test --manifest-path {{ quote(checkout + "/Cargo.toml") }} --no-default-features --lib -- {{ args }}

# Preserve the upstream NKey signing API alongside the independent format-only graph.
test-nkeys-signing checkout *args:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/nkeys-codec") }} cargo test --manifest-path {{ quote(checkout + "/Cargo.toml") }} --features xkeys --lib -- {{ args }}

# Qualify the pinned Pulsar driver's metadata boundary with the product's enabled features.
test-pulsar-driver checkout *args:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/pulsar-driver") }} cargo test --manifest-path {{ quote(checkout + "/Cargo.toml") }} --no-default-features --features compression,tokio-rustls-runtime --lib -- {{ args }}

# Qualify the pinned Redis driver's bounded reply reader with the product's async runtime: its unit
# tests and its partial-read, cancellation and oversized-reply properties.
test-redis-driver checkout *args:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/redis-driver") }} cargo test --manifest-path {{ quote(checkout + "/Cargo.toml") }} --package redis --features tokio-comp --lib --test parser -- {{ args }}

# Qualify the pinned Kafka driver through its own tests with the product's enabled features: its
# AWS-LC backend, which is librdkafka built against aws-lc-sys, an AWS-LC TLS context and an SSL
# client, and its library, which holds the flush a producer's polling thread makes.
test-kafka-driver checkout *args:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/kafka-driver") }} cargo test --manifest-path {{ quote(checkout + "/Cargo.toml") }} --package rdkafka-sys --no-default-features --features aws-lc,cmake_build,curl-static,curl-rustls,libz-static,static-linking --test aws_lc -- {{ args }}
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/kafka-driver") }} cargo test --manifest-path {{ quote(checkout + "/Cargo.toml") }} --package rdkafka --no-default-features --features aws-lc,cmake_build,curl-static,curl-rustls,libz-static,static-linking,tokio --lib --test ssl_backends -- {{ args }}

# Run the vocabulary settings' compiling and class-rejection API examples.
test-settings:
    cargo test --package nervix-models --lib settings::
    cargo test --package nervix-models --doc SettingDefinition

# Exercise node settings' public argument groups without building unrelated host probes.
test-node-settings *args: build-web-console download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --lib application::cli::tests:: -- {{ args }}

# Run one integration test target of one workspace package whose tests need no server test
# dependencies, such as the vocabulary's representation properties.
test-package-test package test *args:
    cargo test --package {{ package }} --test {{ test }} -- {{ args }}

# Run the unit tests in the binary targets of one workspace package, such as the web console's
# view logic in its `main.rs`.
test-package-bins package *args:
    cargo test --package {{ package }} --bins -- {{ args }}

# Run the bounded-execution unit tests, which live in the nervix-execution crate rather than the
# server lib.
test-execution *args:
    cargo test --package nervix-execution --lib -- {{ args }}

# Check the capacity owner without the server unit binary or another build holding its Cargo lock.
test-execution-capacity-owners:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/execution-capacity-owners") }} cargo test --package nervix-execution --lib
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/execution-capacity-owners") }} cargo test --package nervix-execution --doc RuntimeThreadSettings

# Run the primitive boundary's conformance checks once per execution mode. Each mode runs the same
# contract scripts of every family against its own backend and checks that it selected that backend,
# so an operation a backend lacks or answers differently fails here. The ordinary build with the
# `test-util` capability measures every timer on a paused clock. The Shuttle build also shows that
# its adapters let the scheduler reach a publication between a read and a waiter's registration,
# that its timers are scheduling points whose timeouts a check triggers, and that a socket fails a
# check; the Turmoil build that sockets, name lookup, timers and admitted CPU jobs belong to the
# simulated host that uses them; and the Loom build that it takes the ordinary libraries for the
# families Loom does not model. The documentation tests show that a runtime attribute refuses a
# crate path. Every mode is its own build, because Cargo would unify the features of one.
# The portable surface is also built for the browser target.
test-primitives: test-primitives-ordinary test-primitives-modeled test-primitives-compile

# The conformance checks in ordinary native execution: the portable surface alone, then with the
# native families, then with the `test-util` capability, which measures every timer on a paused
# clock. `coverage-native-extras test-primitives` runs these under instrumentation.
test-primitives-ordinary:
    cargo test --package nervix-primitives --lib
    cargo test --package nervix-primitives --features native --lib
    cargo test --package nervix-primitives --features 'native test-util' --lib

# The conformance checks under each other execution mode's backend, each mode its own build: the
# model checkers, the simulator, and the diagnostic mode's tracked locks.
test-primitives-modeled: test-primitives-shuttle test-primitives-loom test-primitives-turmoil test-primitives-deloxide

test-primitives-shuttle:
    cargo test --package nervix-primitives --features 'shuttle native' --lib

test-primitives-loom:
    cargo test --package nervix-primitives --features 'loom native' --lib

test-primitives-turmoil:
    cargo test --package nervix-primitives --features 'turmoil native' --lib

test-primitives-deloxide:
    cargo test --package nervix-primitives --features 'deloxide native' --lib
    cargo test --package nervix-primitives --features 'deloxide-order native' --lib
    cargo test --package nervix-primitives --features 'deloxide-stress native' --lib

# The conformance checks that compile rather than run: the documentation tests that a runtime
# attribute refuses a crate path, that a product binary has the forms each mode builds, and that the
# diagnostic mode's tracked locks refuse the operations they cannot track; and the portable
# surface's browser build.
test-primitives-compile diagnostic_modes="deloxide deloxide-order deloxide-stress":
    #!/usr/bin/env bash
    set -euo pipefail
    cargo test --package nervix-primitives --features native --doc
    read -r -a modes <<< {{ quote(diagnostic_modes) }}
    for mode in "${modes[@]}"; do
        case "$mode" in
            deloxide|deloxide-order|deloxide-stress) ;;
            *) echo "unknown diagnostic execution mode: $mode" >&2; exit 2 ;;
        esac
        cargo test --package nervix-primitives --features "$mode native" --doc
    done
    cargo check --package nervix-primitives --lib --target wasm32-unknown-unknown

# Run the Deloxide diagnostic lane in its active-only selection: every workload
# tests/deloxide-inventory.toml registers for the `deloxide` build, after the prerequisites. The
# lane builds every selected executable first under its build budget, then starts the workload
# budget. Builds use target/deloxide, so the diagnostic server
# binary never replaces the ordinary one, and refuses a registered workload that is missing or
# ignored and a probe, conformance check, owner test or tagged scenario that is not registered. The
# probes of nervix-deadlock run every workload in a disposable child that must report its cycle,
# record its evidence and end as its contract says; the tracked locks' conformance checks of
# nervix-primitives and the diagnostic owner tests each install their detector in a fresh process;
# and the scenario binary runs the `@deadlock_diagnostics`, `@restore_installation`,
# `@client_ingestor_alter_drain`, `@deadlock_reports`, `@memory_pressure_pause`,
# `@client_io_03_consumer_restore`, `@client_io_03_generation`, `@remote_ack_owners`, `@udf_column_builder`,
# `@vhost_tls_rebinding`, `@inferencer_branch_batches` and `@inferencer_inspection_admission`
# scenarios and then the
# `@paced_simulation_reopen` scenarios with the diagnostic Rust paced driver, without retries, on
# in-process nodes and real diagnostic server processes of one and three nodes. Every process runs
# in a session of its own within its bound and its stage's budget, and the lane fails on an
# active deadlock (status 3), a diagnostic failure (4), a signal, a timeout or an expired budget
# (124), a leftover process, incomplete accounting, and missing, partly written or nonqualifying
# evidence. A fresh attempt under target/deloxide/test-deloxide/deloxide keeps every log, artifact,
# evidence file and finding description, and lane.json with the exact commands, bounds and
# outcomes. Under the
# native coverage collector the same lane builds instrumented and records its completion there.
test-deloxide: tests-deps test-deloxide-workloads

# The same lane in the `deloxide-order` selection, whose builds add historical lock-order
# instrumentation and run the order-only probes.
test-deloxide-order: tests-deps test-deloxide-order-workloads

# The same lane in the `deloxide-stress` selection: the active-only build with Deloxide's bounded
# scheduling disturbance compiled in. A thread that holds a tracked lock waits before one in twenty
# of its further acquisitions, between 20µs and 200µs, as `StressConfiguration::LANE` records in
# every process's evidence. Every probe, conformance check and owner test of the active-only
# selection runs again under that disturbance, together with the probe that proves it is applied,
# and the lifecycle scenarios tagged `@deloxide_stress` and the paced-driver scenarios run one at a
# time, so the transactions, drains, reconnections, reopens and shutdowns they drive meet orders of
# nested acquisitions an idle schedule rarely takes. Deloxide draws its delays from entropy it
# seeds itself, so a replay repeats the workload and the configuration, not the schedule.
test-deloxide-stress: tests-deps test-deloxide-stress-workloads

# The stressed build's capture, restore and checkpoint-transfer scenarios, tagged
# `@deloxide_stress_restore`, in the `deloxide-stress-restore` selection: the same build and
# disturbance as `test-deloxide-stress`, its probes, and these scenarios one at a time, in a lane
# with a budget of its own, because the stressed scenarios of both selections together would take
# most of one lane's budget.
test-deloxide-stress-restore: tests-deps test-deloxide-stress-restore-workloads

# Measure a selection's diagnostic builds without running workloads. The retained record has the
# verdict `built`, so it cannot qualify as completed workload or native coverage evidence.
build-deloxide-lane selection="deloxide": tests-deps
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} build {{ quote(selection) }}

# The part of each selection's lane that executes Nervix code. It has no dependencies, so the native
# coverage collector runs exactly the lane inside its instrumentation.
test-deloxide-workloads:
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} run deloxide

test-deloxide-order-workloads:
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} run deloxide-order

test-deloxide-stress-workloads:
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} run deloxide-stress

test-deloxide-stress-restore-workloads:
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} run deloxide-stress-restore

# Each selection's diagnostic executables, built as its workloads recipe builds them, without
# running a workload. Like the workloads recipes they have no dependencies, so the native coverage
# collector builds exactly the lane's executables inside its instrumentation before CI runs the lane.
build-deloxide-executables:
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} build deloxide

build-deloxide-order-executables:
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} build deloxide-order

build-deloxide-stress-executables:
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} build deloxide-stress

build-deloxide-stress-restore-executables:
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} build deloxide-stress-restore

# Prove the lane's supervision on real failing processes: probe workloads that deadlock, fail their
# diagnostics, hang on an untracked wait, abort, retain an unreviewed potential cycle or overflow
# their retention must each fail the lane with its own class, keep their output and evidence, and
# leave no process behind; a clean control must pass; and the recorded deadlock must replay. The
# order-only cases run in the `deloxide-order` selection.
test-deloxide-qualification selection="deloxide-order": build-deadlock-report
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} qualify {{ quote(selection) }}

# Run one launch a lane attempt recorded again, with exactly its command, environment and bound, in a
# fresh attempt: `just test-deloxide-replay target/deloxide/test-deloxide/deloxide/run.XXXX/lane.json scenarios`.
# Schedules and timing are not recorded, so a replay can take another interleaving.
test-deloxide-replay record launch:
    python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} replay {{ quote(record) }} {{ quote(launch) }}

# Hold every source file that acquires a tracked blocking lock in a diagnostic build to its owner
# record in tests/deloxide-inventory.toml, using the compiler catalog `just ratchet` writes.
validate-deloxide-applicability: ratchet
    {{ validation_step }} validate-deloxide-applicability -- python3 -m scripts.deloxide_lane --target-dir {{ quote(cargo_target_dir) }} applicability --catalog {{ quote(cargo_target_dir + "/typed-ratchet/gate.json") }}

# Check workload registration without building or running a diagnostic lane.
validate-deloxide-inventory:
    python3 -m scripts.deloxide_lane validate

# Focused disposable-process reproducer and diagnostic checks, preserving configured kache.
test-deadlock-probes features="deloxide" *args:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/deloxide") }} cargo test --package nervix-deadlock --features {{ quote(features) }} --test active_cycles {{ args }}

# The packages whose `shuttle_` checks `test-shuttle` explores, as the Shuttle inventory lists them,
# and whose test builds `shuttle-clippy-targets` lints. scripts/tests/test_shuttle_checks.py holds
# this list to the inventory.
shuttle_test_packages := ["nervix-tls", "nervix-execution", "nervix-interconnect", "nervix-client-core", "nervix-connector", "nervix-connector-bigquery", "nervix-connector-elasticsearch", "nervix-connector-kafka", "nervix-connector-mqtt", "nervix-connector-prometheus", "nervix-connector-rabbitmq", "nervix-connector-redis", "nervix-connector-sqs", "nervix-connector-syslog", "nervix-connector-websockets", "nervix-consensus", "nervix-server", "nervix-deadlock", "nervix-rate-limit", "nervix-relay-channel", "nervix-staging-room", "nervix-storage-keys"]

# Explore every registered Shuttle check of a production owner, each in its own process: under the
# exploration it declares, then under the uncontrolled-nondeterminism detector. The inventory in
# crates/model-harness/shuttle-inventory.toml registers each check by package and test; the whole
# run fails when a registered check is missing, ignored or did not complete its exploration, or when
# a check is unregistered. A non-empty `filter` runs the checks whose full names contain it, in
# every package, and fails when it selects none at all. A failed check leaves its persisted
# schedule, output and metadata under target/shuttle-failures for `test-shuttle-replay`. The server's
# checks need the build dependencies this recipe prepares.
test-shuttle filter="": build-web-console wasm-processor-guests download-onnxruntime (test-shuttle-checks filter)

[private]
test-shuttle-checks filter="":
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    python3 -m unittest --quiet scripts.tests.test_shuttle_checks scripts.tests.test_rate_limit_checks
    evidence="${NERVIX_MODEL_EVIDENCE:-}"
    report=()
    if [[ -n "$evidence" ]]; then report=(--report "$evidence"); fi
    python3 -m scripts.shuttle_checks --target-dir {{ quote(cargo_target_dir) }} run {{ quote(filter) }} "${report[@]}"

# Run a focused package through the same inventory, exploration and nondeterminism gates as CI.
# The ordinary test-shuttle recipe still qualifies the entire registered inventory.
test-shuttle-package package filter="": download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/shuttle") }}
    export NERVIX_SHUTTLE_PACKAGE={{ quote(package) }}
    export NERVIX_SHUTTLE_FILTER={{ quote(filter) }}
    python3 - <<'PYTHON'
    import os
    from pathlib import Path
    from scripts import shuttle_checks

    root = Path.cwd()
    inventory = shuttle_checks.parse_inventory((root / shuttle_checks.INVENTORY).read_text())
    package = os.environ["NERVIX_SHUTTLE_PACKAGE"]
    scope = shuttle_checks.Inventory(checks={package: inventory.checks[package]})
    target = Path(os.environ["CARGO_TARGET_DIR"]).resolve()
    target.mkdir(parents=True, exist_ok=True)
    report = Path(os.environ.get("NERVIX_MODEL_EVIDENCE", str(target / f"{package}-focused.json")))
    raise SystemExit(shuttle_checks.run_checks(
        shuttle_checks.Commands(root), scope, target,
        os.environ["NERVIX_SHUTTLE_FILTER"], report=report,
    ))
    PYTHON

# Compile every package `test-shuttle-checks` explores, as it builds them, without running a check.
[private]
build-shuttle-checks:
    python3 -m scripts.shuttle_checks build

# Replay a schedule `test-shuttle` persisted under target/shuttle-failures in a fresh process. Its
# parent directories name the exact package and check, so the schedule cannot run against another
# invariant.
test-shuttle-replay schedule: build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    python3 -m scripts.shuttle_checks --target-dir {{ quote(cargo_target_dir) }} replay {{ quote(schedule) }}

# Prove schedule persistence and replay end to end: fail one execution check deliberately after its
# invariant held, require exactly one persisted schedule, and require it to reproduce the failure in
# a fresh process.
test-shuttle-replay-check:
    python3 -m scripts.shuttle_checks --target-dir {{ quote(cargo_target_dir) }} replay-check

# Explore every registered Loom model of a production owner to exhaustion, each in its own process
# and with Loom's primitives selected through its package's `loom` feature. The inventory in
# crates/model-harness/loom-inventory.toml registers each model by the invariant it checks; the
# whole run fails when a registered invariant is missing, ignored or incomplete, or when a model is
# unregistered. A non-empty `filter` runs the models whose test name or invariant contains it and
# fails when it selects none. A failed model leaves its Loom checkpoint, output and metadata under
# target/loom-failures for `test-loom-replay`. The server's models need the web console its library
# embeds.
test-loom filter="": build-web-console (test-loom-models filter)

[private]
test-loom-models filter="":
    #!/usr/bin/env bash
    set -euo pipefail
    python3 -m unittest --quiet scripts.tests.test_loom_models
    evidence="${NERVIX_MODEL_EVIDENCE:-}"
    report=()
    if [[ -n "$evidence" ]]; then report=(--report "$evidence"); fi
    python3 -m scripts.loom_models --target-dir {{ quote(cargo_target_dir) }} run {{ quote(filter) }} "${report[@]}"

# Compile every package `test-loom-models` explores, as it builds them, without running a model.
[private]
build-loom-models:
    python3 -m scripts.loom_models --target-dir {{ quote(cargo_target_dir) }} build

# Measure the native runner's inventory, completion and failure artifact paths.
coverage-loom-runner:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p target/loom-coverage
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file target/loom-coverage/runner.coverage --branch --source=scripts.loom_models,scripts.tests.test_loom_models -m unittest scripts.tests.test_loom_models
    "${coverage[@]}" lcov --data-file target/loom-coverage/runner.coverage -o target/loom-coverage/python-runner.lcov

# Replay a failure `test-loom` recorded: Loom resumes from the checkpoint of the failed execution,
# with location tracking and tracing enabled, so that execution runs first.
test-loom-replay failure: build-web-console
    python3 -m scripts.loom_models --target-dir {{ quote(cargo_target_dir) }} replay {{ quote(failure) }}

# Show that each qualified Loom model detects its ordering or stack capacity fault. Every weakening is
# applied to a copy of the working tree, the model must fail with its registered message, and the
# checkpoint of that failure must replay it. `shard`, NUMBER/COUNT, qualifies one part of the
# distinct weakenings, so CI can split their rebuilds across jobs; the default qualifies them all.
# The sizing owner sizes each Cargo invocation from the machine right before it starts.
test-loom-qualification shard="1/1": (run-with-jobs "test-loom-qualification-targets" "" shard)

[private]
test-loom-qualification-targets shard="1/1": build-web-console
    python3 -m scripts.loom_models --target-dir {{ quote(cargo_target_dir) }} qualify --shard {{ quote(shard) }}

# Run the Turmoil suite: the primitive boundary's simulated-host checks, the execution and library
# simulation checks, then every interconnect and whole-node scenario over its committed seeds. Tokio's
# unstable runtime knobs seed per-host scheduling and turn unhandled task panics into runtime
# failures; the cfg is scoped to this test mode, and ordinary and Shuttle builds keep their flags.
# After the build, the tests run inside a real-time budget of `budget_seconds` and end with status
# 124 when it expires. A failed scenario leaves a failure record under target/turmoil-failures for
# `test-turmoil-replay`. The suite reports how many tests each invocation and the whole suite
# discovered, selected, executed and completed. tests/turmoil-inventory.toml registers the tests
# each invocation runs and leaves ignored, and the suite fails when a registered test did not run or
# ran ignored, when an invariant ran unregistered, and when an invocation executed no test. Each
# invocation's output stays under target/turmoil-suite.
# The thirty-minute suite bound covers all committed cases, including successful owner-transition
# paths across the whole-node cases; each case keeps its own shorter simulation and wall bounds.
test-turmoil budget_seconds="1800":
    #!/usr/bin/env bash
    set -euo pipefail
    python3 -m unittest --quiet scripts.tests.test_libtest_accounting
    turmoil_rustflags="--cfg tokio_unstable ${RUSTFLAGS:-}"
    export NERVIX_TURMOIL_FAILURES={{ quote(turmoil_failures) }}
    just build-turmoil-simulations
    logs={{ quote(cargo_target_dir + "/turmoil-suite") }}
    rm -rf "${logs}"
    mkdir -p "${logs}"
    deadline=$((SECONDS + {{ budget_seconds }}))
    within_budget() {
        local log="$1"
        shift
        local remaining=$((deadline - SECONDS))
        local status=0
        if ((remaining > 0)); then
            set +e
            RUSTFLAGS="${turmoil_rustflags}" timeout --kill-after=30 "${remaining}" "$@" 2>&1 \
                | tee "${logs}/${log}.log"
            status="${PIPESTATUS[0]}"
            set -e
        else
            status=124
        fi
        if ((status == 124)); then
            echo "the Turmoil suite exceeded its {{ budget_seconds }}s real-time budget;" \
                "in-progress records under ${NERVIX_TURMOIL_FAILURES} name the unfinished runs" >&2
        fi
        return "${status}"
    }
    within_budget primitives \
        cargo test --package nervix-primitives --features 'turmoil native' --lib -- \
            simulated_host turmoil_mode --test-threads=1
    within_budget execution \
        cargo test --package nervix-execution --features turmoil --lib -- --test-threads=1
    within_budget interconnect-library \
        cargo test --package nervix-interconnect --features turmoil --lib -- \
            wire::simulation_checks authentication::simulation_tests --test-threads=1
    within_budget interconnect-simulation \
        cargo test --package nervix-interconnect --features turmoil --test simulation -- \
            --test-threads=1
    within_budget whole-nodes \
        cargo test --package nervix-scenarios --features turmoil --test whole_nodes_turmoil -- \
            whole_nodes_ --test-threads=1
    python3 -m scripts.libtest_accounting turmoil --inventory tests/turmoil-inventory.toml \
        "${logs}/primitives.log" "${logs}/execution.log" "${logs}/interconnect-library.log" \
        "${logs}/interconnect-simulation.log" "${logs}/whole-nodes.log"

# Check the server library in the whole-node simulation mode.
[private]
check-turmoil-nodes:
    RUSTFLAGS="--cfg tokio_unstable ${RUSTFLAGS:-}" cargo check --package nervix-scenarios --features turmoil --test whole_nodes_turmoil

# Run just the whole-node scenarios with the shared seeded replay driver.
[private]
test-turmoil-nodes *args:
    #!/usr/bin/env bash
    set -euo pipefail
    export NERVIX_TURMOIL_FAILURES={{ quote(turmoil_failures) }}
    RUSTFLAGS="--cfg tokio_unstable ${RUSTFLAGS:-}" cargo test --package nervix-scenarios --features turmoil --test whole_nodes_turmoil -- {{ args }}

# Compile every test target `test-turmoil` runs, with its flags, and run none of them.
[private]
build-turmoil-simulations:
    #!/usr/bin/env bash
    set -euo pipefail
    turmoil_rustflags="--cfg tokio_unstable ${RUSTFLAGS:-}"
    RUSTFLAGS="${turmoil_rustflags}" cargo test --no-run \
        --package nervix-primitives --features 'turmoil native' --lib
    RUSTFLAGS="${turmoil_rustflags}" cargo test --no-run \
        --package nervix-execution --features turmoil --lib
    RUSTFLAGS="${turmoil_rustflags}" cargo test --no-run \
        --package nervix-interconnect --features turmoil --lib --test simulation
    RUSTFLAGS="${turmoil_rustflags}" cargo test --no-run \
        --package nervix-scenarios --features turmoil --test whole_nodes_turmoil

# Run the interconnect's Turmoil simulation scenarios. Extra arguments filter or configure the test
# binary, so one test can run without the execution and library checks. A selection that executes
# no test fails.
test-turmoil-simulation *args:
    #!/usr/bin/env bash
    set -euo pipefail
    export RUSTFLAGS="--cfg tokio_unstable ${RUSTFLAGS:-}"
    export NERVIX_TURMOIL_FAILURES={{ quote(turmoil_failures) }}
    logs="$(mktemp -d)"
    trap 'rm -rf "${logs}"' EXIT
    set +e
    cargo test --package nervix-interconnect --features turmoil --test simulation -- \
        --test-threads=1 {{ args }} 2>&1 | tee "${logs}/simulation.log"
    status="${PIPESTATUS[0]}"
    set -e
    if ((status != 0)); then
        exit "${status}"
    fi
    python3 -m scripts.libtest_accounting turmoil-simulation "${logs}/simulation.log"

# Replay one Turmoil failure record in a fresh process with exactly its recorded inputs: the seed,
# epoch, topology, network parameters, bounds and any injected failure. The record names the
# package, test target and test, so nothing else runs. The replay reports how the recorded build
# differs from this one, compares its outcome and semantic trace with the record, and fails when
# the recorded failure reproduces.
test-turmoil-replay record executable="":
    #!/usr/bin/env bash
    set -euo pipefail
    record="$(realpath -e {{ quote(record) }})"
    mapfile -t selection < <(
        python3 -c 'import json, sys; scenario = json.load(open(sys.argv[1]))["scenario"]; print(scenario["package"], scenario["target"], scenario["test"], sep="\n")' "${record}"
    )
    if ((${#selection[@]} != 3)); then
        echo "${record} is not a Turmoil failure record" >&2
        exit 1
    fi
    output="$(mktemp)"
    trap 'rm -f "${output}"' EXIT
    runner=(cargo test --package "${selection[0]}" --features turmoil --test "${selection[1]}" --)
    if [[ -n {{ quote(executable) }} ]]; then
        runner=({{ quote(executable) }})
    fi
    status=0
    NERVIX_TURMOIL_REPLAY="${record}" RUSTFLAGS="--cfg tokio_unstable ${RUSTFLAGS:-}" \
        "${runner[@]}" \
            "${selection[2]}" --exact --include-ignored --test-threads=1 --nocapture 2>&1 \
        | tee "${output}" \
        || status=$?
    if ! grep -Fq 'turmoil replay of' "${output}"; then
        echo "no scenario in ${selection[2]} matches ${record}; it may come from another revision" >&2
        exit 1
    fi
    exit "${status}"

# Prove the replay path end to end for a transport and a whole-node scenario. Inject a failure,
# require exactly one record, and reproduce its outcome and trace in a fresh process. CI passes
# the coverage attempt directory to reuse the exact test executables that ran there.
test-turmoil-replay-check coverage_attempts="":
    #!/usr/bin/env bash
    set -euo pipefail
    check="$(mktemp -d)"
    trap 'rm -rf "${check}"' EXIT
    execution_log=""
    if [[ -n {{ quote(coverage_attempts) }} ]]; then
        mapfile -t logs < <(find {{ quote(coverage_attempts) }} -name executions.jsonl)
        if ((${#logs[@]} != 1)); then
            echo "expected one Turmoil coverage execution log, found ${#logs[@]}" >&2
            exit 1
        fi
        execution_log="${logs[0]}"
    fi
    export LLVM_PROFILE_FILE="${check}/replay-%p-%m.profraw"
    check_replay() {
        local package="$1" target="$2" test="$3" inject_at="$4"
        local records="${check}/${target}"
        local executable=""
        local -a found runner=(cargo test --package "${package}" --features turmoil --test "${target}" --)
        if [[ -n "${execution_log}" ]]; then
            executable="$(python3 - "${execution_log}" "${target}" <<'PY'
    import sys
    from pathlib import Path
    from scripts.native_coverage import build_id, read_executions
    log, target = sys.argv[1:]
    matches = [run for run in read_executions(Path(log))
               if run.executable.name.startswith(f"{target}-")]
    if len(matches) != 1:
        sys.exit(f"expected one coverage execution of {target}, found {len(matches)}")
    run = matches[0]
    if build_id(run.executable) != run.build_id:
        sys.exit(f"{run.executable} changed after the coverage run")
    print(run.executable)
    PY
            )"
            runner=("${executable}")
        fi
        if NERVIX_TURMOIL_FAILURES="${records}" NERVIX_TURMOIL_INJECT_FAILURE="${inject_at}" \
            RUSTFLAGS="--cfg tokio_unstable ${RUSTFLAGS:-}" \
            "${runner[@]}" \
                "${test}" --exact --test-threads=1 >"${check}/injected.log" 2>&1; then
            cat "${check}/injected.log"
            echo "the injected harness failure did not fail ${test}" >&2
            exit 1
        fi
        mapfile -t found < <(find "${records}" -name '*.json')
        if ((${#found[@]} != 1)); then
            cat "${check}/injected.log"
            echo "expected one failure record for ${test}, found ${#found[@]}" >&2
            exit 1
        fi
        if just test-turmoil-replay "${found[0]}" "${executable}" >"${check}/replay.log" 2>&1; then
            cat "${check}/replay.log"
            echo "the replay of an injected failure passed for ${test}" >&2
            exit 1
        fi
        if ! grep -Fq 'turmoil replay: reproduced the recorded outcome and trace' "${check}/replay.log"; then
            cat "${check}/replay.log"
            echo "the replay did not reproduce the recorded failure for ${test}" >&2
            exit 1
        fi
        grep -F 'turmoil replay' "${check}/replay.log"
    }
    check_replay nervix-interconnect simulation \
        transport::network_disruption_respects_deadlines_and_repairs_authenticated_service 5s
    check_replay nervix-scenarios whole_nodes_turmoil \
        whole_nodes_replay_partition_restart_and_leader_loss_during_relocation 10s

# Explore every interconnect scenario over `count` consecutive seeds from `first` instead of its
# committed regression seeds, running each seed twice, inside a real-time budget of
# `budget_seconds`; the recipe ends with status 124 when the budget expires. A nonempty `filter`
# selects the scenario tests whose names contain it, as a libtest filter does. A failure leaves a
# record like any other run. A seed that exposes a defect joins its scenario's committed seeds
# with the fix. A sweep that executes no scenario fails.
test-turmoil-sweep first="1000" count="64" budget_seconds="1500" filter="":
    #!/usr/bin/env bash
    set -euo pipefail
    turmoil_rustflags="--cfg tokio_unstable ${RUSTFLAGS:-}"
    export NERVIX_TURMOIL_FAILURES={{ quote(turmoil_failures) }}
    first={{ quote(first) }}
    end=$((first + {{ count }}))
    filter_args=()
    if [[ -n {{ quote(filter) }} ]]; then
        filter_args=({{ quote(filter) }})
    fi
    RUSTFLAGS="${turmoil_rustflags}" cargo test --no-run \
        --package nervix-interconnect --features turmoil --test simulation
    logs="$(mktemp -d)"
    trap 'rm -rf "${logs}"' EXIT
    set +e
    NERVIX_TURMOIL_SWEEP="${first}..${end}" RUSTFLAGS="${turmoil_rustflags}" \
        timeout --kill-after=30 {{ budget_seconds }} \
        cargo test --package nervix-interconnect --features turmoil --test simulation -- \
            "${filter_args[@]}" --test-threads=1 2>&1 | tee "${logs}/sweep.log"
    status="${PIPESTATUS[0]}"
    set -e
    if ((status == 124)); then
        echo "the seed sweep exceeded its {{ budget_seconds }}s real-time budget;" \
            "in-progress records under ${NERVIX_TURMOIL_FAILURES} name the unfinished runs" >&2
    fi
    if ((status != 0)); then
        exit "${status}"
    fi
    python3 -m scripts.libtest_accounting turmoil-sweep "${logs}/sweep.log"

# Run the expression VM unit tests, which live in the nervix-vm crate rather than the server lib.
test-vm *args:
    cargo test --package nervix-vm --lib -- {{ args }}

# Run Roto column and function tests through the same host used by expression calls.
test-roto *args:
    cargo test --package nervix-roto --lib -- {{ args }}

# Verify list shape semantics through the public graph and session subscription, including the
# multidimensional ONNX mapping, without preparing unrelated host simulation packages.
test-list-shapes *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/list_shape_functions.feature {{ quote(args) }}

# Measure the focused shape/compiler owners for pre-commit executable-line review.
coverage-vm-list-shapes output=(cargo_target_dir / "vm-list-shapes.lcov"):
    cargo llvm-cov --package nervix-vm --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- list_shape

# Measure the expression VM's unit tests and kernel properties, for a patch to the VM, through the
# configured compiler cache.
coverage-vm output=(cargo_target_dir / "vm.lcov") *args:
    cargo llvm-cov --no-clean --package nervix-vm --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ args }}

# Run the WASM host, guest SDK and ABI protocol unit tests, which live in their own crates rather
# than the server lib. The host tests drive the bundled Rust and Go reference guests.
test-wasm *args: wasm-processor-guests
    cargo test --package nervix-wasm --package nervix-wasm-sdk --package nervix-wasm-protocol --lib -- {{ args }}
    cargo test --package nervix-wasm-protocol --test representations -- {{ args }}

# Protocol boundary checks do not need compiled processor guests.
test-wasm-protocol *args:
    cargo test --package nervix-wasm-protocol -- {{ args }}

# Run the consensus unit tests, which live in the nervix-consensus crate rather than the server lib.
test-consensus *args:
    cargo test --package nervix-consensus --lib -- {{ args }}

# Explore one registered consensus owner without unrelated inventory packages.
test-consensus-shuttle check:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/shuttle") }} SHUTTLE_TRACE_DIR={{ quote(cargo_target_dir + "/shuttle-failures/nervix-consensus/" + check) }} cargo test --package nervix-consensus --features shuttle --lib {{ quote(check) }} -- --exact --nocapture --test-threads=1

# Run vocabulary unit tests and representation properties.
test-models *args:
    cargo test --package nervix-models --all-targets -- {{ args }}

# Run vocabulary API examples and compile-time refusals, optionally matching one API.
test-models-docs filter="":
    cargo test --package nervix-models --doc {{ quote(filter) }}

# Run vocabulary tests with their declared Arrow schema boundary enabled.
test-models-arrow *args:
    cargo test --package nervix-models --all-targets --features arrow -- {{ args }}

# Exact OTEL field contracts, their Arrow admission and the declaration-driven Plexus grammar.
test-otel-declarations:
    cargo test --package nervix-models --lib --features arrow connector::otel::
    cargo test --package nervix-plexus --lib emitter::

# Run the storage key provider's owner tests: documents, replacement rules, derivation and the
# metadata authority.
test-storage-keys *args:
    cargo test --package nervix-storage-keys --lib -- {{ args }}

# Run the cryptography boundary's provider, signing, digest and randomness unit tests.
test-crypto *args:
    cargo test --package nervix-crypto --lib -- {{ args }}

# Pure TLS vocabulary checks do not compile an engine or prepare server assets.
test-crypto-policy *args:
    cargo test --package nervix-crypto-policy --lib -- {{ quote(args) }}

# Run the cryptography boundary's and the licensing protocol crate's unit tests, both AWS-LC
# builds' committed signature vectors included (licensing specification §17.6), on one build:
# `ordinary`, or `fips`, AWS-LC's FIPS module, whose `aws-lc-fips-sys` build needs Go and CMake.
test-signature-vectors build="ordinary":
    cargo test --package nervix-crypto --package nervix-licensing-protocol --lib {{ aws_lc_build_features(build) }}

# Rewrite the signature vectors one AWS-LC build signs, `ordinary` or `fips`: the boundary's P-256
# signature and the ML-DSA-65 licensing documents. AWS-LC uses randomized signatures in both cases, so
# every run writes new vectors. When a signed document's shape changes, rewrite and commit both
# builds' vectors together; `just test-signature-vectors` on either build then verifies both.
signature-vectors build:
    cargo test --package nervix-crypto --lib {{ aws_lc_build_features(build) }} -- --ignored --exact ecdsa_tests::write_the_portable_signature
    cargo test --package nervix-licensing-protocol --lib {{ aws_lc_build_features(build) }} -- --ignored --exact signature_vector_tests::write_the_signature_vectors

aws_lc_build_features(build) := if build == "ordinary" { "" } else if build == "fips" { "--features nervix-crypto/fips" } else { error("the AWS-LC build is ordinary or fips, not " + build) }

# Run the boundary's registered properties with canonical corpus and case accounting. They have
# no server or console assets, so this focused owner does not need bolero-deps.
test-crypto-properties:
    python3 -c 'from scripts.bolero import load_inventory, select, test_targets; inventory = load_inventory(); selected = select(inventory, "crypto-"); test_targets(inventory, selected)'

# Qualify digest output, password salts and transport identity through their existing public cases.
test-crypto-scenarios *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- \
        --input {{ quote(justfile_directory() / "tests/features/{runtime/bytes_functions,cluster/authentication,cluster/internal_tls}.feature") }} \
        --name 'Binary values survive conversion and hashing across the public data path|Encoding and hashing sensitive bytes keeps subscription values masked|Client authentication requires a valid user password|Resources replicate over the authenticated interconnect|Interconnect peers connect with certificate identities|Interconnect certificate authority rotates without restarting the cluster' \
        --retry 0 {{ quote(args) }}

# Exercise password credentials, the password profile and sign-in through the public listeners on
# one AWS-LC build: `ordinary`, or `fips`, the server's FIPS build, which refuses a password
# calculation its module does not approve.
test-password-scenarios build="ordinary" *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    ORT_DYLIB_PATH="$({{ scenario_onnxruntime_path_command(build) }})"
    export ORT_DYLIB_PATH
    cargo test --package nervix-scenarios --test scenarios {{ server_build_features(build) }} -- \
        --input {{ quote(justfile_directory() / "tests/features/{cluster/password_credentials,cluster/password_profile,cluster/password_privacy,cluster/password_rotation,cluster/authentication,cluster/user_directory,cluster/user_access,cluster/user_deletion,runtime/client_traffic,web-console/users_panel}.feature") }} \
        {{ quote(args) }}

# Run the node transport's production owners and their protocol fixtures.
test-interconnect *args:
    cargo test --package nervix-interconnect --lib -- {{ args }}

# Exercise cluster peer admission and credential rotation on the selected AWS-LC build.
test-interconnect-scenarios build="ordinary" *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    ORT_DYLIB_PATH="$({{ scenario_onnxruntime_path_command(build) }})"
    export ORT_DYLIB_PATH
    cargo test --package nervix-scenarios --test scenarios {{ server_build_features(build) }} -- \
        --input {{ quote(justfile_directory() / "tests/features/cluster/internal_tls.feature") }} \
        --retry 0 {{ quote(args) }}

# Run the interconnect's API examples, optionally matching one API.
test-interconnect-docs filter="":
    cargo test --package nervix-interconnect --doc {{ quote(filter) }}

# Exercise the fixed FIPS interconnect profile with OpenSSL 3.5 as each TLS peer.
test-interconnect-openssl:
    cargo test --package nervix-interconnect --features nervix-crypto/fips --lib -- --ignored tests::fips_tls::

# Run the resolver's unit tests and its focused protocol tests, which ask local DNS authorities the
# tests start themselves.
test-dns *args:
    cargo test --package nervix-dns --all-targets -- {{ args }}

# Run the connector unit tests, which live in the nervix-connector contract crate and in every
# nervix-connector-* integration crate rather than the server lib.
test-connectors *args:
    cargo test --package 'nervix-connector*' --lib -- {{ args }}

# Exercise the pinned ClickHouse driver and the connector's live-server checks.
test-clickhouse *args:
    cargo test --package nervix-connector-clickhouse --all-targets -- {{ args }}

# Run the MySQL declaration consumers, statement builder and binding owners without a server.
test-mysql *args:
    cargo test --package nervix-connector-mysql --lib -- {{ args }}

# Run the PostgreSQL statement, catalog and native binding owners.
test-postgres *args:
    cargo test --package nervix-connector-postgres --lib -- {{ args }}

# Run Elasticsearch metadata, encoding and bulk-reply owner tests.
test-elasticsearch *args:
    cargo test --package nervix-connector-elasticsearch --lib -- {{ args }}

# Exercise the actual writers and the scoped HTTPS fixture without compiling the full cluster.
test-elasticsearch-fixture *args:
    cargo test --package nervix-test-environment --test elasticsearch_emitter -- {{ args }}

# Run the WebSockets transport and signaling owners without unrelated connector test roots.
test-websockets *args:
    cargo test --package nervix-connector-websockets --lib -- {{ args }}

# Exercise outbound connection behavior through the public graph without preparing unrelated
# host-language and paced-simulation drivers.
test-websockets-runtime *args: build-deps build-plexus-format build-test-cli build-deadlock-report
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-scenarios --test scenarios -- --input 'tests/features/runtime/websocket_connection*.feature' {{ quote(args) }}

# Diagnose one WebSockets owner check with its replayable schedule. `test-shuttle` remains the
# inventory, completion and nondeterminism gate for qualification.
test-websockets-shuttle check:
    SHUTTLE_TRACE_DIR={{ quote(cargo_target_dir + "/shuttle-failures/nervix-connector-websockets/" + check) }} cargo test --package nervix-connector-websockets --features shuttle --lib {{ quote(check) }} -- --exact --nocapture --test-threads=1

# Diagnose one Syslog handoff check through its production owner and replayable schedules.
test-syslog-shuttle check:
    SHUTTLE_TRACE_DIR={{ quote(cargo_target_dir + "/shuttle-failures/nervix-connector-syslog/" + check) }} cargo test --package nervix-connector-syslog --features shuttle --lib {{ quote(check) }} -- --exact --nocapture --test-threads=1

# Explore one interconnect owner; the complete inventory gate remains test-shuttle in CI.
test-interconnect-shuttle check:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/shuttle") }} SHUTTLE_TRACE_DIR={{ quote(cargo_target_dir + "/shuttle-failures/nervix-interconnect/" + check) }} cargo test --package nervix-interconnect --features shuttle --lib {{ quote(check) }} -- --exact --nocapture --test-threads=1

# Explore one client owner and its nondeterminism check without unrelated server test roots.
# The inventory and complete package selection remain qualified by test-shuttle in CI.
test-client-shuttle check:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/shuttle") }} python3 -m scripts.client_recovery_checks shuttle --filter {{ quote(check) }} --target-dir {{ quote(cargo_target_dir + "/shuttle") }}

# Qualify the complete registered client feature scope, with canonical process supervision.
test-client-recovery-diagnostic selection: tests-deps
    NERVIX_PREPARED_TARGET_DIR={{ quote(cargo_target_dir) }} python3 -m scripts.client_recovery_checks {{ quote(selection) }} --target-dir {{ quote(cargo_target_dir + "/client-recovery") }}

test-client-recovery-runner:
    python3 -m unittest --quiet scripts.tests.test_client_recovery_checks

# Run the session wire codec tests and the gRPC and WebSocket sessions that carry its frames.
test-client-wire *args:
    cargo test --package nervix-client-wire --all-features --all-targets -- {{ args }}

# Run native client session unit tests without enabling the modeled Shuttle build.
test-client-core *args:
    cargo test --package nervix-client-core --features arrow,autocomplete --lib -- {{ args }}

# Build the native Ruby extension through the configured compiler cache.
build-client-ruby:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} cargo build --package nervix-client-ruby
    just cargo_target_dir={{ quote(cargo_target_dir) }} package-client-ruby

# Package the current Ruby interpreter's native gem and extract that exact archive for probes.
package-client-ruby:
    ruby crates/client-ruby/package.rb {{ quote(cargo_target_dir) }}

# Run minitest's cluster-free tier against the packaged gem, with exact inventory accounting.
test-client-ruby-api: test-client-ruby-api-bodies

# Build the exact extension loaded by the child, then run its Cargo-owned host check.
# A native collection instruments this extension and records its loaded shared-object identity.
test-client-ruby-api-bodies:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} cargo build --package nervix-client-ruby --features ruby-tests
    LLVM_PROFILE_FILE=/dev/null just cargo_target_dir={{ quote(cargo_target_dir) }} package-client-ruby
    NERVIX_CLIENT_RUBY_TEST_ARTIFACTS={{ quote(cargo_target_dir + "/client-conformance") }} cargo test --package nervix-client-ruby --features ruby-tests --test host_suite

# Test an already-prepared gem; no compiler or package manager runs inside minitest.
test-client-ruby-api-run:
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/client-conformance") }}
    results="$artifacts/ruby-boundary-results.txt"
    status=0
    NERVIX_CLIENT_CONFORMANCE_DIR="$artifacts" ruby -I "$artifacts/ruby/lib" \
        tests/client_conformance/ruby/suite/runner.rb boundary | tee "$results" || status=$?
    uv run --locked python -m scripts.client_suites check-run --host ruby --tier boundary "$results"
    exit "$status"

# Each property executable owns one embedded Ruby interpreter; the unit executable owns one too.
test-client-ruby *args: build-client-ruby
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-ruby-run {{ args }}

# CI already prepared the exact gem alongside its probes; run it without repackaging.
test-client-ruby-run *args:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} NERVIX_CLIENT_RUBY_TEST_ARTIFACTS={{ quote(cargo_target_dir + "/client-conformance") }} BOLERO_RANDOM_SEED="${BOLERO_RANDOM_SEED:-2026110803}" cargo test --package nervix-client-ruby --features ruby-tests --all-targets -- {{ args }}

# Collect the binding itself, executed by embedded Ruby, in the ordinary coverage toolchain.
coverage-client-ruby output=(cargo_target_dir / "client-ruby.lcov"):
    BOLERO_RANDOM_SEED="${BOLERO_RANDOM_SEED:-2026110803}" cargo llvm-cov --package nervix-client-ruby --features ruby-tests --lib --test columns --test fields --lcov --output-path {{ quote(output) }}

# Run the shared host runtime's unit tests: cancellation and deadlines, failures, batches and views.
test-client-host *args:
    cargo test --package nervix-client-host --lib -- {{ args }}

# Run the C ABI's unit tests, which read every accessor as a host does through the header's types.
test-client-ffi *args:
    cargo test --package nervix-client-ffi --lib -- {{ args }}

# Run the CLI's unit tests: argument parsing, statement dispatch and how it renders outcomes and
# session events. Its public session behavior is covered by the `tools/` scenarios.
test-nervix-cli *args:
    cargo test --package nervix-cli --all-targets -- {{ args }}

# Rewrite the client wire conformance corpus from the encoder's current output. Review the
# regenerated `corpus.report` before committing it: every client implementation is held to it.
update-client-wire-corpus:
    NERVIX_UPDATE_CLIENT_WIRE_CORPUS=1 cargo test --package nervix-client-wire --lib -- \
        tests::conformance

# Build the Python package `nervix_client` with maturin into a wheel under the conformance
# artifacts, and install it into two CPython 3.12 virtual environments: `python`, beside pyarrow,
# polars, pytest and mypy, which the probe and the package's suite run in, and `python-bare`, which
# holds the package and nothing else, for the boundary tier's packaging test. CPython 3.12 is the
# oldest the abi3 wheel supports.
build-client-python:
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/client-conformance") }}
    environment="${artifacts}/python"
    rm -rf "${environment}" "${artifacts}/wheels"
    uv venv --quiet --python 3.12 "${environment}"
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} uvx --from maturin==1.16.0 maturin build \
        --manifest-path crates/client-python/Cargo.toml --interpreter "${environment}/bin/python" \
        --out "${artifacts}/wheels"
    just cargo_target_dir={{ quote(cargo_target_dir) }} install-client-python

# Install a prepared wheel for the host suite, including its separate package-only environment.
# Restored CI jobs use the instrumented paced-driver wheel and run no compiler here.
install-client-python wheels_dir=(cargo_target_dir + "/client-conformance/wheels"):
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/client-conformance") }}
    environment="${artifacts}/python"
    bare="${artifacts}/python-bare"
    wheels_dir={{ quote(wheels_dir) }}
    wheels=("${wheels_dir}"/nervix_client-*.whl)
    if [[ "${#wheels[@]}" != 1 || ! -f "${wheels[0]}" ]]; then
        echo "expected exactly one built Python suite wheel in ${wheels_dir}" >&2
        exit 1
    fi
    uv venv --clear --quiet --python 3.12 "${environment}"
    uv venv --clear --quiet --python 3.12 "${bare}"
    uv pip install --quiet --python "${environment}/bin/python" pyarrow==26.0.0 polars==2.1.0 \
        pytest==9.2.0 mypy==2.4.1 "${wheels[0]}"
    uv pip install --quiet --python "${bare}/bin/python" "${wheels[0]}"

# Run the Python package's suite on its boundary tier, which needs no cluster, and hold its
# results to the boundary tests `tests/client-suites-inventory.toml` registers. `just test` runs it.
# The tier's packaging test loads the package from `python-bare`.
test-client-python-api: build-client-python
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run

# Run the boundary tier from the environment `build-client-python` built, compiling nothing.
test-client-python-api-run:
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/client-conformance") }}
    results="${artifacts}/python-boundary-results.txt"
    status=0
    (cd tests/client_conformance/python/suite && PYTHONDONTWRITEBYTECODE=1 \
        NERVIX_SUITE_BARE_PYTHON="${artifacts}/python-bare/bin/python" \
        "${artifacts}/python/bin/python" -m pytest boundary) | tee "${results}" || status=$?
    uv run --locked python -m scripts.client_suites check-run --host python --tier boundary \
        "${results}"
    exit "${status}"

# Run one host's cluster tier on one- and three-node clusters, building only what that host's
# suite starts: its artifacts and the scenario suite. `just test-client-conformance` runs every
# host's rows beside the probes.
test-client-python-cluster *args: tests-deps build-client-python
    cargo test --no-run --package nervix-scenarios --test scenarios
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-conformance-scenarios '@client_suite_python' {{ quote(args) }}

# Run the JVM suite's cluster tier on one and three nodes with the ordinary scenario runner.
test-client-jvm-cluster *args: tests-deps build-client-jvm-tests
    cargo test --no-run --package nervix-scenarios --test scenarios
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-jvm-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-conformance-scenarios '@client_suite_java' {{ quote(args) }}

# Run the native Ruby suite's cluster tier, without preparing unrelated host toolchains.
test-client-ruby-cluster *args: tests-deps build-client-ruby
    cargo test --no-run --package nervix-scenarios --test scenarios
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-ruby-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-conformance-scenarios '@client_suite_ruby' {{ quote(args) }}

# Qualify the native registration reader and Prism's receiver/reference and identity controls.
test-client-ruby-suite-reader:
    python3 -m unittest --verbose scripts.tests.test_client_suites_ruby

# Package the Java 21 API and this target's JNI library into one self-loading jar.
build-client-jvm:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} cargo build --package nervix-client-jvm
    just cargo_target_dir={{ quote(cargo_target_dir) }} package-client-jvm

# Package Java sources with the JNI library the native build already produced.
package-client-jvm:
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/client-conformance/java") }}
    classes="${artifacts}/classes"
    rm -rf "${classes}" && mkdir -p "${classes}/io/nervix/client/native"
    javac --release 21 -Xlint:all -Werror -d "${classes}" crates/client-jvm/java/io/nervix/client/*.java
    case "$(uname -s)" in
        Darwin) library=libnervix_client_jvm.dylib ;;
        *) library=libnervix_client_jvm.so ;;
    esac
    cp {{ quote(cargo_target_dir + "/debug") }}/"${library}" "${classes}/io/nervix/client/native/"
    jar --create --file "${artifacts}/nervix-client.jar" -C "${classes}" .
    mkdir -p "${artifacts}/probe"
    javac --release 21 -Xlint:all -Werror -cp "${artifacts}/nervix-client.jar" \
        -d "${artifacts}/probe" tests/client_conformance/java/Probe.java

# Compile the JVM suite beside the already built jar.
build-client-jvm-tests: build-client-jvm
    just cargo_target_dir={{ quote(cargo_target_dir) }} package-client-jvm-tests

# Compile the Java suite and embedded-JVM property fixture against the packaged jar.
package-client-jvm-tests:
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/client-conformance/java") }}
    junit="$(bash scripts/download_junit.sh "${artifacts}")"
    rm -rf "${artifacts}/tests"
    mkdir -p "${artifacts}/tests"
    mapfile -t sources < <(rg --files tests/client_conformance/java/suite -g '*.java' | sort)
    javac --release 21 -Xlint:all -Werror -cp "${artifacts}/nervix-client.jar:${junit}" \
        -d "${artifacts}/tests" crates/client-jvm/tests/java/io/nervix/client/Properties.java \
        "${sources[@]}"
    mkdir -p "${artifacts}/tests/META-INF/services"
    printf '%s\n' io.nervix.client.suite.support.Results > "${artifacts}/tests/META-INF/services/org.junit.platform.launcher.TestExecutionListener"

# Hold the Java 21 API to its host ownership and bulk-column contracts.
test-client-jvm-api: build-client-jvm-tests
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-jvm-api-run

# Run prepared Java boundary fixtures without rebuilding their native prerequisite.
test-client-jvm-api-run:
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/client-conformance/java") }}
    results="${artifacts}/java-boundary-results.txt"
    status=0
    NERVIX_CLIENT_JVM_JAR="${artifacts}/nervix-client.jar" java -Xcheck:jni \
        -cp "${artifacts}/nervix-client.jar:${artifacts}/tests:${artifacts}/junit-platform-console-standalone.jar" \
        org.junit.platform.console.ConsoleLauncher execute --scan-class-path "${artifacts}/tests" \
        --include-tag boundary --include-classname '.*' --fail-if-no-tests --disable-banner --details summary \
        --config 'junit.jupiter.testclass.order.default=org.junit.jupiter.api.ClassOrderer$OrderAnnotation' \
        | tee "${results}" || status=$?
    uv run --locked python -m scripts.client_suites check-run --host java --tier boundary "${results}"
    exit "${status}"

# Exercise the actual JNI implementations and Java classes in one embedded JVM.
test-client-jvm: test-client-jvm-api
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} BOLERO_RANDOM_SEED="${BOLERO_RANDOM_SEED:-2026110404}" cargo test --package nervix-client-jvm --features jvm-tests --lib

# Run one JNI regression after build-client-jvm-tests prepared its Java classes.
test-client-jvm-case filter:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} cargo test --package nervix-client-jvm --features jvm-tests --lib -- {{ quote(filter) }} --exact --nocapture

# Replay a named, provenance-recorded JNI test executable without Cargo rebuilding its inputs.
test-client-jvm-executable executable *args:
    BOLERO_RANDOM_SEED="${BOLERO_RANDOM_SEED:-2026110404}" {{ quote(executable) }} {{ args }}

# Collect the JNI implementation counters from the embedded JVM's current native method table.
coverage-client-jvm output="lcov-client-jvm.info": build-client-jvm-tests
    CARGO_TARGET_DIR={{ quote(cargo_target_dir) }} cargo llvm-cov --package nervix-client-jvm --features jvm-tests --lib --lcov --output-path {{ quote(output) }}

# Check the native probe sources against the current headers and Java API without linking Rust.
check-client-probe-sources:
    #!/usr/bin/env bash
    set -euo pipefail
    cc -std=c11 -Wall -Wextra -Werror -pthread -fsyntax-only -I crates/client-ffi/include tests/client_conformance/c/probe.c
    c++ -std=c++17 -Wall -Wextra -Werror -pthread -fsyntax-only -I crates/client-ffi/include tests/client_conformance/cpp/probe.cpp
    classes={{ quote(cargo_target_dir + "/client-conformance/probe-check") }}
    mkdir -p "${classes}"
    javac --release 21 -Xlint:all -Werror -d "${classes}" crates/client-jvm/java/io/nervix/client/*.java tests/client_conformance/java/Probe.java
    python3 -c 'from pathlib import Path; p = Path("tests/client_conformance/python/probe.py"); compile(p.read_text(), str(p), "exec")'
    ruby -c tests/client_conformance/ruby/probe.rb

# Build what the cross-language client probes run: the shared Rust binding, the C and C++ probes
# linked against it, the JNI jar and Java probe, the native Ruby gem, the Python package in its virtual environment,
# the Go probe with its generated FlatBuffers code, and the TypeScript probe bundled with its generated code for Node.js
# and Bun. Every generated file lands under the artifacts directory, never in the source tree.
build-client-conformance: build-client-python build-client-jvm-tests build-client-ruby build-client-c-suites
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/client-conformance") }}
    library_dir={{ quote(cargo_target_dir + "/debug") }}
    schema="${PWD}/crates/client-wire/schema/session.fbs"
    mkdir -p "${artifacts}"
    cc -std=c11 -Wall -Wextra -Werror -pthread -I crates/client-ffi/include \
        tests/client_conformance/c/probe.c \
        -L "${library_dir}" -lnervix_client_ffi -Wl,-rpath,"${library_dir}" \
        -o "${artifacts}/c-probe"
    c++ -std=c++17 -Wall -Wextra -Werror -pthread -I crates/client-ffi/include \
        tests/client_conformance/cpp/probe.cpp \
        -L "${library_dir}" -lnervix_client_ffi -Wl,-rpath,"${library_dir}" \
        -o "${artifacts}/cpp-probe"
    rm -rf "${artifacts}/go" && mkdir -p "${artifacts}/go"
    cp tests/client_conformance/go/go.mod tests/client_conformance/go/go.sum \
        tests/client_conformance/go/*.go "${artifacts}/go/"
    flatc --go -o "${artifacts}/go" "${schema}"
    (cd "${artifacts}/go" && go build -o "${artifacts}/go-probe" .)
    rm -rf "${artifacts}/node-src" "${artifacts}/node" && mkdir -p "${artifacts}/node-src"
    cp tests/client_conformance/node/package.json tests/client_conformance/node/package-lock.json \
        tests/client_conformance/node/probe.ts "${artifacts}/node-src/"
    flatc --ts -o "${artifacts}/node-src/generated" "${schema}"
    (cd "${artifacts}/node-src" && npm ci --no-audit --no-fund && \
        ./node_modules/.bin/esbuild probe.ts --bundle --platform=node --format=esm \
            --target=es2022 --outfile="${artifacts}/node/probe.mjs")

# The two native host programs use the public header and the caller's Rust shared-library build.
# Sanitizers instrument host ownership and buffers; Rust coverage instruments the binding separately.
build-client-c-suites:
    cargo build --package nervix-client-ffi
    just cargo_target_dir={{ quote(cargo_target_dir) }} build-client-c-suites-hosts

# Compile only the host programs after the binding has been built. No test invokes a compiler.
build-client-c-suites-hosts:
    #!/usr/bin/env bash
    set -euo pipefail
    artifacts={{ quote(cargo_target_dir + "/client-conformance") }}
    library_dir={{ quote(cargo_target_dir + "/debug") }}
    mkdir -p "${artifacts}"
    for host in c cpp; do
        if [[ "${host}" == c ]]; then
            compiler="${CC:-cc}"
            standard=c11
            source=tests/client_conformance/c/suite/main.c
        else
            compiler="${CXX:-c++}"
            standard=c++17
            source=tests/client_conformance/cpp/suite/main.cpp
        fi
        "${compiler}" -std="${standard}" -Wall -Wextra -Werror -pthread \
            -I crates/client-ffi/include "${source}" -L "${library_dir}" \
            -lnervix_client_ffi -Wl,-rpath,"${library_dir}" -o "${artifacts}/${host}-suite"
        "${compiler}" -std="${standard}" -Wall -Wextra -Werror -pthread -g -O1 \
            -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer \
            -I crates/client-ffi/include "${source}" -L "${library_dir}" \
            -lnervix_client_ffi -Wl,-rpath,"${library_dir}" -o "${artifacts}/${host}-suite-sanitized"
    done

# Each boundary tier is held to the inventory once in each instrumentation mode.
test-client-c-api:
    just cargo_target_dir={{ quote(cargo_target_dir) }} build-client-c-suites
    cargo test --package nervix-client-ffi --test native_suites c_application_suite -- --exact --nocapture

test-client-cpp-api:
    just cargo_target_dir={{ quote(cargo_target_dir) }} build-client-c-suites
    cargo test --package nervix-client-ffi --test native_suites cpp_application_suite -- --exact --nocapture

# Run one native host's boundary tier from its prepared ordinary and sanitized programs, without
# building them, and hold each run to the inventory.
test-client-native-api-run host:
    #!/usr/bin/env bash
    set -euo pipefail
    host={{ quote(host) }}
    case "${host}" in c|cpp) ;; *) echo "unknown native suite host: ${host}" >&2; exit 2 ;; esac
    artifacts={{ quote(cargo_target_dir + "/client-conformance") }}
    for suffix in '' '-sanitized'; do
        results="${artifacts}/${host}${suffix}-boundary-results.txt"
        status=0
        "${artifacts}/${host}-suite${suffix}" boundary | tee "${results}" || status=$?
        uv run --locked python -m scripts.client_suites check-run --host "${host}" \
            --tier boundary "${results}"
        if [[ "${status}" != 0 ]]; then exit "${status}"; fi
    done

# A focused native suite run builds no JVM/Python/independent-client artifacts.
test-client-c-cluster *args: tests-deps build-client-c-suites
    cargo test --no-run --package nervix-scenarios --test scenarios
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-native-api-run c
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-native-api-run cpp
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-conformance-scenarios '@client_suite_c or @client_suite_cpp' {{ quote(args) }}

# Qualify every prepared boundary tier before any conformance cluster is started. A packaging
# failure ends the run here, including local calls that do not pass through CI's steps.
test-client-suites-api-run:
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-jvm-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-ruby-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-native-api-run c
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-native-api-run cpp

validate-client-c-suites:
    uv run --locked python -m scripts.client_suites validate --host c --host cpp

# Build the probes, the client library and the scenario suite the conformance run starts, so
# `test-client-conformance-run` compiles nothing when it follows. The sizing owner sizes each Cargo
# invocation from the machine right before it starts.
build-client-conformance-tests: (run-with-jobs "build-client-conformance-tests-targets" "")

[private]
build-client-conformance-tests-targets: tests-deps build-client-conformance
    cargo test --no-run --package nervix-scenarios --test scenarios

# Run the cross-language client probes against in-process clusters. Every probe prints the same
# report, which the scenario compares with its one expected report. Select runtimes with a tag
# expression, for example `just test-client-conformance '@client_probe_python or @client_probe_java'`.
test-client-conformance tags="@client_conformance_toolchain or @client_suite_python" *args: build-client-conformance-tests
    just test-client-conformance-run {{ quote(tags) }} {{ args }}

# Verify typed inspection through the three native libraries, preparing only their artifacts.
test-native-inspection-host:
    cargo test --package nervix-client-host --lib -- tests::inspection::inspection_views_preserve_boundary_values --exact --nocapture

# Discover only the changed owners' compiled property targets; execute no generated cases.
validate-native-inspection-properties:
    #!/usr/bin/env bash
    set -euo pipefail
    uv run --locked python - <<'PY'
    from pathlib import Path
    from scripts.bolero import discover_package, load_inventory, package_manifests
    inventory = load_inventory()
    manifests = package_manifests()
    for package in ("nervix-client-host", "nervix-client-python"):
        targets = tuple(target for target in inventory.targets if target.package == package)
        compiled = discover_package(package, manifests[package], targets)
        observed = {(kind, item["test_name"], Path(item["work_dir"]).resolve()) for kind, item in compiled}
        expected = {(target.test_target, target.test, target.work_dir.resolve()) for target in targets}
        assert observed == expected, (package, observed, expected)
        print(f"{package}: discovered={len(compiled)} executed=0 completed=0")
    PY

# Focused ordinary counters for native inspection owners; prepared JVM fixtures stay unchanged.
coverage-native-inspection output="lcov-workspace.info":
    cargo llvm-cov --package nervix-client-host --package nervix-client-python --package nervix-client-ruby --package nervix-client-jvm --features nervix-client-ruby/ruby-tests,nervix-client-jvm/jvm-tests --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- --skip bolero_

test-native-inspection-python:
    cargo test --package nervix-client-python --lib -- inspection:: --skip bolero_ --nocapture

test-native-binding-inspection *args: tests-deps build-client-python build-client-ruby build-client-jvm-tests
    cargo test --no-run --package nervix-scenarios --test scenarios
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-ruby-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-jvm-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-conformance-scenarios '@native_binding_inspection' {{ quote(args) }}

# Exercise upload completion, retained retries and typed identity conflicts in every binding host.
test-client-upload-conflict-conformance: build-web-console wasm-processor-guests download-onnxruntime build-client-conformance
    just test-client-conformance-run '@client_upload_failure' --retry 0

# Run the conformance scenarios from what `build-client-conformance-tests` built. The input is an
# absolute pattern because the scenario binary walks a relative one from the working directory, the
# whole build directory included, before it starts a scenario.
test-client-conformance-run tags="@client_conformance_toolchain or @client_suite_python" *args:
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-suites-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-conformance-scenarios {{ quote(tags) }} {{ quote(args) }}

# Execute the selected scenarios after their caller qualified the prepared host's boundary tier.
[private]
test-client-conformance-scenarios tags="@client_conformance_toolchain or @client_suite_python" *args:
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export NERVIX_CLIENT_CONFORMANCE_DIR={{ quote(cargo_target_dir + "/client-conformance") }}
    export NERVIX_CLIENT_LIBRARY={{ quote(cargo_target_dir + "/debug/libnervix_client_ffi.so") }}
    cargo test --package nervix-scenarios --test scenarios -- --suite client-conformance \
        --input {{ quote(justfile_directory() / "tests/features/runtime/{client_conformance,client_suites,native_binding_inspection}.feature") }} \
        --tags {{ quote(tags) }} {{ quote(args) }}

test-runtime-state-capabilities: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --features testing --package nervix-server --doc runtime::

# Validate the small unsafe boundary used by deduplicator expiration tracking.
test-expiry-map:
    cargo test --package nervix-expiry-map

# Test the standalone broadcast channel and its byte reservations.
test-relay-channel *args:
    cargo test --package nervix-relay-channel --lib -- {{ args }}

# Run just this package's models with the common evidence and weakening checks.
test-relay-channel-loom phase="run":
    #!/usr/bin/env bash
    set -euo pipefail
    python3 - {{ quote(phase) }} {{ quote(cargo_target_dir) }} <<'PYTHON'
    import sys
    from pathlib import Path
    from scripts import loom_models

    root = Path.cwd()
    target = Path(sys.argv[2]).resolve()
    inventory = loom_models.parse_inventory((root / loom_models.INVENTORY).read_text())
    invariants = tuple(model for model in inventory.invariants if model.package == "nervix-relay-channel")
    identities = {model.id for model in invariants}
    qualifications = tuple(item for item in inventory.qualifications if item.invariant in identities)
    selected = loom_models.Inventory(invariants, qualifications)
    commands = loom_models.Commands(root)
    if sys.argv[1] == "qualify":
        raise SystemExit(loom_models.qualify(commands, selected, target))
    if sys.argv[1] != "run":
        raise SystemExit("expected run or qualify")
    report = target / "relay-channel-loom.json"
    raise SystemExit(loom_models.run_models(commands, selected, target, "", report=report))
    PYTHON

test-relay-channel-miri *args:
    MIRIFLAGS="-Zmiri-disable-isolation" BOLERO_RANDOM_ITERATIONS=4 BOLERO_RANDOM_MAX_LEN=512 \
        RUSTFLAGS={{ quote(nightly_rustflags) }} \
        {{ build_parallelism }} cargo relay-channel-miri -- \
        +{{ nightly_toolchain }} miri test --package nervix-relay-channel --lib -- {{ args }}

# Exercise deliberate changes to admission, turns, cancellation, delivery and standstill invariants.
# Each selector must continue to identify a mutation when the product code changes.
test-relay-channel-mutants *args:
    #!/usr/bin/env bash
    set -euo pipefail
    selectors=(
        'replace > with >= in State::direct_reserve$'
        'replace \|\| with && in State::direct_reserve$'
        'replace match guard state.waiting != 0 with false in Writer::try_reserve$'
        'replace Granter::remove_cancelled with \(\)$'
        'replace == with != in Granter::finish$'
        'replace Publication<T>::arm_wait with \(\)$'
        'replace Log<T>::link with \(\)$'
        'replace Slot<T>::release with \(\)$'
        'replace <impl Drop for Member<T>>::drop with \(\)$'
        'replace Channel<T, K>::finish_retirements with \(\)$'
        'replace != with == in Snapshot<T, K>::check$'
        'replace Line::grant_next -> Option<Waker> with None$'
        'delete ! in Line::grant_next$'
        'replace \|\| with && in Line::take_free$'
        'replace <impl Drop for Turn<..>>::drop with \(\)$'
        'replace < with <= in Turn<..>::poll$'
        'replace Places::close with \(\)$'
        'replace Unread<T>::drop_empty_slots with \(\)$'
        'replace Unread<T>::take_matching -> Vec<T> with vec!\[\]$'
        'replace <= with > in Unread<T>::first_after$'
        'replace Unread<T>::wake_later with \(\)$'
        'replace Inbox<T>::poll_look -> Poll<Option<\(Ticket, R\)>> with Poll::from\(None\)$'
        'replace Inbox<T>::newest -> Option<Ticket> with None$'
        'replace Inbox<T>::next_after -> Option<Ticket> with None$'
        'replace Inbox<T>::contains -> bool with (true|false)$'
        'replace Inbox<T>::push_ahead -> Result<\(\), Vec<T>> with Ok\(\(\)\)$'
        'replace Inbox<T>::visit_unread with \(\)$'
        'replace Inbox<T>::end with \(\)$'
        'replace Inbox<T>::end_and_take_unread -> Vec<T> with vec!\[\]$'
    )
    # The ordinary tests never compile the cfg(kani) proof modules, so no test can catch a mutant
    # of them; `just test-kani` owns their evidence.
    arguments=(--package nervix-relay-channel --timeout 10 --exclude 'kani_proofs.rs')
    for selector in "${selectors[@]}"; do arguments+=(--re "$selector"); done
    listed=$(cargo mutants "${arguments[@]}" --list)
    for selector in "${selectors[@]}"; do
        if ! rg --quiet -- "$selector" <<< "$listed"; then
            echo "Missing relay channel mutation matching $selector" >&2
            exit 1
        fi
    done
    # These tests use direct calls or controlled polls for the mutated transitions, so a faulty
    # wake-up or grant yields a test assertion without depending on a test process timeout.
    cases=(
        budget::slots::tests::publication_keys_round_trip_and_retire_without_wrapping
        budget::tests::a_blocked_head_applies_the_return_without_granting_the_follower
        channel::tests::an_empty_channel_starts_with_admission_disabled
        channel::tests::capture_finishes_an_unsubscribe_that_was_cancelled_before_the_seal_drained
        channel::tests::dropping_the_channel_frees_the_retained_position_of_a_suspended_reader
        generation::tests::dropping_a_watch_removes_its_waiter_from_the_publication_path
        inbox::tests::a_reader_learns_how_far_its_items_go_without_taking_one
        inbox::tests::a_reader_looks_through_its_items_and_leaves_them_where_they_are
        inbox::tests::a_reader_takes_every_item_in_order_and_then_sees_the_end
        inbox::tests::a_reader_that_looked_at_everything_hears_of_the_next_item_and_of_the_end
        inbox::tests::a_visit_reaches_every_item_that_nobody_took_or_withdrew
        inbox::tests::an_inbox_whose_reader_is_gone_gives_back_what_it_had_not_taken
        inbox::tests::items_that_come_back_go_ahead_of_those_that_follow_them
        inbox::tests::the_items_that_belong_together_leave_in_order_and_the_others_stay
        inbox::tests::withdrawn_items_leave_no_growing_trace_behind_an_unread_one
        log::tests::draining_slots_allows_the_writer_to_reuse_its_own_blocks
        places::tests::a_sender_that_leaves_the_line_gives_back_its_turn_once
        places::tests::closing_ends_the_line_and_leaves_a_granted_place_to_its_sender
        places::tests::waiting_senders_get_their_places_in_the_order_they_asked
        tests::a_later_small_request_leaves_room_for_the_head
        tests::a_live_shrink_keeps_charges_and_refuses_new_overage
        tests::dropping_the_channel_ends_sends_and_delivers_the_items_it_already_holds
        tests::restoration_refuses_impossible_positions_reader_counts_and_total_weight
        tests::standstill_round_trips_each_position_weight_and_closed_end
        tests::strict_fit_uses_the_whole_reservation
        waiters::tests::cancellation_after_charging_and_before_delivery_refunds_only_a_real_grant
        waiters::tests::cancelling_a_follower_unlinks_it_while_the_head_is_still_waiting
    )
    {{ build_parallelism }} cargo relay-channel-mutants -- \
        mutants "${arguments[@]}" {{ args }} -- -- --exact "${cases[@]}"

# Run the standalone channel workloads. Keep releases comparable with the recorded baseline.
bench-relay-channel *args:
    cargo bench --package nervix-relay-channel --bench weighted -- {{ args }}

# Bolero reads its checked-in corpus from the source tree, which Miri's isolation forbids, so the
# Miri run lifts isolation and bounds the property's random cases beside that corpus.
test-expiry-map-miri *args:
    MIRIFLAGS="-Zmiri-disable-isolation" BOLERO_RANDOM_ITERATIONS=4 BOLERO_RANDOM_MAX_LEN=512 \
        RUSTFLAGS={{ quote(nightly_rustflags) }} RUSTDOCFLAGS={{ quote(nightly_rustdocflags) }} \
        {{ build_parallelism }} cargo expiry-map-miri -- \
        +{{ nightly_toolchain }} miri test --package nervix-expiry-map -- {{ args }}

test-expiry-map-mutants:
    {{ build_parallelism }} cargo expiry-map-mutants -- mutants --package nervix-expiry-map --timeout 120

# Walk the Plexus completion graph and fail on any branch that cannot be completed by accepting the
# suggestions the parser itself offers. Kept out of `just test` because it saturates every core for
# tens of seconds; CI runs it once the main tests have passed.
plexus-completion-walk *args:
    cargo test -p nervix-plexus --test completion_walk -- {{ args }}

# The same walk with deduplication relaxed, reaching branches the gating budget stops short of.
# Reports without failing: this is for finding new ones, not for gating.
plexus-completion-walk-deep *args:
    cargo test -p nervix-plexus --test completion_walk -- \
      --report-only --signature-window 8 --max-states 1000000 {{ args }}

# Build every test binary the workspace coverage run executes, under the instrumentation of
# `cargo llvm-cov` and into its target directory, so `test-coverage-run` compiles nothing.
test-coverage-build: coverage-clean-workspace test-coverage-binaries

# Build the workspace's test binaries beside what the target directory already holds, and record
# the test executables a run starts. CI builds them after the scenario suite, so both share one
# target directory and their dependencies compile once. The sizing owner sizes each Cargo invocation
# from the machine right before it starts.
test-coverage-binaries: (run-with-jobs "test-coverage-binaries-targets" "")

[private]
test-coverage-binaries-targets: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    # Merge ordinary-mode coverage for the packages that own an execution mode into the workspace
    # profile without running modeled primitives outside their runner. Model checks are not
    # product coverage, so no Shuttle, Loom, Turmoil or diagnostic build contributes to it.
    mode_packages=(
        nervix-client-core
        'nervix-connector*'
        nervix-consensus
        nervix-deadlock
        nervix-dns
        nervix-execution
        nervix-interconnect
        nervix-model-harness
        nervix-paced-simulation
        nervix-primitives
        nervix-rate-limit
        nervix-relay-channel
        nervix-staging-room
        nervix-storage-keys
        nervix-tls
        nervix-scenarios
        nervix-server
        nervix-wasm
    )
    workspace_exclusions=()
    for package in "${mode_packages[@]}"; do
        workspace_exclusions+=(--exclude "${package}")
    done
    # The environment and target directory `cargo llvm-cov` builds with, so the report finds every
    # binary current.
    source <(cargo llvm-cov show-env --sh 2>/dev/null)
    export CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/llvm-cov-target") }}
    export NERVIX_CLIENT_JVM_TEST_ARTIFACTS="${CARGO_TARGET_DIR}/client-conformance/java"
    just cargo_target_dir="$CARGO_TARGET_DIR" build-client-jvm-tests
    just cargo_target_dir={{ quote(cargo_target_dir) }} build-paced-simulation-python dev "$CARGO_TARGET_DIR"
    just cargo_target_dir={{ quote(cargo_target_dir) }} install-client-python {{ quote(cargo_target_dir + "/paced-simulation/wheels") }}
    # The boundary integration harness starts prepared native programs. Build their shared
    # library under these same flags, then keep the programs at the archive's stable host path;
    # their run paths still name the instrumented library in llvm-cov-target/debug.
    just cargo_target_dir={{ quote(cargo_target_dir + "/llvm-cov-target") }} build-client-c-suites
    mkdir -p {{ quote(cargo_target_dir + "/client-conformance") }}
    for host in c cpp; do
        for suffix in '' '-sanitized'; do
            install -m 755 "${CARGO_TARGET_DIR}/client-conformance/${host}-suite${suffix}" \
                {{ quote(cargo_target_dir + "/client-conformance") }}/"${host}-suite${suffix}"
        done
    done
    messages={{ quote(justfile_directory() + "/target/unit-tests/cargo-messages.jsonl") }}
    mkdir -p "$(dirname "${messages}")"
    : > "${messages}"
    coverage() { cargo test --no-run --message-format=json-render-diagnostics "$@" >> "${messages}"; }
    coverage --all-targets --all-features --workspace "${workspace_exclusions[@]}"
    # The server's own tests and the harness regressions: every test but the scenario suite, which
    # runs in its own job.
    coverage --lib --benches --features testing --package nervix-server
    coverage --test harness_liveness --package nervix-scenarios
    coverage --all-targets \
        --package nervix-client-core \
        --package 'nervix-connector*' \
        --package nervix-consensus \
        --package nervix-deadlock \
        --package nervix-dns \
        --package nervix-execution \
        --package nervix-interconnect \
        --package nervix-model-harness \
        --package nervix-paced-simulation \
        --package nervix-rate-limit \
        --package nervix-relay-channel \
        --package nervix-staging-room \
        --package nervix-storage-keys \
        --package nervix-tls \
        --package nervix-wasm
    coverage --all-targets --features native --package nervix-primitives
    # Carry the exact instrumented native extension the Ruby host suite loads at run time.
    cargo build --package nervix-client-ruby --features ruby-tests
    LLVM_PROFILE_FILE=/dev/null just cargo_target_dir="$CARGO_TARGET_DIR" package-client-ruby
    python3 -m scripts.unit_test_archive plan

# Run the workspace's tests from the binaries `test-coverage-build` left or a restored archive
# holds, and write their coverage. It compiles nothing: it starts each test executable directly, so
# a run needs neither the build nor a cache.
test-coverage-run:
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    # The profiles go where `cargo llvm-cov report` reads them, beside the executables.
    source <(CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/llvm-cov-target") }} cargo llvm-cov show-env --sh 2>/dev/null)
    python3 -m scripts.unit_test_archive run
    just cargo_target_dir={{ quote(cargo_target_dir + "/llvm-cov-target") }} test-client-jvm-api-run
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path lcov-workspace.info
    # The checkout path the report's sources lie below, which `coverage-merge` strips from them.
    pwd -P > coverage-source-root.txt

test-coverage: test-coverage-build test-coverage-run

# Write the archive the tests job restores: the executables `test-coverage-binaries` left and the
# generated inputs a test reads, which `scripts/unit_test_archive.py` names.
test-coverage-pack archive:
    python3 -m scripts.unit_test_archive pack {{ quote(archive) }}

# Restore the archive `test-coverage-pack` wrote into a checkout of the same revision and path,
# checking every file it holds and the shared libraries its executables load.
test-coverage-unpack archive:
    python3 -m scripts.unit_test_archive unpack {{ quote(archive) }}
    just cargo_target_dir={{ quote(cargo_target_dir) }} install-client-python {{ quote(cargo_target_dir + "/paced-simulation/wheels") }}

# Hold the unit archive and its build/restore workflow to the generated-input contract.
test-unit-test-archive:
    python3 -m unittest scripts.tests.test_unit_test_archive

# Build the scenario suite and the binaries its scenarios start, under the instrumentation of
# `cargo llvm-cov`, so `test-scenarios-coverage-run` compiles nothing. Cargo holds a target directory
# for one build at a time, so each helper binary builds beside the suite in a directory of its own,
# and is then installed into the target directory of `cargo llvm-cov`, where the suite starts it and
# `cargo llvm-cov report` reads it. The builds start together, and the sizing owner admits each Cargo
# invocation when the machine has room for it.
test-scenarios-coverage-build: (run-with-jobs "test-scenarios-coverage-build-targets" "")

[private]
test-scenarios-coverage-build-targets: build-deps coverage-clean-workspace test-scenarios-coverage-binaries
    #!/usr/bin/env bash
    set -euo pipefail
    suite={{ quote(cargo_target_dir + "/llvm-cov-target/debug") }}
    tools={{ quote(coverage_tools_dir) }}
    install -m 755 {{ quote(cargo_target_dir + "/debug/nervix-plexus-format") }} "${suite}/nervix-plexus-format"
    install -m 755 "${tools}/cli/debug/nervix-cli" "${suite}/nervix-cli"
    install -m 755 "${tools}/deadlock-report/debug/nervix-deadlock-report" "${suite}/nervix-deadlock-report"
    install -m 755 "${tools}/paced-simulation/debug/nervix-paced-simulation" "${suite}/nervix-paced-simulation"
    install -m 755 "${tools}/paced-simulation/debug/libnervix_client_python.so" "${suite}/libnervix_client_python.so"
    install -m 755 "${tools}/paced-simulation/debug/libnervix_client_ffi.so" "${suite}/libnervix_client_ffi.so"

[private, parallel]
test-scenarios-coverage-binaries: test-scenarios-coverage-suite build-plexus-format build-test-cli (coverage-cli-binary (coverage_tools_dir / "cli")) (coverage-deadlock-report-binary (coverage_tools_dir / "deadlock-report")) (coverage-paced-simulation-binaries (coverage_tools_dir / "paced-simulation"))

[private]
test-scenarios-coverage-suite:
    eval "$(cargo llvm-cov show-env --sh 2>/dev/null)" && \
        CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/llvm-cov-target") }} \
        PLAYWRIGHT_DRIVER_CACHE_DIR={{ quote(scenario_playwright_driver_dir) }} \
        cargo test --no-run --package nervix-scenarios --test scenarios

# Run the scenario suite from the binaries `test-scenarios-coverage-build` left, and write the
# coverage of the suite and of the paced-simulation Python driver.
test-scenarios-coverage-run: install-paced-simulation-python (install-client-python (cargo_target_dir + "/paced-simulation/wheels"))
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-deadlock-report") }}
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    export NERVIX_PACED_SIMULATION_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-paced-simulation") }}
    export NERVIX_PACED_SIMULATION_PYTHON={{ quote(cargo_target_dir + "/paced-simulation/python/bin/python") }}
    export NERVIX_CLIENT_LIBRARY={{ quote(cargo_target_dir + "/llvm-cov-target/debug/libnervix_client_ffi.so") }}
    export NERVIX_CLIENT_CONFORMANCE_DIR={{ quote(cargo_target_dir + "/client-conformance") }}
    export PLAYWRIGHT_DRIVER_CACHE_DIR={{ quote(scenario_playwright_driver_dir) }}
    source <(CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/llvm-cov-target") }} cargo llvm-cov show-env --sh 2>/dev/null)
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    collection_dir="$(mktemp -d {{ quote(cargo_target_dir + "/paced-simulation-coverage.XXXXXX") }})"
    export COVERAGE_FILE="${collection_dir}/python.coverage"
    export PYTHONPATH="{{ justfile_directory() }}/scripts/paced_simulation_coverage${PYTHONPATH:+:${PYTHONPATH}}"
    export COVERAGE_PROCESS_START="{{ justfile_directory() }}/scripts/paced_simulation_coverage/coverage.ini"
    uv run --no-project --with coverage==7.11.0 cargo llvm-cov --no-report \
        --package nervix-scenarios --test scenarios
    uvx --from coverage==7.11.0 coverage combine --data-file "${collection_dir}/python.coverage"
    mkdir -p {{ quote(cargo_target_dir + "/paced-simulation") }}
    uvx --from coverage==7.11.0 coverage lcov --data-file "${collection_dir}/python.coverage" \
        -o "{{ cargo_target_dir }}/paced-simulation/python.lcov"
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path lcov-workspace.info
    pwd -P > coverage-source-root.txt

test-scenarios-coverage: test-scenarios-coverage-build test-scenarios-coverage-run

# Write the archive the scenario shards restore: the executables `test-scenarios-coverage-build`
# left and the generated inputs a scenario run reads, which `scripts/scenario_shards.py` names.
test-scenarios-coverage-pack archive:
    python3 -m scripts.scenario_shards pack {{ quote(archive) }}

# Restore the archive `test-scenarios-coverage-pack` wrote into a checkout of the same revision and
# path, checking every file it holds and the shared libraries its executables load.
test-scenarios-coverage-unpack archive:
    python3 -m scripts.scenario_shards unpack {{ quote(archive) }}
    just cargo_target_dir={{ quote(cargo_target_dir) }} install-paced-simulation-python
    just cargo_target_dir={{ quote(cargo_target_dir) }} install-client-python {{ quote(cargo_target_dir + "/paced-simulation/wheels") }}

# Run one shard, written INDEX/COUNT, of the scenario suite from the executables a restored archive
# holds, and write the coverage of the shard and of the paced-simulation Python driver. It compiles
# nothing: it runs the scenario executable directly, so a shard needs neither the build nor a cache.
test-scenarios-coverage-shard shard:
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-deadlock-report") }}
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    export NERVIX_PACED_SIMULATION_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-paced-simulation") }}
    export NERVIX_PACED_SIMULATION_PYTHON={{ quote(cargo_target_dir + "/paced-simulation/python/bin/python") }}
    export NERVIX_CLIENT_LIBRARY={{ quote(cargo_target_dir + "/llvm-cov-target/debug/libnervix_client_ffi.so") }}
    export NERVIX_CLIENT_CONFORMANCE_DIR={{ quote(cargo_target_dir + "/client-conformance") }}
    collection_dir="$(mktemp -d {{ quote(cargo_target_dir + "/paced-simulation-coverage.XXXXXX") }})"
    export COVERAGE_FILE="${collection_dir}/python.coverage"
    export PYTHONPATH="{{ justfile_directory() }}/scripts/paced_simulation_coverage${PYTHONPATH:+:${PYTHONPATH}}"
    export COVERAGE_PROCESS_START="{{ justfile_directory() }}/scripts/paced_simulation_coverage/coverage.ini"
    # The profiles go where `cargo llvm-cov report` reads them, beside the restored executables.
    source <(CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/llvm-cov-target") }} cargo llvm-cov show-env --sh 2>/dev/null)
    just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    executable="$(python3 -m scripts.scenario_shards executable)"
    uv run --no-project --with coverage==7.11.0 "${executable}" --shard {{ quote(shard) }}
    # A shard may hold no run of the Python driver, and then it has no Python coverage to report.
    if compgen -G "${collection_dir}/python.coverage.*" > /dev/null; then
        uvx --from coverage==7.11.0 coverage combine --data-file "${collection_dir}/python.coverage"
        mkdir -p {{ quote(cargo_target_dir + "/paced-simulation") }}
        uvx --from coverage==7.11.0 coverage lcov --data-file "${collection_dir}/python.coverage" \
            -o "{{ cargo_target_dir }}/paced-simulation/python.lcov"
    else
        echo "Shard {{ shard }} ran no paced-simulation Python driver, so it reports no Python coverage."
    fi
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path lcov-workspace.info
    pwd -P > coverage-source-root.txt

# Remove collected profiles and instrumented workspace artifacts before collecting a new revision.
# Append recipes retain artifacts, so a source move can otherwise leave stale line mappings beside
# the current ones in a report.
coverage-clean-workspace:
    cargo llvm-cov clean --workspace

# Discard old counters before measuring revised sources, retaining instrumented build artifacts.
coverage-clean-profiles:
    cargo llvm-cov clean --profraw-only

# Rewrite lcov-workspace.info and its checkout path from the profiles the last coverage recipe
# collected, over the sources of every workspace package, so crate lines the server's tests executed
# are measured as CI measures them. `coverage-merge` then maps it onto the repository.
coverage-report-workspace *args:
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path lcov-workspace.info {{ args }}
    pwd -P > coverage-source-root.txt

# Merge ordinary coverage into the one repository-relative lcov-workspace.info that every coverage
# consumer reads, and record its inputs, counts and dropped records in
# target/coverage-merge/record.json. An input is a producer's artifact directory or one report, each
# with the coverage-source-root.txt its producer wrote; CI names the three ordinary artifacts, and
# names tooling-only extras with --python-input while preserving required Rust inputs. With
# no inputs this merges the lcov-workspace.info that test-coverage wrote, in place. It fails,
# writing no report, when the report would be incomplete.
coverage-merge *inputs:
    python3 -m scripts.coverage_merge --output lcov-workspace.info --record {{ quote(cargo_target_dir + "/coverage-merge/record.json") }} {{ inputs }}

# Exercise the merge's source mapping, its integrity failures and its CI contract.
test-coverage-merge:
    python3 -m unittest scripts.tests.test_coverage_merge

# Retain the merge's own measured line coverage beside the other Python tooling reports.
coverage-merge-runner:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{ cargo_target_dir }}/coverage-merge"
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file "{{ cargo_target_dir }}/coverage-merge/python.coverage" --branch --source=scripts.coverage_merge,scripts.tests.test_coverage_merge -m unittest scripts.tests.test_coverage_merge
    "${coverage[@]}" lcov --data-file "{{ cargo_target_dir }}/coverage-merge/python.coverage" -o "{{ cargo_target_dir }}/coverage-merge/python.lcov"

# Record the selection the full coverage union is derived from in
# target/coverage-full/selection.json: the run's event and pull request label snapshot, whether the
# tested diff required the suites and the Bolero call, the run, its attempt, the tested revision and,
# in CI, each producer job's result from the needs context. Without arguments it records a local
# selection, whose labels name the label-enabled producers collected locally.
coverage-full-select *args:
    python3 -m scripts.coverage_full select --output {{ quote(cargo_target_dir + "/coverage-full/selection.json") }} {{ quote(args) }}

# Combine every coverage producer the recorded selection requires into one workspace line-coverage
# union, target/coverage-full/lcov-full.info, with its record, its contributor breakdown and the lines
# each contribution covered beyond the ordinary report. An input is a downloaded artifact directory,
# an attempt directory, the ordinary lcov-workspace.info or one record; --selection <path> names a
# retained selection instead. It reads reports and records only, so repeating it over retained
# artifacts at the tested revision gives the same lines, and it fails, writing no report, when an
# input is missing, stale, foreign, corrupt, incomplete or not selected.
coverage-full *inputs:
    python3 -m scripts.coverage_full union --selection {{ quote(cargo_target_dir + "/coverage-full/selection.json") }} --directory {{ quote(cargo_target_dir + "/coverage-full") }} {{ quote(inputs) }}

# Exercise the union's selection, validation, attribution and CI contract.
test-coverage-full:
    python3 -m unittest scripts.tests.test_coverage_full scripts.tests.test_ci_execution_policy

# Retain the union's own measured line coverage beside the other Python tooling reports.
coverage-full-runner:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{ cargo_target_dir }}/coverage-full"
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file "{{ cargo_target_dir }}/coverage-full/python.coverage" --branch --source=scripts.coverage_full,scripts.tests.test_coverage_full,scripts.tests.test_ci_execution_policy -m unittest scripts.tests.test_coverage_full scripts.tests.test_ci_execution_policy
    "${coverage[@]}" lcov --data-file "{{ cargo_target_dir }}/coverage-full/python.coverage" -o "{{ cargo_target_dir }}/coverage-full/python.lcov"

# Report CRAP over the merged ordinary workspace report as the coverage job does: the pinned cargo-crap
# scores the repository's Rust sources against the report and writes target/crap-report/crap.json
# and crap.md. No score fails the recipe. It fails only when the analysis is vacuous: the merge record
# does not state a complete merge at this revision, the report names a source this checkout does not
# track, a Rust file the report holds was not analysed, or the analysis matched none of them. Name a
# retained coverage-merged artifact's report and record, in a checkout of the revision the record
# names, to reproduce that run's report.
check-coverage report="lcov-workspace.info" record=(cargo_target_dir + "/coverage-merge/record.json"): install-cargo-crap
    python3 -m scripts.crap_report --report {{ quote(report) }} --record {{ quote(record) }} --output {{ quote(cargo_target_dir + "/crap-report") }}

# Exercise the CRAP report's analysis, its vacuity verdict, its reports and its CI contract.
test-crap-report: install-cargo-crap
    python3 -m unittest scripts.tests.test_crap_report

# Retain the CRAP report's own measured line coverage beside the other Python tooling reports.
coverage-crap-report-runner: install-cargo-crap
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{ cargo_target_dir }}/crap-report"
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file "{{ cargo_target_dir }}/crap-report/python.coverage" --branch --source=scripts.crap_report,scripts.tests.test_crap_report -m unittest scripts.tests.test_crap_report
    "${coverage[@]}" lcov --data-file "{{ cargo_target_dir }}/crap-report/python.coverage" -o "{{ cargo_target_dir }}/crap-report/python.lcov"

# Measure added executable lines; --pr <number> updates an advisory GitHub PR comment.
coverage-patch base="origin/main" report="lcov-workspace.info" *args:
    python3 -m scripts.patch_coverage --base {{ quote(base) }} --report {{ quote(report) }} --output {{ quote(cargo_target_dir + "/patch-coverage.md") }} {{ args }}

# Measure ordinary harness regressions separately from product coverage and diagnostic profiles.
coverage-harness-liveness *args: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    harness_reports={{ quote(cargo_target_dir + "/harness-coverage-reports") }}
    mkdir -p "$harness_reports"
    harness_report="$(mktemp -d "$harness_reports/run.XXXXXX")"
    echo "harness coverage attempt: $harness_report"
    export CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/harness-coverage") }}
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --package nervix-scenarios --test harness_liveness -- {{ quote(args) }} 2>&1 | tee "$harness_report/tests.log"
    if ! rg --quiet '^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;' "$harness_report/tests.log"; then
        echo "harness coverage selection completed no tests or ignored selected tests" >&2
        exit 1
    fi
    cargo llvm-cov report --package nervix-scenarios --no-default-ignore-filename-regex --lcov --output-path "$harness_report/lcov.info"
    echo "harness coverage report: $harness_report/lcov.info"

# Export the current ordinary harness profiles after a replay, without another test invocation.
coverage-harness-liveness-report output:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/harness-coverage") }} cargo llvm-cov report --package nervix-scenarios --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }}

# Fetch artifacts of a CI run from their bucket, with the R2_ARTIFACTS_* variables set: pass
# `--name NAME` or `--pattern GLOB`, and `--path DIR`.
ci-artifact-download run *args:
    python3 -m scripts.ci_artifacts download --run {{ quote(run) }} {{ args }}

# Exercise the CI artifacts' transfer against a local fake of their bucket: path selection, parts,
# resumed, paced and retried requests, progress reports, and the workflow steps that use them.
test-ci-artifacts:
    python3 -m unittest scripts.tests.test_ci_artifacts

# Judge whether a pull request's head revision holds the complete evidence a release needs: every
# check tests/release-evidence.toml requires passed on that revision and the label of every
# label-gated method is on the pull request. Writes the register, with every gap an owner of tracked
# locks declares, under target/release-evidence/<revision>/ and exits 1 when the evidence is
# incomplete.
release-evidence pr:
    python3 -m scripts.release_evidence check --pr {{ quote(pr) }}

# Exercise the release evidence gate on recorded check runs, without GitHub.
test-release-evidence:
    python3 -m unittest --quiet scripts.tests.test_release_evidence

# Retain the release evidence gate's own measured line coverage beside the other Python tooling.
coverage-release-evidence:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{ cargo_target_dir }}/release-evidence-coverage"
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file "{{ cargo_target_dir }}/release-evidence-coverage/python.coverage" --branch --source=scripts.release_evidence,scripts.tests.test_release_evidence -m unittest scripts.tests.test_release_evidence
    "${coverage[@]}" lcov --data-file "{{ cargo_target_dir }}/release-evidence-coverage/python.coverage" -o "{{ cargo_target_dir }}/release-evidence-coverage/python.lcov"

# Hold tests/fips-module.toml to the repository: Cargo.lock selects exactly the pinned
# aws-lc-fips-sys version and checksum, the symbol prefix follows that version, every target names
# a stage its Dockerfile defines, and the crate's source, when Cargo has downloaded it, bundles the
# pinned AWS-LC commit. The check's own tests run first, so a rule that stopped refusing its
# negative fixture fails here too.
validate-fips-module:
    {{ validation_step }} fips-module-tests -- python3 -m unittest --quiet scripts.tests.test_fips_module scripts.tests.test_fips_services
    {{ validation_step }} validate-fips-module -- python3 -m scripts.fips_module check
    {{ validation_step }} validate-fips-services -- python3 -m scripts.fips_services check

# Decide which FIPS image targets a release on a date may claim the validated AWS-LC module for,
# with every reason one may not. Pass `--image FILE` for each image's evidence, `--target ID` to
# judge fewer targets and `--json` for a machine-readable verdict; exits 1 when a target may not.
fips-module-release as_of *args:
    python3 -m scripts.fips_module release --as-of {{ quote(as_of) }} {{ args }}

# Classify one deployment of a FIPS image, from the image's and the host's evidence, as tested,
# ported or ported with written confirmation; exits 1 with every reason when it has no claim.
fips-module-deployment as_of image host *args:
    python3 -m scripts.fips_module deployment --as-of {{ quote(as_of) }} --image {{ quote(image) }} --host {{ quote(host) }} {{ args }}

# Require service review evidence for each selected immutable release image.
fips-services-release as_of revision evidence *args:
    python3 -m scripts.fips_services release --as-of {{ quote(as_of) }} --revision {{ quote(revision) }} --evidence {{ quote(evidence) }} {{ args }}

# Print the fingerprints a review records after inspecting a candidate's evidence.
fips-service-evidence-hashes candidate:
    python3 -m scripts.fips_services hashes {{ quote(candidate) }}

# Retain the FIPS module check's own measured line coverage beside the other Python tooling.
coverage-fips-module:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{ cargo_target_dir }}/fips-module-coverage"
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file "{{ cargo_target_dir }}/fips-module-coverage/python.coverage" --branch --source=scripts.fips_module,scripts.fips_services,scripts.fips_service_artifacts,scripts.tests.test_fips_module,scripts.tests.test_fips_services -m unittest scripts.tests.test_fips_module scripts.tests.test_fips_services
    "${coverage[@]}" lcov --data-file "{{ cargo_target_dir }}/fips-module-coverage/python.coverage" -o "{{ cargo_target_dir }}/fips-module-coverage/python.lcov"

# Exercise line accounting, Git source changes and advisory comment publication.
test-patch-coverage:
    python3 -m unittest scripts.tests.test_patch_coverage

# Retain the reporter's own measured line coverage alongside other Python tooling reports.
coverage-patch-runner:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{ cargo_target_dir }}/patch-coverage"
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file "{{ cargo_target_dir }}/patch-coverage/python.coverage" --branch --source=scripts.patch_coverage,scripts.tests.test_patch_coverage -m unittest scripts.tests.test_patch_coverage
    "${coverage[@]}" lcov --data-file "{{ cargo_target_dir }}/patch-coverage/python.coverage" -o "{{ cargo_target_dir }}/patch-coverage/python.lcov"

# Measure changed server and CLI lines against the server's unit tests and selected Cucumber
# features while iterating. The scenarios run the public CLI, so it is built instrumented and handed
# to them exactly as `test-coverage` does. CI collects workspace coverage with that recipe, and the
# merged report it feeds is what the advisory CRAP report reads.
test-coverage-feature +features: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    LLVM_PROFILE_FILE=/dev/null just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    cargo llvm-cov clean --workspace
    just coverage-cli-binary
    just coverage-deadlock-report-binary
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-deadlock-report") }}
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    install -m 755 {{ quote(cargo_target_dir + "/debug/nervix-plexus-format") }} \
        {{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-plexus-format") }}
    cargo llvm-cov --no-report --features testing --package nervix-server --lib
    for feature in {{ features }}; do
        cargo llvm-cov --no-report --package nervix-scenarios \
            --test scenarios -- --input "${feature}"
    done
    cargo llvm-cov report --package nervix-cli --package nervix-server --lcov \
        --output-path lcov.info

# Add client and vocabulary tests to an existing coverage profile without clearing server and
# public-scenario coverage collected by `test-coverage-feature`.
test-coverage-client-packages:
    cargo llvm-cov --no-report --all-targets \
        --package nervix-client-core --package nervix-client-wire --package nervix-client-ffi \
        --package nervix-client-host --package nervix-client-python --package nervix-models \
        --package nervix-cli --package nervix-web-console

# Add focused backup, wire, state, and primitive tests to a backup feature's coverage profile.
test-coverage-backup-packages:
    cargo llvm-cov --no-report --lib \
        --package nervix-backup --package nervix-plexus --package nervix-models \
        --package nervix-client-wire --package nervix-consensus --package nervix-interconnect \
        --package nervix-wasm-protocol --package nervix-wasm-sdk --package nervix-primitives

# Add the unit tests of one workspace package to the instrumented profile, such as a connector crate
# whose patch the scenario suite exercises only in part.
test-coverage-package-lib package *args:
    cargo llvm-cov --no-report --lib --package {{ package }} {{ args }}

# Measure the inferencer archive owners and public backup/restore contract in the ordinary profile.
test-coverage-inferencer-backup: build-deps (coverage-cli-binary (cargo_target_dir + "/llvm-cov-target"))
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    cargo llvm-cov --no-report --lib --package nervix-backup -- inferencer_properties::
    cargo llvm-cov --no-report --lib --package nervix-backup -- \
        --exact archive_properties::bolero_complete_archives_preserve_every_record_section_and_payload
    cargo llvm-cov --no-report --lib --package nervix-backup -- \
        --exact malformed_properties::bolero_corrupt_archives_fail_before_restore_contents_are_returned
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- \
        --input tests/features/cluster/inferencer_backup.feature --retry 0

# Extend an existing instrumented profile with focused public regressions after a correction.
test-coverage-scenario-filter feature filter:
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    LLVM_PROFILE_FILE=/dev/null just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    cargo llvm-cov --no-report --package nervix-scenarios \
        --test scenarios -- --input {{ quote(feature) }} --name {{ quote(filter) }} \
        --retry 0

# Reuse a compiled instrumented scenario executable while another coverage target builds.
# The caller records which source produced the executable; this recipe compiles nothing.
test-coverage-scenario-executable executable feature filter:
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    source <(CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/llvm-cov-target") }} cargo llvm-cov show-env --sh 2>/dev/null)
    exec {{ quote(executable) }} --input {{ quote(feature) }} --name {{ quote(filter) }} --retry 0

# Measure browser and CLI binary tests together with their public session scenarios.
test-coverage-clients: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --bins \
        --package nervix-web-console --package nervix-cli
    just coverage-cli-binary
    just coverage-deadlock-report-binary
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-deadlock-report") }}
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    install -m 755 {{ quote(cargo_target_dir + "/debug/nervix-plexus-format") }} \
        {{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-plexus-format") }}
    cargo llvm-cov --no-report --features testing --package nervix-server --lib
    for feature in \
        tests/features/web-console/connection_status.feature \
        tests/features/web-console/plexus_repl.feature \
        tests/features/web-console/domain_clock.feature \
        tests/features/tools/cli_session.feature; do
        cargo llvm-cov --no-report --package nervix-scenarios \
            --test scenarios -- --input "${feature}"
    done
    just coverage-clients-report

coverage-clients-report:
    cargo llvm-cov report --package nervix-cli --package nervix-web-console \
        --package nervix-server --lcov --output-path lcov.info

# Refresh the native console's coverage after a focused change without rebuilding the server
# browser scenario harness; its recorded browser and CLI coverage remains in the same target.
coverage-web-console-unit:
    cargo llvm-cov --no-report --bins --package nervix-web-console
    just coverage-clients-report

# Build the standalone CLI with the same coverage flags as its binary unit tests. Cargo's
# all-targets test pass alone leaves only the test executable, which public scenarios do not run.
coverage-cli-binary target_dir=(cargo_target_dir + "/llvm-cov-target"):
    eval "$(cargo llvm-cov show-env --sh 2>/dev/null)" && \
        CARGO_TARGET_DIR={{ quote(target_dir) }} cargo build --package nervix-cli --bin nervix-cli

# The local diagnostic report workflow uses this ordinary instrumented executable.
coverage-deadlock-report-binary target_dir=(cargo_target_dir + "/llvm-cov-target"):
    eval "$(cargo llvm-cov show-env --sh --no-rustc-wrapper 2>/dev/null)" && \
        CARGO_TARGET_DIR={{ quote(target_dir) }} \
        cargo build --package nervix-deadlock --features report-tool --bin nervix-deadlock-report

# Instrument both drivers' Rust owners. The package's extension is kept beside the executables
# for the ordinary report, and its wheel is installed for the Python process that writes profiles.
# The C ABI remains available to C/C++ conformance probes of a general scenario selection.
coverage-paced-simulation-binaries target_dir=(cargo_target_dir + "/llvm-cov-target"):
    #!/usr/bin/env bash
    set -euo pipefail
    eval "$(cargo llvm-cov show-env --sh 2>/dev/null)"
    CARGO_TARGET_DIR={{ quote(target_dir) }} cargo build --package nervix-paced-simulation --package nervix-client-ffi
    just cargo_target_dir={{ quote(cargo_target_dir) }} build-paced-simulation-python dev {{ quote(target_dir) }}
    just cargo_target_dir={{ quote(cargo_target_dir) }} install-client-python {{ quote(cargo_target_dir + "/paced-simulation/wheels") }}

coverage-clients-units:
    cargo llvm-cov --no-report --bins \
        --package nervix-web-console --package nervix-cli
    just coverage-clients-report

# Measure the visual create patch across its Model, language, wire, browser, and server owners,
# including the public browser scenarios that exercise the attached transaction prefix and the
# subscription tab lifecycle.
coverage-visual-create output="target/visual-create.lcov": tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --lib \
        --package nervix-models --package nervix-client-wire --package nervix-plexus
    cargo llvm-cov --no-report --bin nervix-web-console --package nervix-web-console
    cargo llvm-cov --no-report --features testing --package nervix-server --lib
    for feature in visual_create_schema visual_create_relay visual_create_codec visual_create_client_endpoint visual_create_lookup_udf visual_create_ingestor visual_create_processors; do
        cargo llvm-cov --no-report --package nervix-scenarios \
            --test scenarios -- --input "tests/features/web-console/${feature}.feature" \
            --retry 0
    done
    just coverage-visual-create-report {{ quote(output) }}

# Write the LCOV report of the profiles `coverage-visual-create` collected, over the packages the
# visual create forms span.
coverage-visual-create-report output="target/visual-create.lcov":
    cargo llvm-cov report --lcov --output-path {{ quote(output) }} \
        --package nervix-models --package nervix-client-wire --package nervix-plexus \
        --package nervix-web-console --package nervix-server

# Write the line coverage of the unit tests of the packages named in `args`, such as
# `--package nervix-vm --package nervix-plexus`, as LCOV to `output`. It checks the patch coverage of
# a change to those packages without the scenario suite that `test-coverage` runs.
coverage-lib output *args:
    cargo llvm-cov --lib --lcov --output-path {{ output }} {{ args }}

# Append the OTEL and related connector-admission scenarios to current-source ordinary profiles.
# Start a new source generation with coverage-clean-workspace before collecting its owners.
coverage-otel output="target/otel.lcov": build-web-console
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov --no-clean --package nervix-scenarios --test scenarios \
        --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- \
        --input {{ quote(justfile_directory() / "tests/features/runtime/otel*.feature") }} \
        --retry 0
    cargo llvm-cov --no-clean --package nervix-scenarios --test scenarios \
        --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- \
        --input {{ quote(justfile_directory() / "tests/features/runtime/connector_validation*.feature") }} \
        --retry 0

# Complete public archive representation and restore/re-export coverage, including test sources.
coverage-backup-archives output="target/backup-archives.lcov": tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov clean --workspace
    just coverage-cli-binary
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    cargo llvm-cov --no-report --lib --package nervix-backup
    cargo llvm-cov --no-report --lib --package nervix-plexus -- backup
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- \
        --input tests/features/cluster/backup.feature \
        --name 'A quiesced backup restores two WASM branches and Kafka domain offsets' \
        --retry 0
    cargo llvm-cov --no-report --features testing --package nervix-server --lib -- materialized_snapshot
    cargo llvm-cov --no-report --features testing --package nervix-server --lib -- backup
    cargo llvm-cov --no-report --features testing --package nervix-server --lib -- runtime::state_store::checkpoint_reader
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- \
        --input tests/features/cluster/backup_materialized.feature \
        --name 'A resumed materialized cut preserves interleaved branches and generators through restart|Materialized generations larger than Data restore every record and resume on every assigned owner and replica' \
        --retry 0
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} \
        --package nervix-backup --package nervix-plexus --package nervix-server

# Deduplicator and window archive coverage: their records and Arrow groups, capture, restore
# conversion into staged pieces and installation, segmented persistence of large windows, the
# framing check their Arrow sections open through, and the public scenarios that resume, re-export
# and skip them, including state above the bulk budget and a conversion refused for room.
coverage-backup-branch-state output="target/backup-branch-state.lcov": tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov clean --workspace
    just coverage-cli-binary
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    cargo llvm-cov --no-report --lib --package nervix-backup
    cargo llvm-cov --no-report --lib --package nervix-models -- window_model_digest
    cargo llvm-cov --no-report --lib --package nervix-expiry-map
    cargo llvm-cov --no-report --features testing --package nervix-server --lib -- \
        deduplicator window_ backup restore branch_state runtime_ack snapshot_staging \
        materialized_snapshot checkpoint_stream arrow_body client_batch
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- \
        --input 'tests/features/cluster/backup_branch_state*.feature' --retry 0
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} \
        --package nervix-backup --package nervix-models --package nervix-server --package nervix-cli \
        --package nervix-expiry-map

# Append current checkpoint-reader and backup ownership tests to retained archive profiles.
coverage-backup-archives-state-append output="target/backup-archives.lcov":
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov --no-report --lib --package nervix-backup
    cargo llvm-cov --no-report --features testing --package nervix-server --lib -- materialized_snapshot
    cargo llvm-cov --no-report --features testing --package nervix-server --lib -- backup
    cargo llvm-cov --no-report --features testing --package nervix-server --lib -- runtime::state_store::checkpoint_reader
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} \
        --package nervix-backup --package nervix-plexus --package nervix-server

# Ordinary representation coverage includes the protocol's integration-test target and the
# native host, SDK, archive descriptors and current checkpoint storage codecs.
coverage-wasm output="target/wasm-representations.lcov": build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --lib --package nervix-wasm --package nervix-wasm-sdk
    cargo llvm-cov --no-report --lib --tests --package nervix-wasm-protocol
    cargo llvm-cov --no-report --lib --package nervix-backup -- wasm_properties
    cargo llvm-cov --no-report --features testing --lib --package nervix-server -- wasm_properties
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/wasm_processor.feature --name '^Malformed.*output' \
        --retry 0
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} \
        --package nervix-arbitrary --package nervix-wasm-protocol --package nervix-wasm-sdk \
        --package nervix-wasm --package nervix-backup --package nervix-server

# Measure the count adapter through vocabulary properties, production storage codecs, language
# archives and window snapshots. These ordinary tests need no external services or containers.
coverage-archive-counts output="target/archive-counts.lcov": tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --package nervix-models --test representations
    cargo llvm-cov --no-report --package nervix-consensus --lib
    cargo llvm-cov --no-report --package nervix-interconnect --lib
    cargo llvm-cov --no-report --package nervix-plexus --lib -- bolero_
    cargo llvm-cov --no-report --features testing --package nervix-server --lib -- \
        runtime::window_state::tests
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/session_subscription_options.feature \
        --name Blocking.sampled.session --retry 0
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} \
        --package nervix-models --package nervix-arbitrary --package nervix-consensus \
        --package nervix-interconnect --package nervix-server

# Retain collected profiles and export the vocabulary and consensus test lines CI also reports.
coverage-archive-counts-tests-append output="target/archive-counts-tests.lcov":
    cargo llvm-cov --no-report --package nervix-models --test representations
    cargo llvm-cov --no-report --package nervix-consensus --lib
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }}

# Retain the current package profiles while collecting the server's window archive owner.
coverage-archive-counts-server-append output="target/archive-counts.lcov": download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov --no-clean --features testing --package nervix-server --lib -- \
        runtime::window_state::tests
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} \
        --package nervix-models --package nervix-arbitrary --package nervix-consensus \
        --package nervix-interconnect --package nervix-server

# Measure the server owner regressions with the same dependencies and environment as test-runtime.
coverage-runtime output="target/task-handles-runtime.lcov" *args: build-web-console wasm-processor-guests download-onnxruntime
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo llvm-cov --package nervix-server --features testing --lib --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} {{ args }}

# Start ordinary coverage with the declared-event owners; the append recipe adds the public path.
coverage-connector-events output="lcov-workspace.info": build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    just coverage-clean-workspace
    cargo llvm-cov --no-report --package nervix-models --lib -- \
        connector::declaration::events::tests::every_entity_declares_unique_event_identities
    cargo llvm-cov --no-report --package nervix-connector --lib -- connector_events::tests
    cargo llvm-cov --no-report --package nervix-connector-redis --lib -- pubsub::event_tests
    cargo llvm-cov --no-report --package nervix-server --features testing --lib -- \
        metrics::connector::events::tests
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} \
        --package nervix-models --package nervix-connector --package nervix-connector-redis \
        --package nervix-server

# Continue event owner and public-path coverage without discarding the current ordinary profiles.
coverage-connector-events-append output="lcov-workspace.info": build-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov --no-clean --package nervix-server --features testing --lib \
        --lcov --output-path {{ quote(output) }} -- metrics::connector::events::tests
    cargo llvm-cov --no-clean --package nervix-scenarios --test scenarios \
        --lcov --output-path {{ quote(output) }} -- \
        --input {{ quote(justfile_directory() / "tests/features/runtime/connector_events*.feature") }} --retry 0
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} \
        --package nervix-models --package nervix-connector --package nervix-connector-redis \
        --package nervix-server

# Ordinary coverage for delivery correlations, membership publication and authenticated relay owners.
coverage-remote-owners output="target/remote-owners.lcov": build-web-console wasm-processor-guests download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    just coverage-clean-workspace
    stages="$(mktemp -d {{ quote(cargo_target_dir + "/remote-owner-coverage.XXXXXX") }})"
    cargo llvm-cov --no-report --package nervix-server --features testing --lib -- remote_
    # Later invocations retain the first profile; --no-report and --no-clean cannot be combined.
    cargo llvm-cov --no-clean --lcov --output-path "${stages}/cluster.lcov" \
        --package nervix-server --features testing --lib -- cluster::tests
    cargo llvm-cov --no-clean --lcov --output-path "${stages}/interconnect.lcov" \
        --package nervix-interconnect --lib
    cargo llvm-cov --no-clean --lcov --output-path "${stages}/ack-cost.lcov" \
        --package nervix-server --features testing --lib -- remote_ack_owner_cost --ignored --nocapture
    cargo llvm-cov --no-clean --lcov --output-path "${stages}/frame-cost.lcov" \
        --package nervix-interconnect --lib -- remote_relay_frame_cost --ignored --nocapture
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }}

# Collect a local patch preview for the native relay capability fixtures.
# This focused report is outside the complete ordinary workspace merge, which CI produces.
coverage-relay-capability-delivery output="lcov-workspace.info" *args: build-deps build-codec-tools
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov --package nervix-scenarios --test scenarios --no-default-ignore-filename-regex \
        --lcov --output-path {{ quote(output) }} -- \
        --input {{ quote(justfile_directory() / "tests/features/cluster/node_capability_delivery*.feature") }} \
        {{ quote(args) }}

# Measure selected public scenarios with the same arguments as `test-scenarios`.
coverage-scenarios output *args: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    just coverage-cli-binary
    just coverage-deadlock-report-binary
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-deadlock-report") }}
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    just coverage-paced-simulation-binaries
    # The packaging prerequisite writes no profiles into this scenario-only collection.
    LLVM_PROFILE_FILE=/dev/null just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    export NERVIX_PACED_SIMULATION_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-paced-simulation") }}
    export NERVIX_PACED_SIMULATION_PYTHON={{ quote(cargo_target_dir + "/paced-simulation/python/bin/python") }}
    export NERVIX_CLIENT_LIBRARY={{ quote(cargo_target_dir + "/llvm-cov-target/debug/libnervix_client_ffi.so") }}
    install -m 755 {{ quote(cargo_target_dir + "/debug/nervix-plexus-format") }} \
        {{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-plexus-format") }}
    cargo llvm-cov --package nervix-scenarios --test scenarios --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ quote(args) }}

# Add selected scenarios to the current coverage profiles without rebuilding unchanged artifacts.
coverage-scenarios-append output *args: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    just coverage-cli-binary
    just coverage-deadlock-report-binary
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-deadlock-report") }}
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    just coverage-paced-simulation-binaries
    LLVM_PROFILE_FILE=/dev/null just cargo_target_dir={{ quote(cargo_target_dir) }} test-client-python-api-run
    export NERVIX_PACED_SIMULATION_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-paced-simulation") }}
    export NERVIX_PACED_SIMULATION_PYTHON={{ quote(cargo_target_dir + "/paced-simulation/python/bin/python") }}
    export NERVIX_CLIENT_LIBRARY={{ quote(cargo_target_dir + "/llvm-cov-target/debug/libnervix_client_ffi.so") }}
    install -m 755 {{ quote(cargo_target_dir + "/debug/nervix-plexus-format") }} \
        {{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-plexus-format") }}
    cargo llvm-cov --no-clean --package nervix-scenarios --test scenarios --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ quote(args) }}

# Measure both published paced drivers through their public scenarios, including Python threads
# and Rust unit tests. The Python report is written beside `output` with a `.python.lcov` suffix.
# A compiled scenario binary can run the instrumented drivers without rebuilding the server.
coverage-paced-simulation output="target/paced-simulation.lcov" scenario_binary="" *args: tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    collection_dir="$(mktemp -d {{ quote(cargo_target_dir + "/paced-simulation-coverage.XXXXXX") }})"
    export COVERAGE_FILE="${collection_dir}/python.coverage"
    export PYTHONPATH="{{ justfile_directory() }}/scripts/paced_simulation_coverage${PYTHONPATH:+:${PYTHONPATH}}"
    export COVERAGE_PROCESS_START="{{ justfile_directory() }}/scripts/paced_simulation_coverage/coverage.ini"
    if [[ -n {{ quote(scenario_binary) }} ]]; then
        just coverage-paced-simulation-binaries
        (
            source <(CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/llvm-cov-target") }} \
                cargo llvm-cov show-env --sh 2>/dev/null)
            export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/debug/nervix-cli") }}
            export NERVIX_PACED_SIMULATION_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-paced-simulation") }}
            export NERVIX_PACED_SIMULATION_PYTHON={{ quote(cargo_target_dir + "/paced-simulation/python/bin/python") }}
            export NERVIX_CLIENT_LIBRARY={{ quote(cargo_target_dir + "/llvm-cov-target/debug/libnervix_client_ffi.so") }}
            install -m 755 {{ quote(cargo_target_dir + "/debug/nervix-plexus-format") }} \
                {{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-plexus-format") }}
            uv run --no-project --with coverage==7.11.0 just test-scenarios-binary {{ quote(scenario_binary) }} \
                --input tests/features/runtime/paced_simulation.feature {{ args }}
        )
    else
        uv run --no-project --with coverage==7.11.0 just coverage-scenarios {{ quote(output) }} \
            --input tests/features/runtime/paced_simulation.feature {{ args }}
    fi
    uvx --from coverage==7.11.0 coverage combine --data-file "${collection_dir}/python.coverage"
    uvx --from coverage==7.11.0 coverage lcov --data-file "${collection_dir}/python.coverage" \
        -o {{ quote(output + ".python.lcov") }}
    just coverage-paced-simulation-report {{ quote(output) }}

# Add the driver's unit coverage to already collected public-driver profiles and export them.
coverage-paced-simulation-report output="target/paced-simulation.lcov":
    cargo llvm-cov --no-clean --package nervix-paced-simulation --lib --lcov --output-path {{ quote(output) }}
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov \
        --output-path {{ quote(output) }}

# Measure the Redis DNS connector, its shared TLS/DNS code, and public source/sink scenarios.
coverage-redis output="target/redis-dns.lcov": tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --lib \
        --package nervix-dns \
        --package nervix-connector \
        --package nervix-connector-redis
    cargo llvm-cov --no-report --lib --package nervix-server -- redis_
    cargo llvm-cov --no-report --lib --package nervix-server -- sources_that_resolve_names_report_missing_node_dns_as_start_failure
    just coverage-cli-binary
    just coverage-deadlock-report-binary
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-deadlock-report") }}
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/redis_dns_resolution.feature --name Redis --retry 0
    just coverage-redis-report {{ quote(output) }}

coverage-redis-report output="target/redis-dns.lcov":
    cargo llvm-cov report --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} \
        --package nervix-server \
        --package nervix-dns \
        --package nervix-connector \
        --package nervix-connector-redis

coverage-redis-units-append output="target/redis-dns.lcov":
    cargo llvm-cov --no-clean --lib --package nervix-connector-redis
    just coverage-redis-report {{ quote(output) }}

coverage-redis-server-units-append output="target/redis-dns.lcov":
    cargo llvm-cov --no-clean --lib --package nervix-server -- redis_
    cargo llvm-cov --no-clean --lib --package nervix-server -- sources_that_resolve_names_report_missing_node_dns_as_start_failure
    just coverage-redis-report {{ quote(output) }}

# Collect the changed DNS client units and their public one-/three-node paths into one LCOV
# profile so patch coverage can be checked before opening the PR.
coverage-dns-clients output="target/dns-clients.lcov": tests-deps
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --all-targets \
        --package nervix-dns \
        --package nervix-client-core \
        --package nervix-client-ffi \
        --package nervix-client-host \
        --package nervix-cli \
        --package nervix-connector \
        --package nervix-connector-http \
        --package nervix-connector-prometheus \
        --package nervix-connector-sentry \
        --package nervix-connector-otel \
        --package nervix-connector-iceberg \
        --package nervix-connector-rabbitmq \
        --package nervix-connector-redis \
        --package nervix-connector-mqtt \
        --package nervix-connector-syslog \
        --package nervix-connector-websockets \
        --package nervix-connector-clickhouse \
        --package nervix-connector-sqs \
        --package nervix-interconnect
    just coverage-cli-binary
    just coverage-deadlock-report-binary
    export NERVIX_DEADLOCK_REPORT_TOOL={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-deadlock-report") }}
    export NERVIX_TEST_CLI_PATH={{ quote(cargo_target_dir + "/llvm-cov-target/debug/nervix-cli") }}
    cargo llvm-cov --no-report --features testing --package nervix-server --lib
    run_scenario() {
        cargo llvm-cov --no-report --package nervix-scenarios --test scenarios -- \
            --input "$1" --name "$2" --retry 0
    }
    run_scenario tests/features/runtime/http_client_ingestion.feature 'DNS.*fixture'
    run_scenario tests/features/runtime/prometheus_ingestion.feature 'Prometheus.*delivers'
    run_scenario tests/features/runtime/sentry_emission.feature 'Sentry.*publishes'
    run_scenario tests/features/runtime/otel_emission.feature 'OTEL.*trace'
    run_scenario tests/features/runtime/otel_emission.feature 'OTEL.*metric.*HTTP'
    run_scenario tests/features/runtime/client_wire_qualification.feature 'Subscription.restoration'
    run_scenario tests/features/tools/cli_session.feature 'CLI.connects.by.hostname'
    run_scenario tests/features/tools/cli_session.feature 'CLI.rejects.a.TLS'
    run_scenario tests/features/runtime/iceberg_emission.feature 'DNS.*fixture|Iceberg.*holds.*ACK'
    run_scenario tests/features/runtime/rabbitmq_dns_resolution.feature 'RabbitMQ|AMQPS'
    run_scenario tests/features/runtime/redis_dns_resolution.feature 'Redis'
    run_scenario tests/features/runtime/mqtt_dns_resolution.feature 'MQTT'
    run_scenario tests/features/runtime/syslog_dns_resolution.feature 'Syslog'
    run_scenario tests/features/runtime/websocket_client_ingestion.feature 'Websocket client ingestor connects'
    run_scenario tests/features/runtime/websocket_client_tls_resource_mounts.feature 'Websocket client keeps'
    run_scenario tests/features/runtime/websocket_dns_resolution.feature 'WebSocket clients reconnect'
    run_scenario tests/features/runtime/clickhouse_dns_resolution.feature 'ClickHouse'
    run_scenario tests/features/runtime/sqs_dns_resolution.feature 'SQS'
    just coverage-dns-clients-report {{ quote(output) }}

# Export the profiles collected by `coverage-dns-clients` without rebuilding its test binaries.
coverage-dns-clients-report output="target/dns-clients.lcov":
    cargo llvm-cov report --lcov --output-path {{ quote(output) }} \
        --package nervix-server \
        --package nervix-dns \
        --package nervix-client-core \
        --package nervix-client-ffi \
        --package nervix-client-host \
        --package nervix-cli \
        --package nervix-connector \
        --package nervix-connector-http \
        --package nervix-connector-prometheus \
        --package nervix-connector-sentry \
        --package nervix-connector-otel \
        --package nervix-connector-iceberg \
        --package nervix-connector-rabbitmq \
        --package nervix-connector-redis \
        --package nervix-connector-mqtt \
        --package nervix-connector-syslog \
        --package nervix-connector-websockets \
        --package nervix-connector-clickhouse \
        --package nervix-connector-sqs \
        --package nervix-interconnect

# Measure the Shuttle-only test paths, which production-mode workspace coverage cannot compile.
# The canonical runner owns packages, per-check exploration, paired nondeterminism and replay.
coverage-shuttle output filter="":
    python3 -m scripts.native_coverage --target-dir {{ quote(cargo_target_dir) }} run test-shuttle --output {{ quote(output) }} --filter {{ quote(filter) }}

# Run the canonical current-source Loom inventory; weakening qualification remains independent.
coverage-loom output filter="":
    python3 -m scripts.native_coverage --target-dir {{ quote(cargo_target_dir) }} run test-loom --output {{ quote(output) }} --filter {{ quote(filter) }}

# Write line coverage for binary unit tests, such as the CLI's main target.
coverage-bins output *args:
    cargo llvm-cov --bins --lcov --output-path {{ output }} {{ args }}

# Exercise the CLI binary through the public transaction, clock, subscription lifetime and REPL
# reconnect scenarios with LLVM coverage.
coverage-cli-process output="target/cli-process.lcov":
    #!/usr/bin/env bash
    set -euo pipefail
    coverage_dir="{{ cargo_target_dir }}/cli-process"
    mkdir -p "$coverage_dir"
    CARGO_TARGET_DIR="$coverage_dir" RUSTFLAGS="-C instrument-coverage ${RUSTFLAGS:-}" \
        cargo build --package nervix-cli --bin nervix-cli
    rm -f "$coverage_dir"/cli-*.profraw
    LLVM_PROFILE_FILE="$coverage_dir/cli-%p-%m.profraw" \
        NERVIX_TEST_CLI_PATH="$coverage_dir/debug/nervix-cli" \
        just test-scenarios --input tests/features/runtime/plexus_transactions.feature --name CLI
    LLVM_PROFILE_FILE="$coverage_dir/cli-%p-%m.profraw" \
        NERVIX_TEST_CLI_PATH="$coverage_dir/debug/nervix-cli" \
        just test-scenarios --input tests/features/tools/cli_session.feature --name clock
    LLVM_PROFILE_FILE="$coverage_dir/cli-%p-%m.profraw" \
        NERVIX_TEST_CLI_PATH="$coverage_dir/debug/nervix-cli" \
        just test-scenarios --input tests/features/tools/cli_session.feature --name 'keeps.printing|subscription'
    llvm_bin="$(rustc --print sysroot)/lib/rustlib/$(rustc -vV | awk '/^host:/{print $2}')/bin"
    "$llvm_bin/llvm-profdata" merge -sparse "$coverage_dir"/*.profraw -o "$coverage_dir/merged.profdata"
    "$llvm_bin/llvm-cov" export "$coverage_dir/debug/nervix-cli" \
        --instr-profile="$coverage_dir/merged.profdata" --format=lcov > {{ quote(output) }}

# Collect the canonical Turmoil suite's product-source coverage with retained attempt evidence.
coverage-turmoil output:
    python3 -m scripts.native_coverage --target-dir {{ quote(cargo_target_dir) }} run test-turmoil --output {{ quote(output) }}

# Run the eligible native extras in their declared modes, with the canonical Shuttle and Loom
# runners, the canonical Turmoil suite, and each primitive conformance mode.
# `test-primitives` selects all native conformance.
# Prerequisites build outside instrumentation. Compile/browser checks and weakening qualification
# run independently. Each producer
# writes lcov.info, completion.json, executions.jsonl and export.log to a fresh
# target/native-coverage/<producer>/<mode>/<toolchain>/<attempt>/, and CI runs one per step.
# Run all: `just coverage-native-extras`; one: `just coverage-native-extras bench-smoke`.
coverage-native-extras *producers:
    python3 -m scripts.native_coverage --target-dir {{ quote(cargo_target_dir) }} run {{ producers }}

# Compile the named producers' instrumented executables without running them: their prepare
# recipes, then each one's build recipe in the instrumented build `coverage-native-extras` collects
# from, which then compiles nothing. CI builds `test-shuttle`, `test-loom`, `test-turmoil` and each
# Deloxide lane selection this way, and publishes its cache before the run.
coverage-native-extras-build +producers:
    python3 -m scripts.native_coverage --target-dir {{ quote(cargo_target_dir) }} build {{ producers }}

# CI calls these only after the owning phase succeeds. Exported coverage and compiler evidence
# live outside these Cargo build outputs; failed phases keep their outputs for diagnosis.
clean-ci-docs:
    cargo clean --target-dir {{ quote(cargo_target_dir / "typed-ratchet/docs") }}

clean-ci-benchmarks:
    cargo clean --profile dev --target-dir {{ quote(cargo_target_dir / "native-coverage-build") }}

# Exercise the native coverage collector: its producer inventory, source policy, selection and
# failure handling, then instrumented runs of a fixture crate through the real toolchain.
test-native-coverage:
    NERVIX_NATIVE_COVERAGE_TOOLCHAIN_TESTS=required python3 -m unittest --quiet scripts.tests.test_native_coverage scripts.tests.test_model_coverage scripts.tests.test_turmoil_coverage

# Focused CI contract and patch-publication regressions for the Turmoil coverage producer.
test-turmoil-coverage-runner:
    python3 -m unittest scripts.tests.test_turmoil_coverage scripts.tests.test_patch_coverage

# Exercise the Deloxide lane runner: its inventory, discovery, supervision of real processes,
# accounting, record, replay, qualification classes, applicability check and CI contract.
# A unittest target selects a focused class or method; the default keeps the complete module.
test-deloxide-lane-runner target="scripts.tests.test_deloxide_lane":
    python3 -m unittest --quiet {{ quote(target) }}

# Verify interruption, timeout and process-group cleanup through real child processes.
test-deloxide-supervision:
    python3 -m unittest scripts.tests.test_deloxide_lane.SupervisionTests

# Line coverage of collection and canonical runner changes, with actual command/artifact fixtures,
# including Turmoil's CI contract and the Deloxide lane's supervision of real processes.
coverage-model-runner:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p target/model-coverage
    coverage=(uvx --from coverage==7.11.0 coverage)
    export COVERAGE_FILE="{{ cargo_target_dir }}/model-coverage/python.coverage"
    NERVIX_NATIVE_COVERAGE_TOOLCHAIN_TESTS=required "${coverage[@]}" run --branch --source=scripts.native_coverage,scripts.coverage_workspace_wrapper,scripts.model_evidence,scripts.shuttle_checks,scripts.loom_models,scripts.deloxide_lane -m unittest scripts.tests.test_native_coverage scripts.tests.test_model_coverage scripts.tests.test_turmoil_coverage scripts.tests.test_shuttle_checks scripts.tests.test_loom_models
    # The supervisor reaps its interpreter's adopted children. Give its real-process fixtures
    # their own interpreter so another fixture's helper cannot become a reported leftover.
    "${coverage[@]}" run --append --branch --source=scripts.native_coverage,scripts.coverage_workspace_wrapper,scripts.model_evidence,scripts.shuttle_checks,scripts.loom_models,scripts.deloxide_lane -m unittest scripts.tests.test_deloxide_lane
    "${coverage[@]}" lcov -o "{{ cargo_target_dir }}/model-coverage/python.lcov"
    "${coverage[@]}" report

# Run every Criterion suite with the release profile. Extra arguments are forwarded to Criterion.
# The server benches link the console the server serves, so the console is built first rather than
# left to whatever ran before them.
bench *args: build-web-console
    cargo bench --package nervix-primitives --features native --bench ordinary_cost -- {{ args }}
    cargo bench --package nervix-server --bench relay_interaction --features benchmarks -- {{ args }}
    cargo bench --package nervix-server --bench subscription_row_encoding --features benchmarks -- {{ args }}
    cargo bench --package nervix-server --bench wasm_checkpoint --features benchmarks -- {{ args }}
    cargo bench --package nervix-server --bench state_replication --features benchmarks -- {{ args }}
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo bench --package nervix-server --bench inferencer --features benchmarks -- {{ args }}
    cargo bench --package nervix-columnar-json --bench json_encode -- {{ args }}
    cargo bench --package nervix-vm --bench vm -- {{ args }}

# Exercise every benchmark body once without spending CI's smoke-test budget on release codegen.
bench-smoke: build-web-console wasm-processor-guests download-onnxruntime generate-test-onnx check-emitter-flush-graph bench-smoke-bodies

# The benchmark bodies `bench-smoke` exercises, without the console build that precedes them there.
# `coverage-native-extras` builds the console outside its instrumentation and then runs these in it.
bench-smoke-bodies:
    cargo bench --profile dev --package nervix-primitives --features native --bench ordinary_cost -- --test
    cargo bench --profile dev --package nervix-relay-channel --bench weighted -- --test
    cargo bench --profile dev --package nervix-server --bench relay_interaction --features benchmarks -- --test
    cargo bench --profile dev --package nervix-server --bench admitted_work --features benchmarks -- --test
    cargo bench --profile dev --package nervix-server --bench emitter_flush --features benchmarks -- --rows 1 --iterations 1 --trials 1 --warmup 0
    cargo bench --profile dev --package nervix-server --bench emitter_flush --features benchmarks -- --rows 1 --iterations 1 --trials 1 --warmup 0 --emitter mapped-rows
    cargo bench --profile dev --package nervix-server --bench emitter_flush --features benchmarks -- --rows 1 --iterations 1 --trials 1 --warmup 0 --emitter keyed-row-writes
    cargo bench --profile dev --package nervix-server --bench subscription_row_encoding --features benchmarks -- --test
    cargo bench --profile dev --package nervix-server --bench wasm_checkpoint --features benchmarks -- --test
    cargo bench --profile dev --package nervix-server --bench task_handles --features benchmarks -- target/task-handles-smoke.json
    cargo bench --profile dev --package nervix-server --bench state_replication --features benchmarks -- --test
    cargo bench --profile dev --package nervix-server --bench processor_branches --features benchmarks -- --test
    cargo bench --profile dev --package nervix-server --bench branch_table --features benchmarks -- target/branch-table-smoke.json --smoke
    cargo bench --profile dev --package nervix-server --bench state_units --features benchmarks -- --test
    cargo bench --profile dev --package nervix-server --bench window_sketches --features benchmarks -- --test
    cargo bench --profile dev --package nervix-server --bench window_collection --features benchmarks -- --test
    cargo bench --profile dev --package nervix-server --bench window_row_admission --features benchmarks -- --test
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo bench --profile dev --package nervix-server --bench inferencer --features benchmarks -- --test
    cargo bench --profile dev --package nervix-columnar-json --bench json_encode -- --test
    cargo bench --profile dev --package nervix-simd-kernels --bench constant_division -- --test
    cargo bench --profile dev --package nervix-simd-kernels --bench byte_classes -- --test
    cargo bench --profile dev --package nervix-connector-syslog --bench stream_framing --features benchmarks -- --test
    cargo bench --profile dev --package nervix-connector-kafka --bench partition_offsets --features benchmarks -- --test
    cargo bench --profile dev --package nervix-vm --bench vm -- --test
    just bench-retained-channels-bodies
    just bench-remote-owners-bodies
    just bench-materialized-state-bodies
    just bench-state-inspection-bodies

# Measure the data-plane work a node admits through its bounded executor, as the runtime submits it:
# one parametrized input prepared into its branch batches, an emitter batch encoded through a JAQ
# transformation, and a JSON payload decoded through a JAQ codec's ON INGESTION program into ingest
# groups. Extra arguments are forwarded to Criterion.
bench-admitted-work *args: build-web-console
    cargo bench --package nervix-server --bench admitted_work --features benchmarks -- {{ args }}

# Measure an exact preserved build when comparing admitted work before and after a source change.
bench-admitted-work-executable executable *args:
    {{ quote(executable) }} {{ quote(args) }}

# Measure one inferencer branch admitting a batch, from INPUTS through the model to its route's
# dispatch: one message at a time, batched, with STATE, and one message at a time in a session that
# retains its working memory. Extra arguments are forwarded to Criterion.
bench-inferencer *args: build-web-console download-onnxruntime generate-test-onnx
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo bench --package nervix-server --bench inferencer --features benchmarks -- {{ args }}

# Compare one running-sum ONNX model with and without STATE on one and three loopback nodes.
# Its timed cases run one at a time, a test contract: each measures throughput and latency on an
# otherwise idle host (benches/README.md), which another case beside it would distort.
bench-inferencer-state-cluster: build-deps
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "benches/inferencer-state.feature") }} --concurrency 1 --retry 0 --suite-budget 15m

# Time the callbacks of a WASM guest that keeps small and large state, with no replica and with one.
# Its timed cases run one at a time, a test contract: each measures throughput and latency on an
# otherwise idle host (benches/README.md), which another case beside it would distort.
bench-wasm-state-cluster: build-deps
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-scenarios --test scenarios -- --input {{ quote(justfile_directory() / "benches/wasm-state.feature") }} --concurrency 1 --retry 0 --suite-budget 15m

# Measure retained full flushes of the emitter `--emitter` names; every iteration checks the delivered-row count.
bench-emitter-flush *args: build-web-console
    cargo bench --package nervix-server --bench emitter_flush --features benchmarks -- {{ quote(args) }}

# Keep the scripted boundary outside the ordinary server dependency graph.
check-emitter-flush-graph:
    #!/usr/bin/env bash
    set -euo pipefail
    graph_dir={{ quote(cargo_target_dir + "/emitter-flush-graphs") }}
    mkdir -p "${graph_dir}"
    cargo tree --locked --package nervix-server --edges normal,build --prefix none > "${graph_dir}/ordinary.txt"
    if rg -q '^nervix-connector-fake ' "${graph_dir}/ordinary.txt"; then
        printf 'the ordinary server graph includes the benchmark fixture\n' >&2
        exit 1
    fi
    cargo tree --locked --package nervix-server --features benchmarks --edges normal,build --prefix none > "${graph_dir}/benchmark.txt"
    rg -q '^nervix-connector-fake ' "${graph_dir}/benchmark.txt"

# Real RabbitMQ write costs. Serialize measurements across checkouts of this repository.
bench-rabbitmq-publish *args:
    #!/usr/bin/env bash
    set -euo pipefail
    benchmark_lock="$(git rev-parse --path-format=absolute --git-common-dir)/nervix-benchmark.lock"
    flock --exclusive --timeout 60 "$benchmark_lock" \
        cargo bench --package nervix-connector-rabbitmq --features benchmarks --bench publish -- {{ quote(args) }}

# Exercise the same real-broker fixture and publication/count oracles once per benchmark body.
test-rabbitmq-publish-benchmark:
    cargo bench --profile dev --package nervix-connector-rabbitmq --features benchmarks --bench publish -- --test

# Measure ordinary native atomic, publication, lock and reference-count costs on this host.
# Model and diagnostic builds have different instrumentation and are not performance baselines.
bench-primitives *args:
    {{ build_parallelism }} cargo bench-primitives -- \
        bench --package nervix-primitives --features native --bench ordinary_cost -- {{ args }}

# Cover the primitive cost probe's executable paths without treating instrumented time as a
# performance measurement.
coverage-bench-primitives output="target/primitives-ordinary-cost.lcov":
    cargo llvm-cov --package nervix-primitives --features native --bench ordinary_cost --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- --test

# Exercise the admission benchmark's current emitter context while measuring its line coverage.
coverage-admitted-work output="target/admitted-work.lcov": build-web-console
    cargo llvm-cov --bench admitted_work --features benchmarks --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- --test

# Cover the flush driver with its publication oracle; instrumented time is not a cost sample.
coverage-emitter-flush output="target/emitter-flush.lcov": build-web-console
    cargo llvm-cov --bench emitter_flush --features benchmarks --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- --rows 1 --iterations 1 --trials 1 --warmup 0

# Run only the relay-interaction Criterion suite, including the delivery a node input records for
# one batch at 1, 64, and 1,024 rows. Extra arguments are forwarded to Criterion.
bench-relay-interaction *args: build-web-console
    cargo bench --package nervix-server --bench relay_interaction --features benchmarks -- {{ args }}

# Measure what a processor branch task spends on each batch it handles, through a junction, the same
# junction with every batch counted in its branch, a reorderer that releases what it holds every
# millisecond, and a correlator whose right batches match its left ones, at 1, 16 and 256 rows. Extra
# arguments are forwarded to Criterion.
bench-processor-branches *args: build-web-console
    cargo bench --package nervix-server --bench processor_branches --features benchmarks -- {{ args }}

# Measure what one parametrizer partition's branch table costs: finding the branch of a record
# among 100, 10,000 and 100,000 branches when most keys are present and when most are new, creating,
# retiring and expiring branches, and the bytes the owner and each follower keep for a branch.
bench-branch-table output="target/branch-table.json": build-web-console
    cargo bench --package nervix-server --bench branch_table --features benchmarks -- {{ quote(output) }}

# Measure an exact preserved build when comparing the branch table before and after a source change.
bench-branch-table-executable executable output:
    {{ quote(executable) }} {{ quote(output) }}

# Measure what a whole unit whose state a statement can change spends on each batch while no
# statement runs on it: a deduplicator and a materialized relay, at 1, 16 and 256 rows. Extra
# arguments are forwarded to Criterion.
bench-state-units *args: build-web-console
    cargo bench --package nervix-server --bench state_units --features benchmarks -- {{ args }}

# Build the SIMD kernel crate's optimized unit-test binary for the x86-64-v3 payload the Docker
# image ships, in its own target directory, so the generated instructions of each dispatch level can
# be inspected with objdump without the host's native CPU tuning.
build-simd-kernels-x86-64-v3:
    CARGO_TARGET_DIR="{{ cargo_target_dir }}/simd-kernels-x86-64-v3" RUSTFLAGS="-C target-cpu=x86-64-v3" cargo test --release --package nervix-simd-kernels --lib --no-run

# Measure one batch of schemaful JSON rows, including the escape classification made once per
# Arrow batch. The suite compares the column writer against serde's per-row reference encoding.
bench-json-encode *args:
    cargo bench --package nervix-columnar-json --bench json_encode -- {{ args }}

# Measure direct Arrow-to-Row subscription encoding. The suite reports encoded bytes before
# Criterion measures CPU; its unit probe measures allocations.
bench-subscription-rows *args:
    cargo bench --package nervix-server --bench subscription_row_encoding --features benchmarks -- {{ args }}

# Write raw component timing and retained-allocation samples for Arrow-to-Row delivery.
client-wire-cost output="target/client-wire-cost.json":
    cargo bench --package nervix-server --bench client_wire_cost --features benchmarks -- {{ quote(output) }}

# Measure each stage a native client runs before it sends a command: building the statement
# grammar, parsing with a grammar built for the call or held across calls, the execution identity
# and the wire request. It runs in the release profile and in the debug profile the scenario harness
# builds its clients with.
client-wire-command-cost output_dir="target/client-wire-command-cost":
    cargo bench --package nervix-client-core --bench command_preparation -- "$(realpath -m {{ quote(output_dir + "/release.json") }})"
    cargo test --package nervix-client-core --bench command_preparation -- "$(realpath -m {{ quote(output_dir + "/debug.json") }})"

# Run the component benchmark with coverage instrumentation for changed benchmark lines.
coverage-client-wire-cost output="target/client-wire-cost.lcov" report="target/client-wire-cost-coverage.json":
    cargo llvm-cov --bench client_wire_cost --features benchmarks --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ quote(report) }}

# Check the typed Arrow workload's selection, null, redaction, branch and frame-limit assertions.
test-client-wire-bench-fixture:
    cargo test --package nervix-server --features benchmarks --lib subscription_row::benchmark::tests -- --nocapture

# Capture raw timings through the exported Rust binding's C ABI on a 100-row frame.
client-wire-binding-cost output="target/client-wire-binding-cost.json":
    NERVIX_CLIENT_WIRE_BINDING_COST_OUTPUT="$(realpath -m {{ quote(output) }})" cargo test --package nervix-client-ffi --lib tests::profiles_bulk_binding_access_and_retain_release -- --exact --nocapture

# Measure the Python package's host and GC costs on the same live rows used by conformance.
# One scenario at a time, a test contract: the probe's host and GC timings must not share the CPU
# with other probe scenarios.
client-wire-binding-host-cost output_dir="target/client-wire-binding-host":
    NERVIX_CLIENT_WIRE_BINDING_PROFILE_DIR="$(realpath -m {{ quote(output_dir) }})" just test-client-conformance '@client_probe_python' --concurrency 1 --retry 0

# Compare the same native command and fresh connections over plaintext and TLS gRPC, in alternating
# pairs against two release servers that differ only in their transport.
client-wire-tls-cost output_dir="target/client-wire-tls-cost": build-web-console download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo build --release --package nervix-server --bin nervix-server
    export NERVIX_CLIENT_WIRE_TLS_SERVER={{ quote(cargo_target_dir + "/release/nervix-server") }}
    export NERVIX_CLIENT_WIRE_TLS_OUTPUT_DIR={{ quote(output_dir) }}
    # The scenario runs alone, a test contract: the client's CPU is read from this scenario
    # process's own /proc counters, so another scenario beside it would be charged to the client.
    cargo test --package nervix-scenarios --test scenarios -- \
        --input tests/features/runtime/client_wire_tls_cost.feature \
        --tags @client_wire_tls_cost \
        --concurrency 1 \
        --retry 0

# Measure runtime-state replication on the owner and on a replica: a Kafka offset commit its one
# replica acknowledges, the branch lifecycle check a replica makes before it installs each branch
# checkpoint, for lifecycles of 16, 128 and 1,024 branches, and a materialized relay unit's update
# path, for a newer row of a branch it holds and for a branch's first row and its removal.
bench-state-replication *args: build-web-console
    cargo bench --package nervix-server --bench state_replication --features benchmarks -- {{ args }}

# Measure durable WASM guest-state checkpoints against unsynchronized writes of the same states. The
# store lives under the crate target directory, so the synchronization cost is that of its storage.
bench-wasm-checkpoint *args:
    cargo bench --package nervix-server --bench wasm_checkpoint --features benchmarks -- {{ args }}

# Run only the expression VM Criterion suite. Extra arguments are forwarded to Criterion, so a
# group filter and `--save-baseline` or `--baseline` compare VM kernels without the relay suite.
bench-vm *args:
    cargo bench --package nervix-vm --bench vm -- {{ args }}

# Build the VM Criterion binary for the x86-64-v3 payload the Docker image ships, in its own target
# directory, so the checked lanes and their failure packing can be inspected with objdump without
# the host's native CPU tuning.
build-vm-bench-x86-64-v3:
    CARGO_TARGET_DIR="{{ cargo_target_dir }}/vm-x86-64-v3" RUSTFLAGS="-C target-cpu=x86-64-v3" cargo bench --package nervix-vm --bench vm --no-run

# Run the same VM Criterion harness with one-shot allocation and output-size probes. The
# instrumentation is compiled only for this recipe; use `bench-vm` for timing comparisons.
bench-vm-alloc *args:
    cargo bench --package nervix-vm --bench vm --features benchmark-allocations -- {{ args }}

# Build the reusable harness and forward its CLI arguments. This is enough for container subjects
# such as Vector; local Nervix has a dedicated recipe below because it also builds the server.
benchmark *args:
    cargo build --release --package nervix-benchmark --bins
    "{{ cargo_target_dir }}/release/nervix-benchmark" {{ args }}

# Focused validation for the benchmark framework without building product binaries.
test-benchmark-framework *args:
    cargo test --package nervix-benchmark {{ args }}

# Measure the load driver's tests whose names contain `filter` with ordinary native coverage; by
# default its preparation controls, and every test with an empty filter.
coverage-benchmark-load output="target/benchmark-load.lcov" filter="empty_topic_setup":
    cargo llvm-cov --package nervix-benchmark --bin nervix-benchmark-load --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ quote(filter) }}

# Build the pinned Flink image with its matching Kafka SQL connector.
benchmark-flink-image:
    docker build --file "{{ justfile_directory() }}/benches/flink/Dockerfile" \
        --tag nervix-benchmark-flink:2.0.1 \
        "{{ justfile_directory() }}/benches/flink"

# Build and benchmark the current local Nervix checkout.
benchmark-nervix-local benchmark_name="kafka-filter-map" *args: build-web-console
    cargo build --release \
        --package nervix-server --bin nervix-server \
        --package nervix-benchmark --bins
    "{{ cargo_target_dir }}/release/nervix-benchmark" run {{ quote(benchmark_name) }} \
        --implementation nervix --nervix-mode local \
        --server-binary "{{ cargo_target_dir }}/release/nervix-server" {{ args }}

# Run a tagged Nervix server image; the harness configures it through the client-core API.
benchmark-nervix-image image benchmark_name="kafka-filter-map" *args:
    cargo build --release --package nervix-benchmark --bins
    "{{ cargo_target_dir }}/release/nervix-benchmark" run {{ quote(benchmark_name) }} \
        --implementation nervix --nervix-mode image --nervix-image {{ quote(image) }} {{ args }}

# Exercise the six rewritten codec graphs through the real workload driver without timing claims.
[positional-arguments]
benchmark-codec-heads image artifacts=(cargo_target_dir + "/codec-benchmark-smoke") *workloads:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo build --package nervix-benchmark --bins
    shift 2
    if [[ "$#" == 0 ]]; then
        set -- hot-path-ingest hot-path-processor hot-path-relay-fanout hot-path-remote-delivery kafka-dedup-window kafka-filter-map
    fi
    for workload in "$@"; do
        "{{ cargo_target_dir }}/debug/nervix-benchmark" run "${workload}" \
            --implementation nervix --nervix-mode image --nervix-image {{ quote(image) }} \
            --duration-seconds 1 --warmup-seconds 1 --partitions 2 \
            --artifacts-root {{ quote(artifacts) }}
    done

# Build once, then run every declared workload implementation sequentially with local Nervix.
benchmark-all-local *args: build-web-console benchmark-flink-image
    cargo build --release \
        --package nervix-server --bin nervix-server \
        --package nervix-benchmark --bins
    "{{ cargo_target_dir }}/release/nervix-benchmark" run-all \
        --nervix-mode local \
        --server-binary "{{ cargo_target_dir }}/release/nervix-server" {{ args }}

# Local same-hardware A/B: build the baseline ref and the current tree once each into cached
# binaries under target/ab/, then interleave runs per arm so machine drift cancels out. This is
# how performance claims are established; CI benchmark comments are only a same-run smoke signal.
benchmark-ab baseline_ref runs="3" benchmark_name="kafka-filter-map" *args: build-web-console
    #!/usr/bin/env bash
    set -euo pipefail
    baseline_commit="$(git rev-parse --verify --end-of-options {{ quote(baseline_ref) }}'^{commit}')" || {
        echo "error:" {{ quote(baseline_ref) }} "does not resolve to a commit" >&2
        exit 1
    }
    ab_root="{{ cargo_target_dir }}/ab"
    case "${ab_root}" in /*) ;; *) ab_root="${PWD}/${ab_root}" ;; esac
    baseline_binary="${ab_root}/${baseline_commit}/nervix-server"
    if [[ ! -x "${baseline_binary}" ]]; then
        worktree="${ab_root}/worktree"
        git worktree prune
        if [[ -e "${worktree}" ]]; then
            git worktree remove --force "${worktree}" || { rm -rf "${worktree}"; git worktree prune; }
        fi
        git worktree add --detach "${worktree}" "${baseline_commit}"
        (cd "${worktree}" \
            && export CARGO_TARGET_DIR="${ab_root}/build" \
            && just build-web-console \
            && cargo build --release --package nervix-server --bin nervix-server)
        install -D "${ab_root}/build/release/nervix-server" "${baseline_binary}"
        git worktree remove --force "${worktree}"
    fi
    cargo build --release \
        --package nervix-server --bin nervix-server \
        --package nervix-benchmark --bins
    install -D "{{ cargo_target_dir }}/release/nervix-server" "${ab_root}/candidate/nervix-server"
    "{{ cargo_target_dir }}/release/nervix-benchmark" run-ab {{ quote(benchmark_name) }} \
        --baseline-binary "${baseline_binary}" \
        --candidate-binary "${ab_root}/candidate/nervix-server" \
        --baseline-label {{ quote(baseline_ref) }}" @ ${baseline_commit:0:12}" \
        --candidate-label "working tree" \
        --runs {{ quote(runs) }} {{ args }}

# Build only the benchmark harness, then run it against an already-built Nervix image. The harness
# configures the server directly through client-core and never rebuilds a product binary.
benchmark-ci nervix_image artifacts_root *args: benchmark-flink-image
    #!/usr/bin/env bash
    set -euo pipefail
    test -S /var/run/docker.sock
    docker image inspect {{ quote(nervix_image) }} >/dev/null
    {{ build_parallelism }} cargo nervix-benchmark -- build --release --package nervix-benchmark --bins
    "{{ cargo_target_dir }}/release/nervix-benchmark" \
        --repository-root "{{ justfile_directory() }}" \
        run-all --nervix-mode image --nervix-image {{ quote(nervix_image) }} \
        --artifacts-root {{ quote(artifacts_root) }} {{ args }}

# Format explicit modules during a focused edit without traversing sibling module trees.
cargo-fmt-files +files:
    rustup run {{ nightly_toolchain }} rustfmt --edition 2024 --config skip_children=true {{ files }}

# rustfmt.toml enables unstable options, which only a nightly rustfmt reads.
cargo-fmt:
    cargo +{{ nightly_toolchain }} fmt

# Format selected Rust files without revisiting their child modules.
fmt-rust-files +files:
    rustup run {{ nightly_toolchain }} rustfmt --config skip_children=true {{ quote(files) }}

# Format one package during a focused implementation cycle.
cargo-fmt-package package:
    cargo +{{ nightly_toolchain }} fmt --package {{ package }}

# Format one Rust module and its children during a focused edit.
rustfmt-file file:
    rustfmt +{{ nightly_toolchain }} {{ quote(file) }}

# Ripgrep honors the repository ignore rules, so generated target trees are not formatted.
taplo-format:
    git ls-files -z --cached --others --exclude-standard '*.toml' | xargs -0 -r {{ validation_step }} taplo-format -- taplo format

[parallel]
fmt: cargo-fmt fmt-typed-ratchet taplo-format dockerfmt gherkin-fmt plexus-fmt autoinherit

cargo-fmt-check:
    cargo +{{ nightly_toolchain }} fmt --check

# Check one Rust file with the workspace's formatter and edition.
rustfmt-check path:
    rustfmt +{{ nightly_toolchain }} --edition 2024 --check {{ quote(path) }}

taplo-format-check:
    git ls-files -z --cached --others --exclude-standard '*.toml' | xargs -0 -r {{ validation_step }} taplo-format-check -- taplo format --check

[parallel]
fmt-check: cargo-fmt-check fmt-check-typed-ratchet taplo-format-check dockerfmt-check gherkin-fmt-check plexus-fmt-check autoinherit-check

gherkin-fmt:
    {{ validation_step }} gherkin-fmt-scenarios -- ghokin fmt replace tests/features
    {{ validation_step }} gherkin-fmt-rate-limit -- ghokin fmt replace crates/rate-limit/tests/features

gherkin-fmt-check:
    {{ validation_step }} gherkin-check-scenarios -- ghokin check tests/features
    {{ validation_step }} gherkin-check-rate-limit -- ghokin check crates/rate-limit/tests/features

# Format every Plexus file in the repository.
plexus-fmt:
    cargo run -q --package nervix-plexus-format -- .

# Report every Plexus file in the repository that is not formatted.
plexus-fmt-check:
    cargo run -q --package nervix-plexus-format -- --check .

# Format only the supplied Plexus documents.
[positional-arguments]
plexus-fmt-files +files:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo run -q --package nervix-plexus-format -- "$@"

build-plexus-format:
    cargo build --package nervix-plexus-format

autoinherit:
    cargo autoinherit

autoinherit-check:
    #!/bin/bash
    set -e
    git diff --exit-code 2>/dev/null >/dev/null  || echo "skip autoinherit on dirty working tree" && exit 0
    cargo autoinherit
    git diff --exit-code

# Clippy runs in lanes. A lane holds the configurations that can reuse one another's build artifacts:
# one execution mode, one target and toolchain, and packages that share most of their dependency
# graph. It lints them one after another in a build directory of its own, so each finds fresh what
# the configurations before it compiled alike, and none waits for another lane's Cargo lock or holds
# a `--jobs` slot while it waits. The sizing owner admits the configuration just before Cargo runs,
# within any explicit `--jobs` limit. A family too large for one lane splits into sublanes of at most
# eight configurations, closer packages together, trading the reuse between sublanes for parallelism.
clippy_build_directory(lane) := cargo_target_dir / "clippy" / lane

# The packages linted with every feature, by lane: the Plexus language and its clients, the
# libraries and engines below them, and the cluster's network stack.
clippy_language_packages_1 := ["nervix-plexus", "nervix-plexus-format", "nervix-roto", "nervix-vm", "nervix-web-console"]

clippy_language_packages_2 := ["nervix-benchmark", "nervix-cli", "nervix-client-ffi", "nervix-client-host", "nervix-client-jvm", "nervix-client-python", "nervix-client-ruby"]

clippy_foundation_packages_1 := ["nervix-approx-into", "nervix-bounded-write", "nervix-crypto", "nervix-crypto-policy", "nervix-dataflow-graph", "nervix-decimal", "nervix-duration-interchange", "nervix-expiry-map", "nervix-primitives-macros", "nervix-recovery", "nervix-relay-slicing", "nervix-revision-installation"]

clippy_foundation_packages_2 := [
    "nervix-arbitrary",
    "nervix-backup",
    "nervix-branches",
    "nervix-checkpoint-replication",
    "nervix-client-wire",
    "nervix-columnar-json",
    "nervix-jaq",
    "nervix-models",
]

clippy_foundation_packages_3 := ["nervix-licensing-vocabulary", "nervix-licensing-protocol", "nervix-simd-kernels", "nervix-wasm-protocol", "nervix-wasm-sdk"]

# The connector packages, by lane: the contract and the HTTP services, the databases, the message
# brokers, and the streams and stores of messages.
clippy_service_connector_packages_1 := ["nervix-connector", "nervix-connector-http", "nervix-connector-otel", "nervix-connector-prometheus", "nervix-connector-sentry"]

clippy_service_connector_packages_2 := ["nervix-connector-clickhouse", "nervix-connector-elasticsearch", "nervix-connector-iceberg", "nervix-connector-mongodb", "nervix-connector-mysql", "nervix-connector-postgres", "nervix-connector-snowflake", "nervix-connector-snowflake-writes"]

clippy_messaging_connector_packages_1 := ["nervix-connector-kafka", "nervix-connector-mqtt", "nervix-connector-nats", "nervix-connector-pulsar", "nervix-connector-rabbitmq"]

clippy_messaging_connector_packages_2 := ["nervix-connector-redis", "nervix-connector-sqs", "nervix-connector-syslog", "nervix-connector-websockets", "nervix-connector-zeromq"]

# The libraries linted under the Shuttle mode, by lane: the connectors, and the runtime below them.
clippy_shuttle_connector_packages_1 := ["nervix-connector-fake", "nervix-connector", "nervix-connector-http", "nervix-connector-otel", "nervix-connector-prometheus", "nervix-connector-sentry", "nervix-connector-clickhouse"]

clippy_shuttle_connector_packages_2 := ["nervix-connector-bigquery", "nervix-connector-elasticsearch", "nervix-connector-iceberg", "nervix-connector-mongodb", "nervix-connector-mysql", "nervix-connector-postgres", "nervix-connector-snowflake", "nervix-connector-mqtt", "nervix-connector-nats"]

clippy_shuttle_connector_packages_3 := [
    "nervix-connector-pulsar",
    "nervix-connector-rabbitmq",
    "nervix-connector-redis",
    "nervix-connector-sqs",
    "nervix-connector-syslog",
    "nervix-connector-zeromq",
    "nervix-connector-websockets",
]

clippy_shuttle_runtime_packages := ["nervix-tls", "nervix-client-core", "nervix-execution", "nervix-interconnect", "nervix-wasm", "nervix-rate-limit", "nervix-relay-channel", "nervix-staging-room", "nervix-storage-keys"]

# Every package `test-shuttle` explores, in two lanes: the runtime and server, and the connectors.
# scripts/tests/test_shuttle_checks.py holds the two to an exact partition of shuttle_test_packages.
clippy_shuttle_test_packages_1 := ["nervix-tls", "nervix-execution", "nervix-interconnect", "nervix-client-core", "nervix-consensus", "nervix-server", "nervix-deadlock", "nervix-rate-limit", "nervix-relay-channel", "nervix-staging-room", "nervix-storage-keys"]

clippy_shuttle_test_packages_2 := [
    "nervix-connector",
    "nervix-connector-bigquery",
    "nervix-connector-elasticsearch",
    "nervix-connector-kafka",
    "nervix-connector-mqtt",
    "nervix-connector-prometheus",
    "nervix-connector-rabbitmq",
    "nervix-connector-redis",
    "nervix-connector-sqs",
    "nervix-connector-syslog",
    "nervix-connector-websockets",
]

[private, parallel]
clippy-targets: ordinary-clippy-targets shuttle-clippy-targets turmoil-clippy-targets loom-clippy-targets deloxide-clippy-targets

[private, parallel]
ordinary-clippy-targets: \
    clippy-lane-ordinary-server \
    clippy-lane-ordinary-foundation-1 \
    clippy-lane-ordinary-foundation-2 \
    clippy-lane-ordinary-foundation-3 \
    clippy-lane-ordinary-language-1 \
    clippy-lane-ordinary-language-2 \
    clippy-lane-ordinary-service-connectors-1 \
    clippy-lane-ordinary-service-connectors-2 \
    clippy-lane-ordinary-messaging-connectors-1 \
    clippy-lane-ordinary-messaging-connectors-2 \
    clippy-lane-wasm32

# The server's lane starts with the cluster's network stack, every package of which it compiles.
[private]
clippy-lane-ordinary-server: \
    (clippy-target "ordinary-server" "nervix-test-environment" ["--all-features", "--all-targets"]) \
    (clippy-target "ordinary-server" "nervix-dns" ["--all-targets"]) \
    (clippy-target "ordinary-server" "nervix-interconnect" ["--all-targets"]) \
    (clippy-target "ordinary-server" "nervix-consensus" ["--all-targets", "--features", "testing"]) \
    (clippy-target "ordinary-server" "nervix-server" ["--all-targets"]) \
    (clippy-target "ordinary-server" "nervix-server" ["--all-targets", "--package", "nervix-scenarios", "--features", "benchmarks testing"])

[private]
clippy-lane-ordinary-foundation-1: \
    (clippy-target "ordinary-foundation-1" "nervix-primitives" ["--all-targets", "--features", "native"]) \
    (clippy-target "ordinary-foundation-1" "nervix-primitives" ["--all-targets", "--features", "native test-util"]) \
    *(clippy-target "ordinary-foundation-1" *clippy_foundation_packages_1 ["--all-features", "--all-targets"])

[private]
clippy-lane-ordinary-foundation-2: *(clippy-target "ordinary-foundation-2" *clippy_foundation_packages_2 ["--all-features", "--all-targets"])

[private]
clippy-lane-ordinary-foundation-3: \
    *(clippy-target "ordinary-foundation-3" *clippy_foundation_packages_3 ["--all-features", "--all-targets"]) \
    *(clippy-target "ordinary-foundation-3" *["nervix-execution", "nervix-model-harness", "nervix-rate-limit", "nervix-relay-channel", "nervix-staging-room", "nervix-storage-keys", "nervix-tls", "nervix-wasm"] ["--all-targets"]) \
    (clippy-target "ordinary-foundation-3" "nervix-deadlock" ["--all-targets", "--features", "report-tool"])

[private]
clippy-lane-ordinary-language-1: \
    *(clippy-target "ordinary-language-1" *clippy_language_packages_1 ["--all-features", "--all-targets"]) \
    *(clippy-target "ordinary-language-1" *["nervix-plexus-format", "nervix-web-console"] ["--all-targets"])

[private]
clippy-lane-ordinary-language-2: \
    *(clippy-target "ordinary-language-2" *clippy_language_packages_2 ["--all-features", "--all-targets"]) \
    (clippy-target "ordinary-language-2" "nervix-client-core" ["--all-targets", "--features", "autocomplete"]) \
    (clippy-target "ordinary-language-2" "nervix-paced-simulation" ["--all-targets"]) \
    (clippy-target "ordinary-language-2" "nervix-cli" ["--all-targets"])

[private]
clippy-lane-ordinary-service-connectors-1: \
    *(clippy-target "ordinary-service-connectors-1" *clippy_service_connector_packages_1 ["--all-targets"]) \
    (clippy-target "ordinary-service-connectors-1" "nervix-connector-fake" ["--all-targets"])

[private]
clippy-lane-ordinary-service-connectors-2: *(clippy-target "ordinary-service-connectors-2" *clippy_service_connector_packages_2 ["--all-targets"])

[private]
clippy-lane-ordinary-messaging-connectors-1: *(clippy-target "ordinary-messaging-connectors-1" *clippy_messaging_connector_packages_1 ["--all-targets"])

[private]
clippy-lane-ordinary-messaging-connectors-2: *(clippy-target "ordinary-messaging-connectors-2" *clippy_messaging_connector_packages_2 ["--all-targets"])

[private]
clippy-lane-wasm32: (clippy-target "wasm32" "nervix-client-wire" ["--target", "wasm32-unknown-unknown"])

# Lint every Shuttle build: each library under the mode, the primitive boundary, and each
# package `test-shuttle` explores in test mode. The full validation matrix runs the same targets.
cargo-clippy-shuttle jobs=explicit_recipe_jobs: (run-with-jobs "shuttle-clippy-targets" jobs)

[private, parallel]
shuttle-clippy-targets: \
    clippy-lane-shuttle-tests-1 \
    clippy-lane-shuttle-tests-2 \
    clippy-lane-shuttle-connectors-1 \
    clippy-lane-shuttle-connectors-2 \
    clippy-lane-shuttle-connectors-3 \
    clippy-lane-shuttle-runtime \
    clippy-lane-shuttle-server

# The `--profile test` targets lint each package `test-shuttle` explores as the runner builds it,
# with its checks compiled. The library targets never compile them, so a warning in a check would
# otherwise pass validation and the Shuttle job alike.
[private]
clippy-lane-shuttle-tests-1: *(clippy-target "shuttle-tests-1" *clippy_shuttle_test_packages_1 ["--lib", "--profile", "test", "--features", "shuttle"])

[private]
clippy-lane-shuttle-tests-2: *(clippy-target "shuttle-tests-2" *clippy_shuttle_test_packages_2 ["--lib", "--profile", "test", "--features", "shuttle"])

[private]
clippy-lane-shuttle-connectors-1: \
    *(clippy-target "shuttle-connectors-1" *clippy_shuttle_connector_packages_1 ["--lib", "--features", "shuttle"]) \
    (clippy-target "shuttle-connectors-1" "nervix-connector-prometheus" ["--lib", "--features", "nervix-connector/shuttle nervix-primitives/shuttle"])

[private]
clippy-lane-shuttle-connectors-2: *(clippy-target "shuttle-connectors-2" *clippy_shuttle_connector_packages_2 ["--lib", "--features", "shuttle"])

[private]
clippy-lane-shuttle-connectors-3: *(clippy-target "shuttle-connectors-3" *clippy_shuttle_connector_packages_3 ["--lib", "--features", "shuttle"])

[private]
clippy-lane-shuttle-runtime: \
    (clippy-target "shuttle-runtime" "nervix-primitives" ["--all-targets", "--features", "shuttle native"]) \
    *(clippy-target "shuttle-runtime" *clippy_shuttle_runtime_packages ["--lib", "--features", "shuttle"])

# Testing changes every package that forwards it, so these share their lane with one another only.
[private]
clippy-lane-shuttle-server: *(clippy-target "shuttle-server" *["nervix-connector-kafka", "nervix-consensus", "nervix-server"] ["--lib", "--features", "shuttle testing"])

[private]
turmoil-clippy-targets: \
    (clippy-target "turmoil" "nervix-primitives" ["--all-targets", "--features", "turmoil native"]) \
    *(clippy-target "turmoil" *["nervix-execution", "nervix-interconnect"] ["--all-targets", "--features", "turmoil"]) \
    *(clippy-target "turmoil" *["nervix-connector-mqtt", "nervix-connector-redis", "nervix-connector-syslog"] ["--lib", "--features", "turmoil"]) \
    (clippy-target "turmoil" "nervix-rate-limit" ["--lib", "--features", "turmoil"]) \
    (clippy-target "turmoil" "nervix-server" ["--lib", "--features", "turmoil"]) \
    (clippy-target "turmoil" "nervix-scenarios" ["--test", "whole_nodes_turmoil", "--features", "turmoil"])

# Lint the Loom models and harness, the primitive boundary, and each library as it ships and
# in test mode. The same lanes run in the full validation matrix.
cargo-clippy-loom jobs=explicit_recipe_jobs: (run-with-jobs "loom-clippy-targets" jobs)

[private, parallel]
loom-clippy-targets: clippy-lane-loom-1 clippy-lane-loom-2

[private]
clippy-lane-loom-1: \
    (clippy-target "loom-1" "nervix-primitives" ["--all-targets", "--features", "loom native"]) \
    *(clippy-target "loom-1" *["nervix-execution", "nervix-model-harness", "nervix-interconnect", "nervix-connector-fake"] ["--all-targets", "--features", "loom"]) \
    (clippy-target "loom-1" "nervix-relay-channel" ["--lib", "--profile", "test", "--features", "loom"])

[private]
clippy-lane-loom-2: \
    (clippy-target "loom-2" "nervix-rate-limit" ["--lib", "--features", "loom"]) \
    (clippy-target "loom-2" "nervix-rate-limit" ["--lib", "--profile", "test", "--features", "loom"]) \
    *(clippy-target "loom-2" *["nervix-consensus", "nervix-server"] ["--lib", "--features", "loom"]) \
    (clippy-target "loom-2" "nervix-server" ["--lib", "--profile", "test", "--features", "loom"]) \
    (clippy-target "loom-2" "nervix-consensus" ["--lib", "--profile", "test", "--features", "loom testing"])

# Lint the diagnostic mode: the tracked locks and the detector, the deadlock diagnostics with their
# probes, and the server as a diagnostic node, alone and with its tests and scenario binary. Each
# selection forwards a feature of its own through every package, so each is a lane.
cargo-clippy-deloxide jobs=explicit_recipe_jobs: (run-with-jobs "deloxide-clippy-targets" jobs)

[private, parallel]
deloxide-clippy-targets: (clippy-lane-deloxide "deloxide") (clippy-lane-deloxide "deloxide-order") (clippy-lane-deloxide "deloxide-stress")

[private]
clippy-lane-deloxide selection: \
    (clippy-target selection "nervix-primitives" ["--all-targets", "--features", selection + " native"]) \
    (clippy-target selection "nervix-rate-limit" ["--lib", "--profile", "test", "--features", selection]) \
    (clippy-target selection "nervix-deadlock" ["--all-targets", "--features", selection]) \
    (clippy-target selection "nervix-paced-simulation" ["--all-targets", "--features", selection]) \
    (clippy-target selection "nervix-server" ["--lib", "--bins", "--features", selection]) \
    (clippy-target selection "nervix-server" ["--all-targets", "--package", "nervix-scenarios", "--features", selection + " testing"])

# A lane on the nightly, the compiler tooling's, lints with the nightly's compiler flags too.
clippy_rustflags(toolchain) := "-Dwarnings " + if toolchain == nightly_toolchain { nightly_rustflags } else { rustflags }

# The shared Clippy command lints one package and its Cargo arguments in its lane's build
# directory. Keep kache configured.
[private]
clippy-target lane package args toolchain="":
    CARGO_TARGET_DIR={{ quote(clippy_build_directory(lane)) }} RUSTFLAGS={{ quote(clippy_rustflags(toolchain)) }} \
        {{ build_parallelism }} cargo {{ quote(lane + "/" + package) }} -- \
        {{ if toolchain == "" { "" } else { quote("+" + toolchain) } }} clippy --package {{ quote(package) }} {{ quote(args) }} -q

# Lint one package and all of its targets; extra arguments retain their boundaries. Focused checks
# share one directory of their own, so a package checked again, or one beside it, reuses its build.
cargo-clippy-package package *args: (clippy-target "package" package ["--all-targets", args])

# Lint one library, including its test profile, without selecting product binaries in a model mode.
cargo-clippy-package-lib package *args: (clippy-target "package" package ["--lib", args])

# Lint every product Clippy target and size each configuration when it starts.
cargo-clippy jobs=explicit_recipe_jobs: (run-with-jobs "clippy-targets" jobs)

[private, parallel]
lint-inner: clippy-targets typed-ratchet-clippy-targets

# Lint the product and compiler tooling in one bounded invocation.
lint jobs=explicit_recipe_jobs: (run-with-jobs "lint-targets" jobs)

[private]
lint-targets: build-web-console lint-inner

audit:
    cargo audit

# Inspect the pinned complexity analyzer on one source path during a focused edit. The full
# ratchet remains the complete workspace gate and reads no coverage for its complexity verdict.
complexity-path path: typed-ratchet-source-build install-cargo-crap
    {{ quote(cargo_target_dir / "typed-ratchet/source/debug/nervix-ratchet") }} crap run -- --path {{ quote(path) }} --no-default-excludes --format json --sort file

# Sample voluntary context switches per idle Nervix server process on Linux.
[positional-arguments]
measure-idle-wakeups seconds +pids:
    python3 scripts/measure_idle_wakeups.py "$@"

# Count the architecture debt and fail when a count is above its baseline in debt-baseline.json.
ratchet *args: typed-ratchet-build typed-ratchet-source-build install-cargo-crap
    #!/usr/bin/env bash
    set -euo pipefail
    gate=({{ quote(cargo_target_dir / "typed-ratchet/source/debug/nervix-ratchet") }} gate {{ args }})
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        exec {{ test_runner }} "typed ratchet gate" -- python3 scripts/native_coverage.py exec "${gate[@]}"
    fi
    exec {{ test_runner }} "typed ratchet gate" -- "${gate[@]}"

# Focused regression checks for the debt gate, its shared Rust source scanner and its pinned
# complexity analyzer.
test-ratchet-units: typed-ratchet-source-build install-cargo-crap
    just ratchet-tests lib
    just ratchet-tests audit
    just ratchet-tests applicability
    just test-typed-ratchet-reports
    python3 -m unittest scripts.tests.test_validation_entrypoint scripts.tests.test_build_parallelism scripts.tests.test_ci_build_sizing scripts.tests.test_clock_boundaries

# Exercise the audit command boundary without compiling product targets or the analysis driver.
test-ratchet-audit *args:
    just ratchet-tests lib audit::tests {{ args }}
    just ratchet-tests audit {{ args }}

# Structural Rust properties use a stable source parser, without the compiler driver.
typed-ratchet-source-build:
    #!/usr/bin/env bash
    set -euo pipefail
    source_toolchain={{ quote(rust_toolchain_version) }}
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        source_toolchain={{ quote(nightly_toolchain) }}
        export RUSTFLAGS={{ quote(nightly_rustflags) }}
    fi
    CARGO_TARGET_DIR={{ cargo_target_dir }}/typed-ratchet/source cargo +"$source_toolchain" build --manifest-path tools/nervix-lint/Cargo.toml --package nervix-lint-report --package nervix-ratchet

typed-ratchet-build: build-ratchet-runner
    CARGO_TARGET_DIR={{ cargo_target_dir }}/typed-ratchet/driver RUSTFLAGS={{ quote(nightly_rustflags) }} cargo +{{ nightly_toolchain }} build --manifest-path tools/nervix-lint/Cargo.toml --package nervix-lint-driver --package nervix-lint-report

typed-ratchet *args: typed-ratchet-build
    #!/usr/bin/env bash
    set -euo pipefail
    runner={{ quote(cargo_target_dir / "typed-ratchet/source/debug/nervix-ratchet") }}
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        exec {{ test_runner }} "typed ratchet analysis" -- python3 scripts/native_coverage.py exec "$runner" analyze {{ args }}
    fi
    exec {{ test_runner }} "typed ratchet analysis" -- "$runner" analyze {{ args }}

typed-ratchet-turmoil *args:
    #!/usr/bin/env bash
    set -euo pipefail
    export RUSTFLAGS="--cfg tokio_unstable {{ rustflags }}"
    runner={{ quote(cargo_target_dir / "typed-ratchet/source/debug/nervix-ratchet") }}
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        exec {{ test_runner }} "typed ratchet analysis" -- python3 scripts/native_coverage.py exec "$runner" analyze {{ args }}
    fi
    exec {{ test_runner }} "typed ratchet analysis" -- "$runner" analyze {{ args }}

# Report review candidates for code shaped around inaccurate lints: repeated keyed lookups, key
# allocations, borrowed copies, duplicated branches, forwarding wrappers, discarded errors,
# disguised clamps and relocated acquisitions, each attributed to the commits and lint history
# that introduced it. It reads the complete compiler evidence `just ratchet` uses and writes
# audit.json and audit.md under target/lint-audit; `--inventory` audits despite open diagnostics.
lint-audit *args: typed-ratchet-build
    #!/usr/bin/env bash
    set -euo pipefail
    audit=({{ quote(cargo_target_dir / "typed-ratchet/source/debug/nervix-ratchet") }} audit {{ args }})
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        exec {{ test_runner }} "lint audit" -- python3 scripts/native_coverage.py exec "${audit[@]}"
    fi
    exec {{ test_runner }} "lint audit" -- "${audit[@]}"

test-typed-ratchet-compiler:
    just typed-ratchet --fixture-mode ordinary --recompile --inventory --output {{ quote(cargo_target_dir) }}/typed-ratchet/fixture-ordinary.json
    just test-ratchet-runner
    just ratchet-tests fixtures

test-typed-ratchet-contracts *args: typed-ratchet-build
    just prepare-ratchet-contracts
    just ratchet-tests contracts {{ args }}

# Error propagation uses the actual node startup and DNS hooks, plus both simulation drivers.
test-typed-error-runtime: build-web-console download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    cargo test --package nervix-server --lib --features testing application::startup::tests::
    cargo test --package nervix-server --lib --features testing application::tracing_setup::tests::
    just test-paced-simulation

# Append native failure-path coverage to the public scenario collection.
coverage-typed-error-runtime: build-web-console download-onnxruntime
    #!/usr/bin/env bash
    set -euo pipefail
    export ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)"
    for owner in application::startup::tests:: application::tracing_setup::tests:: registry::restore_plan::tests:: runtime::state_store::tests::; do
        cargo llvm-cov --no-report --package nervix-server --lib --features testing -- "$owner"
    done
    just coverage-paced-simulation-report target/typed-error-runtime.lcov

test-typed-ratchet: test-typed-ratchet-ordinary test-typed-ratchet-product-docs test-typed-ratchet-modeled

test-typed-ratchet-ordinary:
    just test-typed-ratchet-reports
    just test-ratchet-units
    just test-typed-ratchet-compiler
    just test-typed-ratchet-contracts
    just test-typed-ratchet-docs

test-typed-ratchet-modeled:
    just typed-ratchet --fixture-mode shuttle --inventory --output {{ quote(cargo_target_dir) }}/typed-ratchet/fixture-shuttle.json
    just typed-ratchet --fixture-mode loom --inventory --output {{ quote(cargo_target_dir) }}/typed-ratchet/fixture-loom.json
    just typed-ratchet --fixture-mode turmoil --inventory --output {{ quote(cargo_target_dir) }}/typed-ratchet/fixture-turmoil.json
    just typed-ratchet --fixture-mode deloxide --inventory --output {{ quote(cargo_target_dir) }}/typed-ratchet/fixture-deloxide.json
    just prepare-ratchet-contracts shuttle
    just prepare-ratchet-contracts loom
    just prepare-ratchet-contracts turmoil
    just prepare-ratchet-contracts deloxide
    just ratchet-tests modeled

test-typed-ratchet-docs:
    #!/usr/bin/env bash
    set -euo pipefail
    doctest_flags={{ quote(nightly_rustdocflags) }}" -Z unstable-options --persist-doctests {{ cargo_target_dir }}/typed-ratchet/doctests"
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        doctest_flags+=" -C instrument-coverage"
    fi
    RUSTFLAGS={{ quote(nightly_rustflags) }} RUSTDOCFLAGS="$doctest_flags" CARGO_TARGET_DIR={{ cargo_target_dir }}/typed-ratchet/docs \
        cargo +{{ nightly_toolchain }} test --manifest-path tools/nervix-lint/fixtures/Cargo.toml --doc

# Current API examples compile alongside their compile_fail counterparts on the product toolchain.
test-typed-ratchet-product-docs:
    cargo +{{ rust_toolchain_version }} test --package nervix-models --doc SettingDefinition
    cargo +{{ rust_toolchain_version }} test --package nervix-primitives --doc expect_lint
    cargo +{{ rust_toolchain_version }} test --package nervix-vm --doc FunctionInjector
    cargo +{{ rust_toolchain_version }} test --package nervix-dns --doc DnsLookupReport
    cargo +{{ rust_toolchain_version }} test --package nervix-recovery --doc Discarded
    RUSTUP_TOOLCHAIN={{ rust_toolchain_version }} just test-runtime-state-capabilities

qualify-typed-ratchet-cache: typed-ratchet-build
    #!/usr/bin/env bash
    set -euo pipefail
    qualification_command=({{ quote(cargo_target_dir / "typed-ratchet/source/debug/nervix-ratchet") }} qualify-cache --root {{ quote(justfile_directory()) }} --target-dir {{ quote(cargo_target_dir) }})
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        exec {{ test_runner }} "typed ratchet cache qualification" -- python3 scripts/native_coverage.py exec "${qualification_command[@]}"
    fi
    exec {{ test_runner }} "typed ratchet cache qualification" -- "${qualification_command[@]}"

test-typed-ratchet-reports:
    CARGO_TARGET_DIR={{ cargo_target_dir }}/typed-ratchet/driver RUSTFLAGS={{ quote(nightly_rustflags) }} cargo +{{ nightly_toolchain }} test --manifest-path tools/nervix-lint/Cargo.toml --package nervix-lint-report --lib

# Run one deterministic source-contract regression through its existing report-test build.
test-typed-source-contract filter:
    CARGO_TARGET_DIR={{ cargo_target_dir }}/typed-ratchet/driver RUSTFLAGS={{ quote(nightly_rustflags) }} cargo +{{ nightly_toolchain }} test --manifest-path tools/nervix-lint/Cargo.toml --package nervix-lint-report --lib -- {{ quote(filter) }} --exact --nocapture

# Focused deterministic tests of the analysis runner and host memory admission.
test-ratchet-runner *args:
    just ratchet-tests lib {{ args }}
    just ratchet-tests wrapper {{ args }}

# Focused local tooling counters for patch review; the existing native producer collects CI.
coverage-ratchet-runner *args:
    CARGO_TARGET_DIR={{ cargo_target_dir }}/typed-ratchet/coverage cargo +{{ rust_toolchain_version }} llvm-cov test --manifest-path tools/nervix-lint/Cargo.toml --package nervix-ratchet --lib --test wrapper --test audit --test applicability --no-report -- {{ args }}
    just coverage-ratchet-report-owner

[private]
coverage-ratchet-report-owner:
    CARGO_TARGET_DIR={{ cargo_target_dir }}/typed-ratchet/coverage cargo +{{ rust_toolchain_version }} llvm-cov test --manifest-path tools/nervix-lint/Cargo.toml --package nervix-lint-report --lib --no-clean --no-default-ignore-filename-regex --lcov --output-path lcov-workspace.info
    # Cached objects name the isolated tooling workspace by its compiler source root.
    sed -i {{ quote("s|^SF:/src/|SF:" + justfile_directory() + "/tools/nervix-lint/|") }} lcov-workspace.info
    pwd -P > coverage-source-root.txt

[private]
ratchet-tests selection *args:
    #!/usr/bin/env bash
    set -euo pipefail
    runner_toolchain={{ quote(rust_toolchain_version) }}
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        runner_toolchain={{ quote(nightly_toolchain) }}
        export RUSTFLAGS={{ quote(nightly_rustflags) }}
    fi
    if [[ {{ quote(selection) }} == lib ]]; then
        targets=(--lib)
    else
        targets=(--test {{ quote(selection) }})
    fi
    NERVIX_RATCHET_TARGET_DIR={{ quote(cargo_target_dir) }} \
        CARGO_TARGET_DIR={{ cargo_target_dir }}/typed-ratchet/tests \
        cargo +"$runner_toolchain" test --manifest-path tools/nervix-lint/Cargo.toml --package nervix-ratchet "${targets[@]}" -- {{ args }}

prepare-ratchet-contracts mode="ordinary": typed-ratchet-build
    #!/usr/bin/env bash
    set -euo pipefail
    contract_command=({{ quote(cargo_target_dir / "typed-ratchet/source/debug/nervix-ratchet") }} prepare-contracts --root {{ quote(justfile_directory()) }} --target-dir {{ quote(cargo_target_dir) }} --mode {{ quote(mode) }})
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        exec python3 scripts/native_coverage.py exec "${contract_command[@]}"
    fi
    exec "${contract_command[@]}"

build-ratchet-runner:
    #!/usr/bin/env bash
    set -euo pipefail
    runner_toolchain={{ quote(rust_toolchain_version) }}
    if [[ -n "${NERVIX_NATIVE_COVERAGE_ATTEMPT:-}" ]]; then
        runner_toolchain={{ quote(nightly_toolchain) }}
        export RUSTFLAGS={{ quote(nightly_rustflags) }}
    fi
    CARGO_TARGET_DIR={{ cargo_target_dir }}/typed-ratchet/source cargo +"$runner_toolchain" build --manifest-path tools/nervix-lint/Cargo.toml --package nervix-ratchet

fmt-typed-ratchet:
    cargo +{{ nightly_toolchain }} fmt --manifest-path tools/nervix-lint/Cargo.toml --package nervix-lint-driver --package nervix-lint-report --package nervix-ratchet
    cargo +{{ nightly_toolchain }} fmt --manifest-path tools/nervix-lint/fixtures/Cargo.toml --package nervix-lint-fixtures
    cargo +{{ nightly_toolchain }} fmt --manifest-path tools/nervix-lint/fixture-macros/Cargo.toml

fmt-check-typed-ratchet:
    cargo +{{ nightly_toolchain }} fmt --manifest-path tools/nervix-lint/Cargo.toml --package nervix-lint-driver --package nervix-lint-report --package nervix-ratchet --check
    cargo +{{ nightly_toolchain }} fmt --manifest-path tools/nervix-lint/fixtures/Cargo.toml --package nervix-lint-fixtures --check
    cargo +{{ nightly_toolchain }} fmt --manifest-path tools/nervix-lint/fixture-macros/Cargo.toml --check

# Tooling packages use the same bounded scheduler and command, with their pinned compiler.
lint-typed-ratchet jobs=explicit_recipe_jobs: (run-with-jobs "typed-ratchet-clippy-targets" jobs)

[private]
typed-ratchet-clippy-targets: typed-ratchet-clippy-packages

# The compiler tooling is a workspace of its own on the analysis nightly, so it is a lane of its own.
[private]
typed-ratchet-clippy-packages: *(clippy-target "typed-ratchet" *["nervix-lint-driver", "nervix-lint-report", "nervix-ratchet"] ["--manifest-path", "tools/nervix-lint/Cargo.toml", "--all-targets"] nightly_toolchain)

coverage-typed-ratchet-python: typed-ratchet-source-build install-cargo-crap test-typed-ratchet-compiler test-typed-ratchet-modeled
    #!/usr/bin/env bash
    set -euo pipefail
    coverage=(uvx --from coverage==7.11.0 coverage)
    export COVERAGE_FILE="{{ cargo_target_dir }}/typed-ratchet/python.coverage"
    "${coverage[@]}" run --branch --source=scripts.rust_source,scripts.check_typed_errors,scripts.check_panic_boundaries,scripts.check_clock_boundaries,scripts.native_coverage,scripts.bolero,scripts.bolero_rustc,scripts.bolero_coverage,scripts.build_web_console,scripts.build_parallelism,scripts.tests.test_bolero,scripts.tests.test_bolero_coverage -m unittest scripts.tests.test_validation_entrypoint scripts.tests.test_build_parallelism scripts.tests.test_check_typed_errors scripts.tests.test_check_panic_boundaries scripts.tests.test_clock_boundaries scripts.tests.test_native_coverage scripts.tests.test_bolero scripts.tests.test_bolero_coverage
    "${coverage[@]}" lcov -o "{{ cargo_target_dir }}/typed-ratchet/python.lcov"
    "${coverage[@]}" report

# Format and validate with fresh measurements before each lint or build step.
validate jobs=explicit_recipe_jobs: (run-with-jobs "validate-targets" jobs)

[private]
validate-targets: fmt lint-targets validate-skill validate-client-suites validate-plexus-docs validate-chaos-product-references validate-connector-capabilities validate-connector-matrix validate-clock-boundaries validate-typed-errors validate-panic-boundaries validate-primitive-boundary validate-execution-mode-dependencies validate-execution-mode-conflicts validate-dns-dependencies validate-parallelism ratchet validate-deloxide-applicability test-go-ci-tool validate-fips-module validate-kani

# Check each connector as a consumer root. Cargo tree limits feature unification to that root;
# the full workspace build alone can hide a missing resolver feature in a leaf connector.
validate-dns-dependencies:
    #!/usr/bin/env bash
    set -euo pipefail
    for package in nervix-connector-http nervix-connector-prometheus nervix-connector-sentry nervix-connector-otel nervix-connector-iceberg nervix-connector-elasticsearch nervix-connector-snowflake nervix-connector-bigquery; do
        graph="$(cargo tree --package "${package}" --edges normal --format '{p} {f}' --prefix none)"
        if ! rg -q '^reqwest v0\.13\.[0-9]+ .*hickory-dns' <<< "${graph}"; then
            echo "${package} lacks Reqwest 0.13 Hickory DNS" >&2
            exit 1
        fi
        if [[ "${package}" == nervix-connector-iceberg ]] && \
            ! rg -q '^reqwest v0\.12\.[0-9]+ .*hickory-dns' <<< "${graph}"; then
            echo "${package} lacks Reqwest 0.12 Hickory DNS" >&2
            exit 1
        fi
        if [[ "${package}" == nervix-connector-iceberg ]] && \
            rg -q '^reqwest v0\.12\.[0-9]+ [^ ]*__rustls-ring' <<< "${graph}"; then
            echo "${package} selected Reqwest 0.12's Ring TLS provider" >&2
            exit 1
        fi
    done
    # RabbitMQ resolves through the node's Hickory resolver and hands Lapin the transport it
    # established. Neither the connector on its own nor the server may select the process-wide
    # Hickory resolver behind Lapin's own feature, and Lapin's TLS stays on AWS-LC.
    for package in nervix-connector-rabbitmq nervix-server; do
        graph="$(cargo tree --package "${package}" --edges normal --format '{p} {f}' --prefix none)"
        if ! rg -q '^nervix-dns v' <<< "${graph}" || \
            ! rg -q '^hickory-resolver v0\.26\.[0-9]+ .*tokio' <<< "${graph}"; then
            echo "${package} lacks the node resolver RabbitMQ connects through" >&2
            exit 1
        fi
        if rg -q '^(lapin|amq-protocol|amq-protocol-tcp|async-rs) v[^ ]+ .*hickory-dns' <<< "${graph}"; then
            echo "${package} selected Lapin's process-wide Hickory resolver" >&2
            exit 1
        fi
        if ! rg -q '^tcp-stream v[^ ]+ .*rustls--aws_lc_rs' <<< "${graph}" || \
            rg -q '^tcp-stream v[^ ]+ .*rustls--ring' <<< "${graph}"; then
            echo "${package} does not select AWS-LC for RabbitMQ TLS" >&2
            exit 1
        fi
    done
    # Syslog, WebSocket, Redis and MQTT transports resolve through the node resolver, even when each
    # connector is built without the server's feature graph.
    for package in nervix-connector-syslog nervix-connector-websockets nervix-connector-redis nervix-connector-mqtt; do
        graph="$(cargo tree --package "${package}" --edges normal --format '{p} {f}' --prefix none)"
        if ! rg -q '^nervix-dns v' <<< "${graph}" || \
            ! rg -q '^hickory-resolver v0\.26\.[0-9]+ .*tokio' <<< "${graph}"; then
            echo "${package} lacks the node resolver for its outbound connections" >&2
            exit 1
        fi
    done
    graph="$(cargo tree --package nervix-connector-redis --edges normal --format '{p} {f}' --prefix none)"
    if ! rg -q '^redis v1\.[0-9]+\.[0-9]+ .*tokio-rustls-comp' <<< "${graph}" || \
        rg -q '^rustls v[^ ]+ (.*,)?ring(,|$)' <<< "${graph}"; then
        echo "nervix-connector-redis lacks Redis's AWS-LC TLS path" >&2
        exit 1
    fi
    # MQTT dials each resolved address with rumqttc's own per-address dialer from rumqttc-core,
    # and the driver still completes TLS on the stream, on AWS-LC alone. The workspace patches
    # rumqttc to the nervix-io fork, so the package names its git source before its features.
    graph="$(cargo tree --package nervix-connector-mqtt --edges normal --format '{p} {f}' --prefix none)"
    if ! rg -q '^rumqttc-v5-next v[^ ]+ (\([^)]*\) )?(.*,)?use-rustls-aws-lc(,|$)' <<< "${graph}" || \
        rg -q '^rustls v[^ ]+ (.*,)?ring(,|$)' <<< "${graph}"; then
        echo "nervix-connector-mqtt lacks rumqttc's AWS-LC TLS path" >&2
        exit 1
    fi
    # ClickHouse and SQS hand the node resolver to their drivers' own DNS hooks, Hyper's connector
    # and Smithy's HTTP client, even when built without the server's feature graph, and complete
    # TLS with AWS-LC alone.
    for package in nervix-connector-clickhouse nervix-connector-sqs; do
        graph="$(cargo tree --package "${package}" --edges normal --format '{p} {f}' --prefix none)"
        if ! rg -q '^nervix-dns v' <<< "${graph}" || \
            ! rg -q '^hickory-resolver v0\.26\.[0-9]+ .*tokio' <<< "${graph}"; then
            echo "${package} lacks the node resolver for its outbound connections" >&2
            exit 1
        fi
        if rg -q '^rustls v[^ ]+ (.*,)?ring(,|$)' <<< "${graph}"; then
            echo "${package} selected Rustls's Ring provider" >&2
            exit 1
        fi
    done
    graph="$(cargo tree --package nervix-connector-sqs --edges normal --format '{p} {f}' --prefix none)"
    if ! rg -q '^aws-smithy-http-client v[^ ]+ (.*,)?rustls-aws-lc(,|$)' <<< "${graph}" || \
        rg -q '^aws-smithy-http-client v[^ ]+ (.*,)?(rustls-ring|legacy-rustls-ring|s2n-tls)(,|$)' <<< "${graph}"; then
        echo "nervix-connector-sqs does not select AWS-LC alone for its Smithy HTTP client" >&2
        exit 1
    fi
    # MongoDB keeps its driver's Hickory SRV and TXT discovery; the driver still resolves the
    # addresses it connects to through Tokio.
    graph="$(cargo tree --package nervix-connector-mongodb --edges normal --format '{p} {f}' --prefix none)"
    if ! rg -q '^mongodb v3\.[0-9]+\.[0-9]+ .*dns-resolver' <<< "${graph}"; then
        echo "nervix-connector-mongodb lacks MongoDB's Hickory SRV and TXT discovery" >&2
        exit 1
    fi

# Check formatting and validate with the same concurrency default as local validation. The checks run
# beside each other, each Cargo build in a target directory of its own, so a check never waits for
# another's directory lock. This uses local build sizing, which holds memory for the steps that
# compile the server, unless given an explicit job count. The ratchet's tools build beside the
# checks. The ratchet then runs before `validate-deloxide-applicability` reads its gate. The ratchet
# owns memory admission for its analyses. Overlapping its server analysis with the lints caused an
# OOM kill in Check 41066649586.
#
# `shard`, `1/2` or `2/2`, runs one of the two parts the checks job's matrix divides them into, on a
# runner of its own; without it every check runs. The first part checks formatting, the ordinary,
# Turmoil and Deloxide lints and the source, dependency and documentation validations. The second
# lints the Shuttle and Loom modes and the compiler tooling, builds the ratchet's tools and runs the
# ratchet once its own lints have finished. Together the two parts are every check `validate` runs,
# which scripts/tests/test_validation_entrypoint.py holds the checks job's matrix to.
validate-ci shard="" jobs=explicit_recipe_jobs: (run-with-jobs validate_ci_recipe(shard) jobs)

validate_ci_recipe(shard) := if shard == "" { "validate-ci-targets" } else if shard == "1/2" { "validate-ci-shard-1" } else if shard == "2/2" { "validate-ci-shard-2" } else { error("validate-ci takes shard 1/2 or 2/2, or none for every check, not " + shard) }

[private]
validate-ci-targets: validate-ci-checks ratchet validate-deloxide-applicability

[private, parallel]
validate-ci-checks: validate-ci-shard-1-checks validate-ci-shard-2-checks

[private]
validate-ci-shard-1: validate-ci-shard-1-checks

[private]
validate-ci-shard-2: validate-ci-shard-2-checks ratchet validate-deloxide-applicability

[private, parallel]
validate-ci-shard-1-checks: fmt-check validate-ci-shard-1-lints validate-skill validate-client-suites validate-plexus-docs validate-chaos-product-references validate-connector-capabilities validate-connector-matrix validate-clock-boundaries validate-typed-errors validate-panic-boundaries validate-primitive-boundary validate-execution-mode-dependencies validate-execution-mode-conflicts validate-dns-dependencies validate-parallelism test-go-ci-tool validate-fips-module validate-kani

[private, parallel]
validate-ci-shard-2-checks: validate-ci-shard-2-lints typed-ratchet-build typed-ratchet-source-build install-cargo-crap

# Each part's lints build the browser console first, which the server and its clients embed.
[private]
validate-ci-shard-1-lints: build-web-console validate-ci-shard-1-lanes

[private, parallel]
validate-ci-shard-1-lanes: ordinary-clippy-targets turmoil-clippy-targets deloxide-clippy-targets

[private]
validate-ci-shard-2-lints: build-web-console validate-ci-shard-2-lanes

[private, parallel]
validate-ci-shard-2-lanes: shuttle-clippy-targets loom-clippy-targets typed-ratchet-clippy-targets

# Hold every governed primitive to nervix-primitives and every mode feature to its owner. The check
# rejects a direct, renamed, grouped, qualified, glob, alias or macro path to another backend's
# primitives, shared ownership and the `futures` crates' synchronization included; a manifest that
# renames a governed crate; a mode selected by a bare `cfg` or a global `--cfg`; the analysis cfg
# selecting code or set by a build; a selected atomic held by a static, the owner's own included,
# or constructed in a const context; a family Loom does not model in Loom model code; an unmodeled
# primitive without its permission; a stale or misplaced permission; a `loom` dependency outside
# its owner and harness; and a mode feature that is not forwarded. Guest code compiled into user WASM guests is outside
# the source rules, and so is what a build wrote into a Cargo build directory. The check's own
# tests run first, so a rule that stopped rejecting its bypass fails here too.
validate-primitive-boundary:
    {{ validation_step }} primitive-boundary-tests -- python3 -m unittest --quiet scripts.tests.test_check_primitive_boundary
    {{ validation_step }} validate-primitive-boundary -- python3 -m scripts.check_primitive_boundary

# Measure the primitive source validator and its fixtures, including exact thread owner declarations.
coverage-primitive-boundary:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{ cargo_target_dir }}/primitive-boundary"
    coverage=(uvx --from coverage==7.11.0 coverage)
    export COVERAGE_FILE="{{ cargo_target_dir }}/primitive-boundary/python.coverage"
    "${coverage[@]}" run --branch --source=scripts.check_primitive_boundary,scripts.rust_source,scripts.tests.test_check_primitive_boundary -m unittest scripts.tests.test_check_primitive_boundary
    "${coverage[@]}" run --branch -a --source=scripts.check_primitive_boundary,scripts.rust_source -m scripts.check_primitive_boundary
    "${coverage[@]}" lcov -o "{{ cargo_target_dir }}/primitive-boundary/python.lcov"
    "${coverage[@]}" json -o "{{ cargo_target_dir }}/primitive-boundary/python.json"
    "${coverage[@]}" report

# Keep every model checker, simulator and modeled wrapper out of every ordinary dependency graph, and
# the portable graphs portable. The workspace and every package built on its own, the way a consumer
# builds it, with default features and without them, contain no Loom, Shuttle, Shuttle wrapper or
# Turmoil, and enable no execution mode or paused-clock capability of the primitive boundary. The
# vocabulary, and the browser console and wire crate for the browser's target, contain no async
# runtime or network library and never the boundary's `native` capability. The check's own tests run
# first.
validate-execution-mode-dependencies:
    {{ validation_step }} execution-mode-dependency-tests -- python3 -m unittest --quiet scripts.tests.test_check_mode_dependencies
    python3 -m scripts.check_mode_dependencies

# Keep one precise diagnostic when an execution mode is selected where it cannot run.
# nervix-primitives owns the rejection, so every pair of `loom`, `shuttle`, `turmoil` and
# `deloxide`, and all four, fail there with the modes named, including when separate dependencies
# enable them. A mode or the `native` capability requested for the browser's target fails with the
# boundary's own diagnostic as the first error, before any dependency that cannot build there, and
# so does the diagnostic mode requested without the `native` capability it tracks. A product
# binary built with a modeled mode fails where it declares itself one, naming the binary and the
# mode, and one built with the diagnostic mode fails there unless it declares a diagnostic form.
validate-execution-mode-conflicts:
    #!/usr/bin/env bash
    set -euo pipefail
    # The diagnostics are read as text, so Cargo must not color them even where the caller asks.
    export CARGO_TERM_COLOR=never
    # Beside the other validation builds, in a directory whose lock no other check takes.
    export CARGO_TARGET_DIR={{ quote(cargo_target_dir / "validate" / "mode-conflicts") }}
    diagnostics="$(mktemp)"
    trap 'rm -f "${diagnostics}"' EXIT
    expect_failure() {
        local description="$1"
        shift
        if "$@" >"${diagnostics}" 2>&1; then
            echo "${description}: the build unexpectedly compiled" >&2
            exit 1
        fi
    }
    expect_first_error() {
        local description="$1" message="$2"
        local first
        first="$(grep -m 1 '^error' "${diagnostics}" || true)"
        if [[ "${first}" != *"${message}"* ]]; then
            cat "${diagnostics}" >&2
            echo "${description}: the first error is not \`${message}\`" >&2
            exit 1
        fi
    }
    expect_conflict() {
        local package="$1" features="$2"
        shift 2
        expect_failure "${package} with ${features}" \
            cargo check --package "${package}" --features "${features}" --lib
        for pair in "$@"; do
            if ! grep -Fq "the ${pair} execution modes cannot be enabled together" "${diagnostics}"; then
                cat "${diagnostics}" >&2
                echo "${package} with ${features}: no diagnostic naming ${pair}" >&2
                exit 1
            fi
        done
    }
    expect_conflict nervix-primitives 'loom shuttle' '`loom` and `shuttle`'
    expect_conflict nervix-primitives 'loom turmoil' '`loom` and `turmoil`'
    expect_conflict nervix-primitives 'shuttle turmoil' '`shuttle` and `turmoil`'
    expect_conflict nervix-primitives 'loom deloxide native' '`loom` and `deloxide`'
    expect_conflict nervix-primitives 'shuttle deloxide native' '`shuttle` and `deloxide`'
    expect_conflict nervix-primitives 'turmoil deloxide native' '`turmoil` and `deloxide`'
    expect_conflict nervix-primitives 'loom shuttle turmoil deloxide native' \
        '`loom` and `shuttle`' '`loom` and `turmoil`' '`shuttle` and `turmoil`' \
        '`loom` and `deloxide`' '`shuttle` and `deloxide`' '`turmoil` and `deloxide`'
    # Two packages each select one mode; Cargo unifies both onto the owner.
    expect_conflict nervix-interconnect 'shuttle nervix-execution/turmoil' \
        '`shuttle` and `turmoil`'
    expect_conflict nervix-execution 'loom nervix-primitives/shuttle' '`loom` and `shuttle`'
    expect_conflict nervix-deadlock 'deloxide nervix-primitives/shuttle' '`shuttle` and `deloxide`'
    # Stress disturbs only the active-only selection.
    expect_failure "nervix-primitives with deloxide-order and deloxide-stress" \
        cargo check --package nervix-primitives --features 'deloxide-order deloxide-stress native' --lib
    expect_first_error "nervix-primitives with deloxide-order and deloxide-stress" \
        'the `deloxide-order` and `deloxide-stress` diagnostic selections cannot be enabled together'
    expect_failure "nervix-primitives with deloxide alone" \
        cargo check --package nervix-primitives --features deloxide --lib
    expect_first_error "nervix-primitives with deloxide alone" \
        'the `deloxide` diagnostic mode tracks the thread-blocking locks of the `native` capability'
    for mode in loom shuttle turmoil deloxide; do
        expect_failure "nervix-primitives with ${mode} for the browser" \
            cargo check --package nervix-primitives --features "${mode}" --lib \
                --target wasm32-unknown-unknown
        expect_first_error "nervix-primitives with ${mode} for the browser" \
            'execution modes run on native targets only'
    done
    expect_failure "nervix-primitives with native for the browser" \
        cargo check --package nervix-primitives --features native --lib \
            --target wasm32-unknown-unknown
    expect_first_error "nervix-primitives with native for the browser" \
        'the `native` capability provides operating-system threads'
    for mode in loom shuttle turmoil; do
        expect_failure "nervix-plexus-format with ${mode}" \
            cargo check --package nervix-plexus-format --bin nervix-plexus-format \
                --features "nervix-primitives/${mode}"
        expect_first_error "nervix-plexus-format with ${mode}" \
            "nervix-plexus-format is a product binary and builds only for ordinary execution; a build that selects the \`${mode}\` execution mode is a test artifact"
    done
    expect_failure "nervix-plexus-format with deloxide" \
        cargo check --package nervix-plexus-format --bin nervix-plexus-format \
            --features 'nervix-primitives/deloxide nervix-primitives/native'
    expect_first_error "nervix-plexus-format with deloxide" \
        "nervix-plexus-format is a product binary without a diagnostic form; a build that selects the \`deloxide\` diagnostic mode builds only a binary that declares one"
    echo "every mode conflict, browser-target request, diagnostic mode without its capability and product binary without its form fails with its diagnostic"

validate-clock-boundaries:
    {{ validation_step }} validate-clock-boundaries -- python3 -m scripts.check_clock_boundaries

# Reject worker counts outside the sizing owner and the declared test contracts.
validate-parallelism:
    {{ validation_step }} validate-parallelism -- uv run --locked python -m scripts.check_parallelism

coverage-parallelism-runner:
    #!/usr/bin/env bash
    set -euo pipefail
    output={{ quote(cargo_target_dir + "/parallelism") }}
    mkdir -p "$output"
    coverage=(uv run --locked --with coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file "$output/python.coverage" --branch --source=scripts.check_parallelism,scripts.scenario_shards -m unittest scripts.tests.test_check_parallelism scripts.tests.test_scenario_shards
    "${coverage[@]}" lcov --data-file "$output/python.coverage" -o "$output/python.lcov"

# Reject `Result<_, String>` in product code. A typed error is a rule, not a count, so there is no
# baseline to raise: any occurrence fails and names the rule.
validate-typed-errors:
    {{ validation_step }} validate-typed-errors -- python3 -m scripts.check_typed_errors

# A panic ends the process where it starts: no catch, rethrow or hook outside a declared panic
# boundary, read from the source so inactive `cfg` code and macro bodies are checked as well.
validate-panic-boundaries:
    {{ validation_step }} validate-panic-boundaries -- python3 -m scripts.check_panic_boundaries

# Install the product toolchain rust-toolchain.toml declares and the nightly with every component a
# recipe uses: the analysis driver's compiler crates, the formatter, Clippy, Miri and the LLVM tools.
toolchains-install:
    rustup toolchain install
    rustup toolchain install {{ nightly_toolchain }} --profile minimal --component rustc-dev --component rust-src --component rustfmt --component clippy --component miri --component llvm-tools --target wasm32-unknown-unknown

# Run every test target of the Plexus language and its formatter: unit, integration, completion-walk
# unit and documentation tests. The walk itself is a separate gate, `plexus-completion-walk`.
test-plexus *args:
    cargo test --package nervix-plexus --package nervix-plexus-format --all-targets -- {{ args }}

# Keep the lexer and generated identifier domain in agreement through their production owners.
test-plexus-keywords:
    cargo test --package nervix-plexus --lib lexer::tests::the_generators_spell_a_name_like_every_keyword -- --exact
    cargo test --package nervix-arbitrary --lib tests::a_name_spells_every_keyword -- --exact

# Verify the backup and restore completion clauses and their public suggestion ordering.
test-plexus-backup-completion:
    cargo test --package nervix-plexus --lib backup::tests::completion_offers_each_

# Parse every runnable Plexus block in the documentation directly through the parser crate. Syntax
# synopses and statement fragments remain Plexus-labelled but opt out explicitly with `plexus,ignore`.
validate-plexus-docs:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir / "validate" / "plexus-docs") }} cargo test -p nervix-plexus --test documentation -- --nocapture

# Refuse stale NERVIX_* settings, nervix_* metrics, MemoryClass labels, and DataKind labels under
# scripts/chaos/ that no longer exist in product source.
validate-chaos-product-references:
    {{ validation_step }} chaos-product-references-tests -- python3 -m unittest scripts.chaos.tests.test_product_references
    {{ validation_step }} chaos-product-references -- python3 scripts/chaos/tests/check_product_references.py

# Hold tests/connector-capability-inventory.toml to the connector entities' declarations and the
# scenario suite: every capability an entity declares names a scenario that observes it at run
# time, every entry names a declared capability once, and every scenario it names exists.
validate-connector-capabilities:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir / "validate" / "connector-capabilities") }} cargo test -p nervix-models --test capability_inventory

# Read the vocabulary directly; no Rust-source or manual-table parser supplies capability facts.
connector-declarations:
    python3 scripts/connector_matrix.py --declarations {{ quote(cargo_target_dir + "/connector-matrix/declarations.json") }} --export-only

# Regenerate the public Plexus capability matrix and checked manual regions.
connector-matrix: connector-declarations
    python3 scripts/connector_matrix.py --declarations {{ quote(cargo_target_dir + "/connector-matrix/declarations.json") }}

# A declaration or manual edit without regeneration fails this check.
validate-connector-matrix: test-connector-matrix validate-connector-matrix-render

# This whole compiled export and comparison is the native coverage execution, after its unit tests.
[private]
validate-connector-matrix-render:
    python3 scripts/connector_matrix.py --declarations {{ quote(cargo_target_dir + "/connector-matrix/declarations.json") }} --export --check

test-connector-matrix:
    {{ validation_step }} connector-matrix-tests -- python3 -m unittest scripts.tests.test_connector_matrix

# Ordinary Python coverage for the renderer, its current compiled input and its drift checks.
coverage-connector-matrix: connector-declarations
    #!/usr/bin/env bash
    set -euo pipefail
    coverage=(uvx --from coverage==7.11.0 coverage)
    export COVERAGE_FILE="{{ cargo_target_dir }}/connector-matrix/python.coverage"
    "${coverage[@]}" run --branch --source=scripts.connector_matrix,scripts.tests.test_connector_matrix -m unittest scripts.tests.test_connector_matrix
    "${coverage[@]}" run --append --branch --source=scripts.connector_matrix -m scripts.connector_matrix --declarations "{{ cargo_target_dir }}/connector-matrix/declarations.json" --check
    "${coverage[@]}" lcov -o "{{ cargo_target_dir }}/connector-matrix/python.lcov"
    "${coverage[@]}" report

# Check the shared kache remote of CI jobs and image builds: its configuration, the start of a
# job's daemon, and the bounded publication of what the job built.
test-kache-ci:
    uv run --locked python -m unittest scripts.tests.test_kache_ci scripts.tests.test_runner_diagnostics scripts.tests.test_record_runner_load

# Exercise bounded runner report publication without the remote-cache fixtures.
test-runner-diagnostics:
    uv run --locked python -m unittest scripts.tests.test_runner_diagnostics

# Retain the kache remote contract's own measured line coverage beside the other Python tooling.
coverage-kache-ci:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{ cargo_target_dir }}/kache-ci"
    coverage=(uvx --from coverage==7.11.0 coverage)
    "${coverage[@]}" run --data-file "{{ cargo_target_dir }}/kache-ci/python.coverage" --branch --source=scripts.kache_remote,scripts.runner_diagnostics,scripts.record_runner_load,scripts.tests.test_kache_ci,scripts.tests.test_runner_diagnostics,scripts.tests.test_record_runner_load -m unittest scripts.tests.test_kache_ci scripts.tests.test_runner_diagnostics scripts.tests.test_record_runner_load
    "${coverage[@]}" lcov --data-file "{{ cargo_target_dir }}/kache-ci/python.coverage" -o "{{ cargo_target_dir }}/kache-ci/python.lcov"

# Exercise the pinned Go formatter bootstrap and its CI wiring without network access.
test-go-ci-tool:
    {{ validation_step }} go-tool-tests -- python3 -m unittest scripts.tests.test_go_ci_tool

# Run one Python script owner or named test without the full documentation suite.
test-script-unit test:
    uv run --locked python -m unittest {{ quote(test) }}

# Measure the installer's Python lines separately from Rust's ordinary LCOV.
coverage-go-ci-tool:
    mkdir -p target/go-ci-tool
    COVERAGE_FILE=target/go-ci-tool/.coverage uv run --no-project --with coverage==7.11.0 coverage run --branch --source=scripts.install_go_ci_tool -m unittest scripts.tests.test_go_ci_tool
    COVERAGE_FILE=target/go-ci-tool/.coverage uv run --no-project --with coverage==7.11.0 coverage report -m --include=scripts/install_go_ci_tool.py

# Every script test runs here, including the advisory CRAP report and CI-entrypoint checks, so
# this builds the Rust gate and installs its pinned complexity analyzer.
test-docs: typed-ratchet-source-build install-cargo-crap build-client-suite-java-checker
    NERVIX_CLIENT_SUITE_JAVA_CHECKER={{ quote(cargo_target_dir + "/client-suites/java") }} NERVIX_CLIENT_CONFORMANCE_DIR={{ quote(cargo_target_dir + "/client-conformance") }} uv run --locked python -m unittest discover -s scripts/tests -p "test_*.py"

# Screenshots are recaptured from the current console and the nervix-cli and nervix-server
# reference chapters are rendered from the current binaries, so a published book can never describe
# an older build.
book version="0.1.0-dev": test-docs docs-screenshots
    python3 scripts/build_book.py --version {{ version }}

validate-skill:
    GH_PROMPT_DISABLED=1 {{ validation_step }} validate-skill -- gh skill publish .agents/skills --dry-run

# Hold every host binding to its language-level suite: each public member referenced by a test, as
# mypy types the suite, the inventory to the suite's tests, the typed stub to the binding's source,
# and the guide to the shared section list with every code block an anchored suite test. The same
# mypy run checks the suite and the paced simulation driver with `--strict`.
build-client-suite-java-checker:
    #!/usr/bin/env bash
    set -euo pipefail
    bash scripts/download_junit.sh {{ quote(cargo_target_dir + "/client-conformance/java") }}
    mkdir -p {{ quote(cargo_target_dir + "/client-suites/java") }}
    {{ validation_step }} build-client-suite-java-checker -- javac --release 21 -Xlint:all -Werror -d {{ quote(cargo_target_dir + "/client-suites/java") }} scripts/client_suites_java/SurfaceCheck.java

validate-client-suites: build-client-suite-java-checker
    NERVIX_CLIENT_SUITE_JAVA_CHECKER={{ quote(cargo_target_dir + "/client-suites/java") }} NERVIX_CLIENT_CONFORMANCE_DIR={{ quote(cargo_target_dir + "/client-conformance") }} \
        {{ validation_step }} validate-client-suites -- uv run --locked python -m scripts.client_suites validate

# Resolve the JVM reader's positive/negative controls beside the shared suite and report checks.
test-client-suites: build-client-suite-java-checker
    NERVIX_CLIENT_SUITE_JAVA_CHECKER={{ quote(cargo_target_dir + "/client-suites/java") }} NERVIX_CLIENT_CONFORMANCE_DIR={{ quote(cargo_target_dir + "/client-conformance") }} uv run --locked python -m unittest scripts.tests.test_client_suites scripts.tests.test_client_suites_java scripts.tests.test_client_suites_ruby scripts.tests.test_client_suites_c

# Exercise the host suite's bounded action adapter over real pipes, without a cluster.
test-client-suite-actions:
    uv run --locked python -m unittest scripts.tests.test_client_suite_actions

# Collect the line coverage of the client suite check and its tests.
coverage-client-suites-runner: build-client-suite-java-checker
    mkdir -p target/client-suites
    NERVIX_CLIENT_SUITE_JAVA_CHECKER={{ quote(cargo_target_dir + "/client-suites/java") }} NERVIX_CLIENT_CONFORMANCE_DIR={{ quote(cargo_target_dir + "/client-conformance") }} COVERAGE_FILE=target/client-suites/.coverage uv run --locked --with coverage==7.11.0 coverage run --branch --source=scripts.client_suites,scripts.client_suites_mypy_plugin,scripts.client_suites_c,scripts.unit_test_archive,scripts.client_suites_ruby -m unittest scripts.tests.test_client_suites scripts.tests.test_client_suites_java scripts.tests.test_client_suites_c scripts.tests.test_unit_test_archive scripts.tests.test_client_suites_ruby
    COVERAGE_FILE=target/client-suites/.coverage uv run --locked --with coverage==7.11.0 coverage report -m
    COVERAGE_FILE=target/client-suites/.coverage uv run --locked --with coverage==7.11.0 coverage lcov -o target/client-suites/python.lcov

book-pdf version="0.1.0-dev" output="":
    #!/usr/bin/env bash
    set -euo pipefail
    just book "{{ version }}"
    if ! command -v pandoc >/dev/null 2>&1; then
        echo "pandoc is required for book-pdf" >&2
        exit 1
    fi
    if [[ -n "{{ output }}" ]]; then
        output_path="{{ output }}"
    else
        output_path="docs/book/nervix.pdf"
    fi
    tmp_html="$(mktemp --suffix=.html)"
    tmp_title="$(mktemp --suffix=.tex)"
    trap 'rm -f "${tmp_html}" "${tmp_title}"' EXIT
    python3 scripts/render_pdf_title.py \
        --template docs/theme/nervix-pdf-title.tex \
        --version "{{ version }}" \
        --output "${tmp_title}"
    python3 scripts/prepare_pdf_html.py \
        --print-html docs/book/print.html \
        --summary docs/src/SUMMARY.md \
        --output "${tmp_html}"
    pandoc \
        --from=html \
        --to=pdf \
        --pdf-engine=xelatex \
        --top-level-division=chapter \
        --variable=documentclass:report \
        --include-in-header=docs/theme/nervix-pdf-header.tex \
        --include-before-body="${tmp_title}" \
        --variable=graphics \
        --variable=colorlinks \
        --variable=linkcolor:NervixLink \
        --variable=urlcolor:NervixLink \
        --variable=filecolor:NervixLink \
        --variable=citecolor:NervixLink \
        --variable=toccolor:black \
        --toc \
        --toc-depth=2 \
        --variable=geometry:margin=0.8in \
        --variable=linestretch:1.08 \
        --variable=mainfont:"Noto Serif" \
        --variable=sansfont:"Noto Sans" \
        --variable=monofont:"Noto Sans Mono" \
        --variable=CJKmainfont:"Noto Serif CJK JP" \
        --variable=CJKsansfont:"Noto Sans CJK JP" \
        --variable=CJKmonofont:"Noto Sans Mono CJK JP" \
        --resource-path=docs/book \
        --output="${output_path}" \
        "${tmp_html}"
    echo "${output_path}"

book-upload prefix="snapshot" bucket="nervix-docs":
    uv run --locked python scripts/upload_book_to_r2.py --bucket {{ bucket }} --prefix {{ prefix }}

publish-dir source target zone_id alias="snapshot" bucket="nervix-docs":
    uv run --locked python scripts/publish_docs_alias.py --source {{ source }} --target {{ target }} --alias {{ alias }} --bucket {{ bucket }} --zone-id {{ zone_id }}

purge-cache zone_id:
    python3 scripts/purge_cloudflare_cache.py --zone-id {{ zone_id }}

publish-book target zone_id alias="snapshot" bucket="nervix-docs":
    just book-pdf {{ target }} docs/book/nervix.pdf
    just publish-dir docs/book {{ target }} {{ zone_id }} {{ alias }} {{ bucket }}

deps:
    just generate-dev-tls
    docker compose up -d --build --wait --wait-timeout 90
    docker compose run --rm fake-gcs-init
    docker compose run --rm azurite-init

deps-down:
    docker compose down --remove-orphans --volumes

# Run black-box cluster scenarios against an explicitly supplied, already-built Nervix image.
# The script replaces the recipe's shell, so the TERM that just passes on when it is cancelled
# reaches the controller, whose exit trap heals, captures evidence and cleans up.
chaos *args:
    exec bash scripts/chaos/chaos.sh {{ args }}

# Prepare the maintained Prometheus parser before a connector-metric qualification run.
prepare-chaos-metrics:
    test -x target/chaos-metrics/bin/python || python3 -m venv target/chaos-metrics
    target/chaos-metrics/bin/python -m pip install --disable-pip-version-check --no-deps --only-binary=:all: --require-hashes -r scripts/chaos/metrics-requirements.txt

# Refuse incomplete, stale or incorrectly attributed owner metric evidence.
test-chaos-connector-metrics *args: prepare-chaos-metrics
    PYTHONDONTWRITEBYTECODE=1 target/chaos-metrics/bin/python -m unittest scripts.chaos.tests.test_connector_metrics {{ quote(args) }}

# Prove the network preflight and its retained failure outcomes through the external controller.
test-chaos-network-preflight *cases:
    exec bash scripts/chaos/tests/network-preflight-self-test.sh {{ cases }}

# Retain source coverage of network-preflight failure recording and live fault controls.
coverage-chaos-network-preflight image="":
    #!/usr/bin/env bash
    set -euo pipefail
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    CHAOS_NETWORK_PREFLIGHT_NERVIX_IMAGE={{ quote(image) }} kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/chaos.sh") }},{{ quote(invocation_directory() / "scripts/chaos/network-faults.sh") }},{{ quote(invocation_directory() / "scripts/chaos/run-baseline.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/network-preflight-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-network-preflight-coverage") }} scripts/chaos/chaos.sh self-test

# Exercise the actual rate-probe owner with delayed connects, partial bytes and unreachable peers.
test-chaos-rate-probe:
    exec bash scripts/chaos/tests/rate-probe-self-test.sh

# Judge mixed-instability holds over a lossy link from retained public statuses without a product image.
test-chaos-hold-quorum:
    exec bash scripts/chaos/tests/hold-quorum-self-test.sh

# Judge a failover-length pause's emitter progress and source consumer-group handoff from retained
# pause timelines without a product image.
test-chaos-pause-delivery:
    exec bash scripts/chaos/tests/pause-delivery-self-test.sh

# Retain shell coverage of the failover-length pause's emitter progress and consumer-group handoff controls.
coverage-chaos-pause-delivery:
    #!/usr/bin/env bash
    set -euo pipefail
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/pause-resume-scenario.sh") }},{{ quote(invocation_directory() / "scripts/chaos/consumer-group.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/pause-delivery-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-pause-delivery-coverage") }} scripts/chaos/tests/pause-delivery-self-test.sh

# Exercise bounded packet sampling and the directed-link effect limits without a product image.
test-chaos-degraded-evidence:
    exec bash scripts/chaos/tests/degraded-self-test.sh

# Judge the leader crash's outward TLS policy evidence and prove its restricted TLS probe against
# local servers that admit or exclude the probe's offer.
test-chaos-outward-tls:
    exec bash scripts/chaos/tests/outward-tls-self-test.sh

# Pin suite preparation and baseline execution accounting and the production output-boundary
# observations.
test-chaos-output-boundary selection="all":
    exec bash scripts/chaos/tests/output-boundary-self-test.sh {{ quote(selection) }}

# Check when a run adopts the verifier self-check its suite executed instead of executing its own.
test-chaos-verifier-self-check:
    exec bash scripts/chaos/tests/verifier-self-check-self-test.sh

# End a verifier self-check at its deadline and by its controller while the production rate probe
# holds its namespace owners, and prove nothing of the check outlives it. Needs Docker.
test-chaos-verifier-cancellation:
    exec bash scripts/chaos/tests/verifier-cancellation-self-test.sh

# Preserve the package probe's native refusal and exact retained container lifetime.
test-chaos-image-package:
    exec bash scripts/chaos/tests/image-package-self-test.sh

# Publish the checkout's identity on both local image overlays, with dirty source distinguished.
test-chaos-local-image:
    exec bash scripts/chaos/tests/local-image-self-test.sh

# Bound startup artifact publication by the controller's actual remaining budget.
test-chaos-startup-status:
    exec bash scripts/chaos/tests/startup-status-self-test.sh

# Check what a planned node stop records: nothing for a stop in order, a finding for one that ended
# any other way, and the end of the run for one that did not take effect.
test-chaos-node-stop:
    exec bash scripts/chaos/tests/node-stop-self-test.sh

# Verify fresh public requests in run-owned observation helpers, including input and failures.
test-chaos-observation-helpers:
    exec bash scripts/chaos/tests/observation-helpers-self-test.sh

# Derive the backup run's graph from the checked-in baseline fixture, as every verifier self-check does.
test-chaos-backup-fixture:
    exec bash scripts/chaos/tests/backup-fixture-self-test.sh

# Check the backup fault and fresh-restore options and every outcome the backup fault verdict
# assigns, as every verifier self-check does.
test-chaos-backup-fault:
    exec bash scripts/chaos/tests/backup-fault-self-test.sh

# Measure the backup fault verdict's outcome checks and the backup scenarios' option checks.
coverage-chaos-backup-fault:
    #!/usr/bin/env bash
    set -euo pipefail
    command -v kcov >/dev/null 2>&1
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/backup-fault-scenario.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/backup-fault-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-backup-fault-coverage") }} scripts/chaos/tests/backup-fault-self-test.sh

# Check the restore scenarios' options, the padded guest's bounds, the sampler's records, the
# staging verdicts and every outcome the restore verdict assigns, as every verifier self-check does.
test-chaos-restore:
    exec bash scripts/chaos/tests/restore-self-test.sh

# Measure the restore scenarios' option checks, staging verdicts and outcome verdict.
coverage-chaos-restore:
    #!/usr/bin/env bash
    set -euo pipefail
    command -v kcov >/dev/null 2>&1
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/restore-scenario.sh") }},{{ quote(invocation_directory() / "scripts/chaos/restore-fault-scenario.sh") }},{{ quote(invocation_directory() / "scripts/chaos/fixtures/wasm/padded-state-wat.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/restore-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-restore-coverage") }} scripts/chaos/tests/restore-self-test.sh

# Check the deduplicator and window outputs the backup state verdict accepts and each lost or
# doubled state it refuses, as every verifier self-check does.
test-chaos-backup-state:
    exec bash scripts/chaos/tests/backup-state-self-test.sh

# Measure the backup state verdict's acceptances and refusals.
coverage-chaos-backup-state:
    #!/usr/bin/env bash
    set -euo pipefail
    command -v kcov >/dev/null 2>&1
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/verify-backup-state.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/backup-state-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-backup-state-coverage") }} scripts/chaos/tests/backup-state-self-test.sh

# Measure the backup graph substitution and its refusals of a graph without exactly one clause.
coverage-chaos-backup-fixture:
    #!/usr/bin/env bash
    set -euo pipefail
    command -v kcov >/dev/null 2>&1
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/backup-scenario.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/backup-fixture-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-backup-fixture-coverage") }} scripts/chaos/tests/backup-fixture-self-test.sh

# Measure successful publication and decisive native/deadline/reporting refusals.
coverage-chaos-startup-status:
    #!/usr/bin/env bash
    set -euo pipefail
    command -v kcov >/dev/null 2>&1
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/startup-status.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/startup-status-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-startup-status-coverage") }} scripts/chaos/tests/startup-status-self-test.sh

# Requires kcov; retains coverage of the output-boundary owner and its focused controls.
coverage-chaos-output-boundary:
    #!/usr/bin/env bash
    set -euo pipefail
    command -v kcov >/dev/null 2>&1
    # kcov's Bash descriptor exchange cannot handle an inherited limit near INT_MAX.
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/output-boundary.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/output-boundary-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-output-boundary-coverage") }} scripts/chaos/tests/output-boundary-self-test.sh

# Measure package-command refusals, retained state and successful probes without Docker.
coverage-chaos-image-package:
    #!/usr/bin/env bash
    set -euo pipefail
    command -v kcov >/dev/null 2>&1
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/image-package-check.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/image-package-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-image-package-coverage") }} scripts/chaos/tests/image-package-self-test.sh

# Measure the full baseline controller against a supplied immutable image, including its self-check.
coverage-chaos-baseline image nodes="3" timeout="840" run_id="baseline-coverage":
    #!/usr/bin/env bash
    set -euo pipefail
    command -v kcov >/dev/null 2>&1
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/run-baseline.sh") }},{{ quote(invocation_directory() / "scripts/chaos/output-boundary.sh") }},{{ quote(invocation_directory() / "scripts/chaos/image-package-check.sh") }},{{ quote(invocation_directory() / "scripts/chaos/startup-status.sh") }},{{ quote(invocation_directory() / "scripts/chaos/backup-scenario.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/self-test.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/output-boundary-self-test.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/image-package-self-test.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/startup-status-self-test.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/backup-fixture-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-baseline-coverage") }} scripts/chaos/run-baseline.sh --scenario baseline --image {{ quote(image) }} --nodes {{ quote(nodes) }} --timeout {{ quote(timeout) }} --artifacts {{ quote(cargo_target_dir / "chaos-baseline-coverage-runs") }} --run-id {{ quote(run_id) }}

# Retain shell coverage of packet sampling, evidence parsing and effect controls.
coverage-chaos-degraded-evidence:
    #!/usr/bin/env bash
    set -euo pipefail
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/link-degradation.sh") }},{{ quote(invocation_directory() / "scripts/chaos/verify-degraded-evidence.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/degraded-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-degraded-evidence-coverage") }} scripts/chaos/tests/degraded-self-test.sh

# Judge retained public clock transcripts through the external verifier.
verify-chaos-clock *args:
    exec bash scripts/chaos/verify-clock-evidence.sh {{ args }}

# Run the state, clock and window verifier controls without the other external harness checks.
test-chaos-stateful-verifiers:
    exec bash scripts/chaos/tests/stateful-self-test.sh

# Run the repartition scenario's option checks and its recovery and transition verifier controls
# without the other external harness checks.
test-chaos-repartition-verifiers:
    exec bash scripts/chaos/tests/repartition-self-test.sh

# Run the stateful scenario's state inspection option checks, observation reader and verifier
# controls without the other external harness checks.
test-chaos-inspection-verifiers:
    exec bash scripts/chaos/tests/state-inspection-self-test.sh

# Validate suite selection, budgets and the controller against its deterministic stand-ins.
test-chaos-suites:
    exec bash scripts/chaos/tests/suite-self-test.sh

# Run the endpoint route and WebSocket verifier controls without the other external harness checks.
test-chaos-endpoint-verifiers:
    exec bash scripts/chaos/tests/endpoint-self-test.sh

# Qualify binding submission uncertainty, exact effects and settlement evidence without Docker.
test-chaos-binding:
    PYTHONDONTWRITEBYTECODE=1 python3 -m unittest scripts.chaos.tests.test_binding
    bash scripts/chaos/tests/binding-image-self-test.sh

# Keep the external binding client's deterministic controls in the ordinary Python report.
coverage-chaos-binding:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{ cargo_target_dir }}/chaos-binding-coverage"
    PYTHONDONTWRITEBYTECODE=1 uvx --from coverage==7.11.0 coverage run --data-file "{{ cargo_target_dir }}/chaos-binding-coverage/python.coverage" --branch --source=scripts.chaos.binding_client,scripts.chaos.binding_evidence,scripts.chaos.install_binding,scripts.chaos.crowded_links_client -m unittest scripts.chaos.tests.test_binding scripts.chaos.tests.test_crowded_links
    uvx --from coverage==7.11.0 coverage lcov --data-file "{{ cargo_target_dir }}/chaos-binding-coverage/python.coverage" -o "{{ cargo_target_dir }}/chaos-binding-coverage/python.lcov"

# Build the binding tool image before an experiment, so a chaos run compiles nothing: a debug wheel
# of this checkout, compiled in the Amazon Linux 2023 builder with its kache, installed offline
# into the chaos-client runtime.
build-chaos-client-image tag="nervix:chaos-client":
    just docker-build-linux chaos-client 23 {{ quote(tag) }} linux/amd64 false "" "" "" chaos-client

# Compile what a local chaos recipe lays over an available image, in the Amazon Linux 2023 builder
# with its kache, for this host's architecture, and export the files to `output`.
[private]
docker-build-local-artifacts selection output:
    #!/usr/bin/env bash
    set -euo pipefail
    case "$(uname -m)" in
        x86_64) platform=linux/amd64 ;;
        aarch64 | arm64) platform=linux/arm64 ;;
        *) echo "no Amazon Linux 2023 build for host architecture $(uname -m)" >&2; exit 1 ;;
    esac
    just docker-build-linux local-artifacts 23 "" "${platform}" false "" "" "" {{ quote(selection) }} {{ quote(output) }}

# Retain shell coverage of the endpoint route and WebSocket verifier controls.
coverage-chaos-endpoint-verifiers:
    #!/usr/bin/env bash
    set -euo pipefail
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/verify-endpoint-evidence.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/endpoint-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-endpoint-verifier-coverage") }} scripts/chaos/tests/endpoint-self-test.sh

# Run the materialized, generator, window, rotation, expiry, missing-topic and force-flush verifier
# controls without the other external harness checks.
test-chaos-lifetimes-verifiers:
    exec bash scripts/chaos/tests/lifetimes-self-test.sh

# Run the controls of the shared correctness harness (the expected-failure option, burst loads,
# negative-outcome and message-error counters, the strict verdict with its expected failures, and
# expected failures of a run) without the other external harness checks.
test-chaos-correctness-harness:
    exec bash scripts/chaos/tests/correctness-harness-self-test.sh

# Run the alteration-handover option checks, its fixture generator and its verdict over the
# alteration answer and the node logs without the other external harness checks.
test-chaos-alteration-handover:
    exec bash scripts/chaos/tests/alteration-handover-self-test.sh

# Run the relocate-leader-loss option checks, its fixture generator, kill plan, schedule reading,
# placement off the leader, window and round verdicts, and the shared harness's counter lifetimes,
# declared observer gaps and observer restart without the other external harness checks.
test-chaos-relocate-leader-loss:
    exec bash scripts/chaos/tests/relocate-leader-loss-self-test.sh

# Run the acknowledgements observations with only the required run tools on the PATH, and the setup
# error of a wait that needs any other program, without the other external harness checks.
test-chaos-acknowledgements:
    exec bash scripts/chaos/tests/acknowledgements-self-test.sh

# Run the correlator-comparison option checks, its fixture generator, its expected pairs and its
# verdict over the reported comparison failures without the other external harness checks.
test-chaos-correlator-comparison:
    exec bash scripts/chaos/tests/correlator-comparison-self-test.sh

# Run the correlator-takeover option checks, its fixture generator and its strict verdict over the
# records a killed node's correlators held, without the other external harness checks.
test-chaos-correlator-takeover:
    exec bash scripts/chaos/tests/correlator-takeover-self-test.sh

# Run the graceful-stop option checks, its fixture generator and its STOP answer verdict without the
# other external harness checks.
test-chaos-graceful-stop:
    exec bash scripts/chaos/tests/graceful-stop-self-test.sh

# Run the stopped-intake option checks, its fixture generator and its verdict without the other external
# harness checks.
test-chaos-stopped-intake:
    exec bash scripts/chaos/tests/stopped-intake-self-test.sh

# Run the stopped-poll option checks, its answer generator, its Prometheus server and its verdict
# without the other external harness checks.
test-chaos-stopped-poll:
    exec bash scripts/chaos/tests/stopped-poll-self-test.sh

# Run the key-failures option checks, its fixture generator and its strict verdict with expected
# failures without the other external harness checks.
test-chaos-key-failures:
    exec bash scripts/chaos/tests/key-failures-self-test.sh

# Run the window-terminal option checks, its burst generator, its expected results and its strict
# verdict without the other external harness checks.
test-chaos-window-terminal:
    exec bash scripts/chaos/tests/window-terminal-self-test.sh

# Run the returning-branch option checks, its record generator, its expected results and its strict
# verdict without the other external harness checks.
test-chaos-returning-branch:
    exec bash scripts/chaos/tests/returning-branch-self-test.sh

# Run the drained-expiry option checks, its payload generator and its branch-lifetime verdict without
# the other external harness checks.
test-chaos-drained-expiry:
    exec bash scripts/chaos/tests/drained-expiry-self-test.sh

# Run the moved-branch option checks, its record generator, its placement, the node it loses for good
# and the replica that takes over, its expected results, the readings and the rows it names as lost, the
# moves it waits for, the branches it names as having come back, the losses it counts and its strict
# verdict without the other external harness checks.
test-chaos-moved-branch:
    exec bash scripts/chaos/tests/moved-branch-self-test.sh

# Run the full-staging option checks, its record generator, the placement it waits for, the reader of
# the relay's rows, the rows and answers it expects and its strict verdict without the other external
# harness checks.
test-chaos-full-staging:
    exec bash scripts/chaos/tests/full-staging-self-test.sh

# Run the missed-move option checks, its record generator, the parts it gives the nodes, the moves it
# waits for, the cuts it makes and the order in which it ends them, its expected results and its
# strict verdict without the other external harness checks.
test-chaos-missed-move:
    exec bash scripts/chaos/tests/missed-move-self-test.sh

# Run the missed-inherited-move option checks, its record generator, when it takes a step for
# confirmed, what it waits for during the outage, its expected results and its strict verdict without
# the other external harness checks.
test-chaos-missed-inherited-move:
    exec bash scripts/chaos/tests/missed-inherited-move-self-test.sh

# Run the missed-rows option checks, its record generator, where it places the lists and the rows, the
# order of its cuts and statements, the runs it refuses, the answers it reads and its strict verdict
# without the other external harness checks.
test-chaos-missed-rows:
    exec bash scripts/chaos/tests/missed-rows-self-test.sh

# Run the lost-list-owner option checks, failover-state gate, kill/statement order, answers it reads
# and its strict verdict without the other external harness checks.
test-chaos-lost-list-owner:
    exec bash scripts/chaos/tests/lost-list-owner-self-test.sh

# Run the controls of a run's own name server, its overlay, its answers, the questions read in its
# log and the start in which the last node comes late, without the other external harness checks.
test-chaos-name-server:
    exec bash scripts/chaos/tests/name-server-self-test.sh

# Run the wasm-replica-loss option checks, its record generator, what it reads from a placement and
# from its bursts, and its strict verdict without the other external harness checks.
test-chaos-wasm-replica-loss:
    exec bash scripts/chaos/tests/wasm-replica-loss-self-test.sh

# Run the wasm-reset-owner-loss option checks, its rounds, the resets it asks for, how it recognizes
# the server that took over, and its strict verdict without the other external harness checks.
test-chaos-wasm-reset-owner-loss:
    exec bash scripts/chaos/tests/wasm-reset-owner-loss-self-test.sh

# Run the wasm-change-before-failover option checks, its ungrouped fixture, its rounds, how it
# recognizes takeover, and its strict verdict without the other external harness checks.
test-chaos-wasm-change-before-failover:
    exec bash scripts/chaos/tests/wasm-change-before-failover-self-test.sh

# Run the replaced-owner option checks, its record generator, the parts it gives the nodes, the lead
# it requires of the former owner, its expected results and its strict verdict without the other
# external harness checks.
test-chaos-replaced-owner:
    exec bash scripts/chaos/tests/replaced-owner-self-test.sh

# Run the returned-replica option checks, its deployment, the parts it gives the nodes, the place it
# requires of the parametrizer's partition, its records and its strict verdict without the other
# external harness checks.
test-chaos-returned-replica:
    exec bash scripts/chaos/tests/returned-replica-self-test.sh

# Run the restarted-replica option checks, its deployment, its record generator, the parts it gives
# the nodes, the answers it requires in the owner's log, its expected results and its strict verdict
# without the other external harness checks.
test-chaos-restarted-replica:
    exec bash scripts/chaos/tests/restarted-replica-self-test.sh

# Run the blocked-replica option checks, its record generator, expected recall derivation, node
# role assignment, two-replica status matching and strict verdict without the other external
# harness checks.
test-chaos-blocked-replica:
    exec bash scripts/chaos/tests/blocked-replica-self-test.sh

# Run the stopped-owner option checks, its deployment, its record generator, the parts it gives the
# nodes, the statements that place its graph, the reading of the stopped node's report, its expected
# results and its strict verdict without the other external harness checks.
test-chaos-stopped-owner:
    exec bash scripts/chaos/tests/stopped-owner-self-test.sh

# Run the bound-group-stop option checks, its deployment overlay, its record generator and its
# strict verdict without the other external harness checks.
test-chaos-bound-group-stop:
    exec bash scripts/chaos/tests/bound-group-stop-self-test.sh

# Run the replaced-state option checks, its record generator, the parts it gives the nodes, the
# statements that place its graph and replace every state, its expected results and its strict verdict
# without the other external harness checks.
test-chaos-replaced-state:
    exec bash scripts/chaos/tests/replaced-state-self-test.sh

# Run the surviving-copy option checks, its record generator, its evidence predicates and its strict
# verdict without the other external harness checks.
test-chaos-surviving-copy:
    exec bash scripts/chaos/tests/surviving-copy-self-test.sh

# Run the missing-copy option checks, its evidence predicates and its strict verdict without the
# other external harness checks.
test-chaos-missing-copy:
    exec bash scripts/chaos/tests/missing-copy-self-test.sh

# Run the replaced-replica option checks, its record generator, its evidence predicates and its
# strict verdict without the other external harness checks.
test-chaos-replaced-replica:
    exec bash scripts/chaos/tests/replaced-replica-self-test.sh

# Run the equal-copies option checks, the order of its steps and its strict verdict without the other
# external harness checks.
test-chaos-equal-copies:
    exec bash scripts/chaos/tests/equal-copies-self-test.sh

# Run the held-rows option checks, its burst generator and its strict verdict over the output of both
# sources without the other external harness checks.
test-chaos-held-rows:
    exec bash scripts/chaos/tests/held-rows-self-test.sh

# Run the resumed-owner option checks, its burst generator, when its orders count as held and its
# junction as moved, and its strict verdict without the other external harness checks.
test-chaos-resumed-owner:
    exec bash scripts/chaos/tests/resumed-owner-self-test.sh

# Run the lost-relay-owner option checks, its burst generator, its placement checks and its strict
# verdict without the other external harness checks.
test-chaos-lost-relay-owner:
    exec bash scripts/chaos/tests/lost-relay-owner-self-test.sh

# Run the moved-relay-order option checks, its wave generator, and its per-branch ordering verdict
# without the other external harness checks.
test-chaos-moved-relay-order:
    exec bash scripts/chaos/tests/moved-relay-order-self-test.sh

# Run the relocated-chain option checks, its burst generator, its expected results, the readings it
# names as lost and its strict verdict without the other external harness checks.
test-chaos-relocated-chain:
    exec bash scripts/chaos/tests/relocated-chain-self-test.sh

# Run the relay-holds option checks, its burst generator, its choice of branches, the refusals it
# counts and its strict verdict without the other external harness checks.
test-chaos-relay-holds:
    exec bash scripts/chaos/tests/relay-holds-self-test.sh

# Run the moved-timers option checks, its load generator, its expected results, its count of the
# windows that fell due during a move and its strict verdict without the other external harness checks.
test-chaos-moved-timers:
    exec bash scripts/chaos/tests/moved-timers-self-test.sh

# Run the claimed-timers option checks, its load generator, its expected results and its strict
# verdict without the other external harness checks.
test-chaos-claimed-timers:
    exec bash scripts/chaos/tests/claimed-timers-self-test.sh

# Run the stopped-timers option checks, its load generator, its node placement, its target STOP
# timing, its expected results, its count of windows due during round STOPs and its strict verdict
# without the other external harness checks.
test-chaos-stopped-timers:
    exec bash scripts/chaos/tests/stopped-timers-self-test.sh

# Run the unplaced-reader option checks, its fixture generator and its strict verdict without the
# other external harness checks.
test-chaos-unplaced-reader:
    exec bash scripts/chaos/tests/unplaced-reader-self-test.sh

# Run the prometheus-exposition option checks, fixture generator, exposition parser and strict
# verdict without the other external harness checks or Docker.
test-chaos-prometheus-exposition:
    exec bash scripts/chaos/tests/prometheus-exposition-self-test.sh

# Run the credential-renewal option checks, its in-place file replacement, its certificate probe
# against local TLS 1.3 servers that ask for a client certificate, and its verdict over passing,
# symptomatic and unjudgeable evidence, without the other external harness checks or Docker.
test-chaos-credential-renewal:
    exec bash scripts/chaos/tests/credential-renewal-self-test.sh

# Run the database-failure option checks, its deployment overlays and its verdict without the other
# external harness checks; rendering the overlays needs the Compose plugin but no daemon.
test-chaos-database-failure:
    exec bash scripts/chaos/tests/database-failure-self-test.sh

# Check the per-node volume mounts and the evidence required to prove a fatal file write.
test-chaos-node-file-failure:
    exec bash scripts/chaos/tests/node-file-failure-self-test.sh

# Run the observed-handoff option checks, its record generator and its verdict without the other
# external harness checks.
test-chaos-observed-handoff:
    exec bash scripts/chaos/tests/observed-handoff-self-test.sh

# Run the moved-partition option checks, its record generator, how it reads a drain's answer and its
# strict verdict without the other external harness checks.
test-chaos-moved-partition:
    exec bash scripts/chaos/tests/moved-partition-self-test.sh

# Run the moved-rows option checks, its order generator and expected orders, where it places the graph,
# the partitions it reads from a description, the drains that count as exercised, the end of the change
# it reads and its strict verdict without the other external harness checks.
test-chaos-moved-rows:
    exec bash scripts/chaos/tests/moved-rows-self-test.sh

# Run the interrupted-copy option checks, its record generator, the parts it gives the nodes, how it
# reads what a node received, which cuts count and its strict verdict without the other external
# harness checks.
test-chaos-interrupted-copy:
    exec bash scripts/chaos/tests/interrupted-copy-self-test.sh

# Run the stale-claim option checks, its record generator, the parts it gives the nodes, how it
# reads partition placement and its strict verdict without the other external harness checks.
test-chaos-stale-claim:
    exec bash scripts/chaos/tests/stale-claim-self-test.sh

# Run the interrupted-takeover four-node option checks, its record generator, node roles, budget
# installation check, placement/recovery parser, cut exercise rules and strict verdict without Docker.
test-chaos-interrupted-takeover:
    exec bash scripts/chaos/tests/interrupted-takeover-self-test.sh

# Run the long-catalog option checks, its record generator, the parts it gives the nodes, its
# placement checks and its strict verdict without the other external harness checks.
test-chaos-long-catalog:
    exec bash scripts/chaos/tests/long-catalog-self-test.sh

# Run the traded-keys option checks, its record generator, its expected pairs, the end of a change it
# reads and its strict verdict without the other external harness checks.
test-chaos-traded-keys:
    exec bash scripts/chaos/tests/traded-keys-self-test.sh

# Run the new-keys option checks, the keys its late customers bring, how it reads what a drain moved,
# the steps it records and its strict verdict without the other external harness checks.
test-chaos-new-keys:
    exec bash scripts/chaos/tests/new-keys-self-test.sh

# Run the late-switch option checks, its record generator, its answer summaries, its change-ended
# parsing and its strict verdict without the other external harness checks.
test-chaos-late-switch:
    exec bash scripts/chaos/tests/late-switch-self-test.sh

# Run the failed-swap option checks and strict verdict without the other external harness checks.
test-chaos-failed-swap:
    exec bash scripts/chaos/tests/failed-swap-self-test.sh

# Run the grown-topic option checks, its record generator, its deployment overlay, how it places a
# burst, what it reads from a description of the parametrizer and its strict verdict without the other
# external harness checks; rendering the overlay needs the Compose plugin but no daemon.
test-chaos-grown-topic:
    exec bash scripts/chaos/tests/grown-topic-self-test.sh

# Run the grown-topic-timers option checks, its record generator and its strict verdict without the
# other external harness checks.
test-chaos-grown-topic-timers:
    exec bash scripts/chaos/tests/grown-topic-timers-self-test.sh

# Run the second-growth option checks, record generator, and strict verdict checks.
test-chaos-second-growth:
    exec bash scripts/chaos/tests/second-growth-self-test.sh

# Run the twice-grown-topic option checks, its record generator, what it reads from a description of
# the parametrizer across two growths and its strict verdict without the other external harness checks.
test-chaos-twice-grown-topic:
    exec bash scripts/chaos/tests/twice-grown-topic-self-test.sh

# Run the grown-timers option checks, its record generator and its strict verdict over synthetic
# ledgers without a container or a product image.
test-chaos-grown-timers:
    exec bash scripts/chaos/tests/grown-timers-self-test.sh

# Run the reset-moving-keys option checks, its records and what it waits for, how it holds its readings
# until the reset begins, how its rounds correct that time, which rounds without a reset follow, and its
# strict verdict without the other external harness checks.
test-chaos-reset-moving-keys:
    exec bash scripts/chaos/tests/reset-moving-keys-self-test.sh

# Run the backup-moving-keys option checks, its record generator and expected orders, the placement
# it relies on, the end of the change it reads and its strict verdict without the other external
# harness checks.
test-chaos-backup-moving-keys:
    exec bash scripts/chaos/tests/backup-moving-keys-self-test.sh

# Run the paused-endpoint option checks, its record generator, its client's posts mode and its verdict
# without the other external harness checks.
test-chaos-paused-endpoint:
    exec bash scripts/chaos/tests/paused-endpoint-self-test.sh

# Run the stopped-requests option checks, its record generator, its reading of a run's answers and its
# verdict without the other external harness checks.
test-chaos-stopped-requests:
    exec bash scripts/chaos/tests/stopped-requests-self-test.sh

# Run the stopped-confirmations option checks, its record generator, when it takes a round's records to
# rest in the emitter, its reading of statements and positions and its verdict without the other
# external harness checks.
test-chaos-stopped-confirmations:
    exec bash scripts/chaos/tests/stopped-confirmations-self-test.sh

# Run the stopped-retry option checks, its record generator, its placement and retrying checks, its
# reading of statements and its verdict without the other external harness checks.
test-chaos-stopped-retry:
    exec bash scripts/chaos/tests/stopped-retry-self-test.sh

# Run the iceberg-commit-drop option checks, its record generator, its summaries of the endpoint's
# answers and the drop's answer, its verdict, its Iceberg catalog client against a stub catalog and
# the argument rules of its storage stall, without the other external harness checks or Docker.
test-chaos-iceberg-commit-drop:
    exec bash scripts/chaos/tests/iceberg-commit-drop-self-test.sh

# Run the snowflake-appends option checks, its record generator, the certificates and tokens it makes,
# its reading of the ledgers and of its planned steps, what counts as exercised, its verdict, and its
# HTTPS front and tables client against a stub service, without the other external harness checks or
# Docker.
test-chaos-snowflake-appends:
    exec bash scripts/chaos/tests/snowflake-appends-self-test.sh

# Run the bigquery-renewal option checks, the certificate and deployment that lead Google's names to
# the run, its reading of the ledgers, its search for tokens, its verdict, and its identity services
# and tables client against a stub service, without the other external harness checks or a container.
test-chaos-bigquery-renewal:
    exec bash scripts/chaos/tests/bigquery-renewal-self-test.sh

# Run the paused-subscriber option checks, its record generator, its client and transcript, the proof
# that gossip gave the frozen node up and its strict verdict without the other external harness
# checks.
test-chaos-paused-subscriber:
    exec bash scripts/chaos/tests/paused-subscriber-self-test.sh

# Run the state-defaults option checks, its expected results and its strict verdict without the other
# external harness checks.
test-chaos-state-defaults:
    exec bash scripts/chaos/tests/state-defaults-self-test.sh

# Run the slow-replica option checks, its overlay, its expected results, its readings of the graph's
# placement, the checkpoints and the hold, its strict verdict and the size rule of its storage
# without the other external harness checks. Rendering the overlay needs the Docker CLI but no daemon.
test-chaos-slow-replica:
    exec bash scripts/chaos/tests/slow-replica-self-test.sh

# Run the kept-connections option checks, its record generator, its statements, its client's
# connections mode and its verdict without the other external harness checks.
test-chaos-kept-connections:
    exec bash scripts/chaos/tests/kept-connections-self-test.sh

# Run the kept-records option checks, its record generator, its graph and deployment overlay, its load
# against a stub publisher, its choice of the slow node, its reading of the pauses and its verdict
# without the other external harness checks; rendering the overlay needs the Compose plugin but no daemon.
test-chaos-kept-records:
    exec bash scripts/chaos/tests/kept-records-self-test.sh

# Run the crowded-relays option checks, its record generator, its graph and placement, its readings of
# the small server and its verdict without the other external harness checks.
test-chaos-crowded-relays:
    exec bash scripts/chaos/tests/crowded-relays-self-test.sh

# Run the many-rows option checks, its record generator, its graph and placement, its check that a
# batch was too long to describe at once and its verdict without the other external harness checks.
test-chaos-many-rows:
    exec bash scripts/chaos/tests/many-rows-self-test.sh

# Run the crowded-links option checks, its graph and placement, its verdict and the controls of its
# client program without the other external harness checks.
test-chaos-crowded-links:
    PYTHONDONTWRITEBYTECODE=1 python3 -m unittest scripts.chaos.tests.test_crowded_links
    bash scripts/chaos/tests/crowded-links-self-test.sh

# Run the crowded-sender option checks, its record generator, its graph and placement, its readings of
# the two small servers and its verdict without the other external harness checks.
test-chaos-crowded-sender:
    exec bash scripts/chaos/tests/crowded-sender-self-test.sh

# Run the hostname-handover option checks, its record generator, its client's routes mode and its
# verdict without the other external harness checks.
test-chaos-hostname-handover:
    exec bash scripts/chaos/tests/hostname-handover-self-test.sh

# Retain shell coverage of the lifetimes verifier controls.
coverage-chaos-lifetimes-verifiers:
    #!/usr/bin/env bash
    set -euo pipefail
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/verify-lifetimes-evidence.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/lifetimes-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-lifetimes-verifier-coverage") }} scripts/chaos/tests/lifetimes-self-test.sh

# Retain shell coverage of the state, clock and window verifier controls.
coverage-chaos-stateful-verifiers:
    #!/usr/bin/env bash
    set -euo pipefail
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/verify-clock-evidence.sh") }},{{ quote(invocation_directory() / "scripts/chaos/verify-state-evidence.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/stateful-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-stateful-verifier-coverage") }} scripts/chaos/tests/stateful-self-test.sh

# Requires kcov; retains shell Cobertura coverage for the probe and its regression controls.
coverage-chaos-rate-probe:
    #!/usr/bin/env bash
    set -euo pipefail
    # kcov's Bash descriptor exchange cannot handle an inherited limit near INT_MAX.
    descriptor_limit="$(ulimit -n)"
    if [[ "${descriptor_limit}" == unlimited ]] || ((descriptor_limit > 65536)); then
        ulimit -n 65536
    fi
    kcov --clean --include-path={{ quote(invocation_directory() / "scripts/chaos/link-degradation.sh") }},{{ quote(invocation_directory() / "scripts/chaos/tests/rate-probe-self-test.sh") }} {{ quote(cargo_target_dir / "chaos-rate-probe-coverage") }} scripts/chaos/tests/rate-probe-self-test.sh

# Regenerate the prebuilt WASM guests the chaos scenarios upload, after a guest ABI change: the
# branch-counting guest and the row-holding guest. The chaos runner itself never builds guest code;
# `cargo test --package nervix-wasm` checks that each checked-in module still equals what this writes.
chaos-wasm-fixture:
    cargo test --package nervix-wasm --test chaos_branch_counter -- --ignored write_the_branch_counter_module
    cargo test --package nervix-wasm --test chaos_row_holder -- --ignored write_the_row_holder_module

# Check that both checked-in chaos guests equal what `chaos-wasm-fixture` writes, and drive each
# through the host for its per-branch counts, the rows it holds and its restore from saved state, as
# `just test` does.
test-chaos-wasm-fixture:
    cargo test --package nervix-wasm --test chaos_branch_counter --test chaos_row_holder

server *args: build-deps generate-dev-tls
    NERVIX_NODE_ID="${NERVIX_NODE_ID:-node-1}" \
    NERVIX_INTERCONNECT_TLS_CA="${NERVIX_INTERCONNECT_TLS_CA:-tls/dev/ca.pem}" \
    NERVIX_INTERCONNECT_TLS_CERT="${NERVIX_INTERCONNECT_TLS_CERT:-tls/dev/node.pem}" \
    NERVIX_INTERCONNECT_TLS_KEY="${NERVIX_INTERCONNECT_TLS_KEY:-tls/dev/node-key.pem}" \
    cargo run --package nervix-server --bin nervix-server -- {{ args }}

client *args: build-deps
    cargo run --package nervix-cli -- {{ args }}

build-web-console:
    python3 -m scripts.build_web_console

# Keep the console build's wasm-bindgen CLI selection, installation and verification counters
# beside the other tooling reports.
coverage-wasm-bindgen:
    #!/usr/bin/env bash
    set -euo pipefail
    coverage=(uvx --from coverage==7.11.0 coverage)
    mkdir -p "{{ cargo_target_dir }}/wasm-bindgen-coverage"
    "${coverage[@]}" run --data-file "{{ cargo_target_dir }}/wasm-bindgen-coverage/python.coverage" --branch --source=scripts.wasm_bindgen,scripts.tests.test_wasm_bindgen -m unittest scripts.tests.test_wasm_bindgen
    "${coverage[@]}" lcov --data-file "{{ cargo_target_dir }}/wasm-bindgen-coverage/python.coverage" -o "{{ cargo_target_dir }}/wasm-bindgen-coverage/python.lcov"

build-server:
    CARGO_TARGET_DIR={{ cargo_target_dir }}/server cargo build {{ release_flag }} --package nervix-server --bin nervix-server

# Reuse an already available packaged image's runtime libraries for a local Chaos candidate.
# The two binaries of this checkout are built in the Amazon Linux 2023 builder, with its kache and
# the build_mode profile, so they use the image's own C library, then stripped into a small,
# temporary Docker context so the source tree is never sent to the overlay build.
build-chaos-local-image tag="nervix:backup-local" base="nervix:chaos-current":
    #!/usr/bin/env bash
    set -euo pipefail
    revision="$(git rev-parse HEAD)"
    checkout_status="$(git status --porcelain --untracked-files=no)"
    if [[ -n "${checkout_status}" ]]; then
        revision="${revision}-dirty"
    fi
    mkdir -p {{ quote(cargo_target_dir) }}
    stage="$(mktemp -d {{ quote(cargo_target_dir + "/backup-chaos-image.XXXXXX") }})"
    trap 'rm -rf "${stage}"' EXIT
    just docker-build-local-artifacts {{ quote(build_mode) }} "${stage}"
    llvm-strip-23 "${stage}/nervix-server" "${stage}/nervix-cli"
    cat >"${stage}/Dockerfile" <<'EOF'
    ARG BASE
    FROM ${BASE}
    COPY nervix-server /usr/local/bin/nervix-server
    COPY nervix-cli /usr/local/bin/nervix-cli
    EOF
    docker build --build-arg BASE={{ quote(base) }} \
        --label "org.opencontainers.image.revision=${revision}" \
        --tag {{ quote(tag) }} "${stage}"

# Overlay a diagnostic server of one Deloxide selection, built in release mode from this checkout,
# with this checkout's CLI and the evidence report tool, on an already available packaged image, for
# a local Chaos run of a diagnostic image. All three are built in the Amazon Linux 2023 builder with
# its kache. Its labels name the selection and this checkout's revision, as `docker-build-diagnostic`
# does for the image CI runs.
build-chaos-diagnostic-image tag="nervix:diagnostic-local" base="ghcr.io/nervix-io/nervix:al2023-latest" selection="deloxide-order":
    #!/usr/bin/env bash
    set -euo pipefail
    case {{ quote(selection) }} in
        deloxide | deloxide-order | deloxide-stress) ;;
        *) echo "unknown diagnostic selection: {{ selection }}" >&2; exit 2 ;;
    esac
    revision="$(git rev-parse HEAD)"
    checkout_status="$(git status --porcelain --untracked-files=no)"
    if [[ -n "${checkout_status}" ]]; then
        revision="${revision}-dirty"
    fi
    mkdir -p {{ quote(cargo_target_dir) }}
    stage="$(mktemp -d {{ quote(cargo_target_dir + "/diagnostic-chaos-image.XXXXXX") }})"
    trap 'rm -rf "${stage}"' EXIT
    just docker-build-local-artifacts {{ quote(selection) }} "${stage}"
    llvm-strip-23 "${stage}/nervix-server" "${stage}/nervix-cli" "${stage}/nervix-deadlock-report"
    cat >"${stage}/Dockerfile" <<'EOF'
    ARG BASE
    FROM ${BASE}
    COPY nervix-server nervix-cli nervix-deadlock-report /usr/local/bin/
    EOF
    docker build --build-arg BASE={{ quote(base) }} \
        --label io.nervix.diagnostic.selection={{ quote(selection) }} \
        --label "org.opencontainers.image.revision=${revision}" \
        --tag {{ quote(tag) }} "${stage}"

# Build a diagnostic node: nervix-server in the `deloxide` mode, whose tracked locks report an active
# deadlock with evidence and end the process. Its own target directory keeps it from replacing the
# ordinary binary; it is a diagnostic artifact, never a release product.
build-diagnostic-server selection="deloxide":
    CARGO_TARGET_DIR={{ cargo_target_dir }}/deloxide cargo build {{ release_flag }} --package nervix-server --bin nervix-server --features {{ quote(selection) }}

build-cli:
    CARGO_TARGET_DIR={{ cargo_target_dir }}/cli cargo build {{ release_flag }} --package nervix-cli --bin nervix-cli

[parallel]
build-apps: build-cli build-server

build-all: generate-dev-tls build-deps build-apps

wasm-processor-rust-guest:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo build \
        --manifest-path examples/wasm-processors/rust-guest/Cargo.toml \
        --target wasm32-unknown-unknown \
        --release
    test -s examples/wasm-processors/rust-guest/target/wasm32-unknown-unknown/release/nervix_wasm_processor_rust_guest.wasm

# DB-IP publishes one City Lite build per month, so the current month is tried first and the
# previous one is the fallback for the days before a new build appears.
download-datalake-dbip:
    #!/usr/bin/env bash
    set -euo pipefail
    destination="examples/datalake/geo-wasm-guest/dbip-city-lite.mmdb.gz"
    if [[ -s "${destination}" ]]; then
        exit 0
    fi
    year="$(date -u +%Y)"
    month="$(date -u +%m)"
    months=()
    for _ in 1 2; do
        months+=("${year}-${month}")
        if [[ "${month}" == "01" ]]; then
            year="$((10#${year} - 1))"
            month="12"
        else
            month="$(printf '%02d' "$((10#${month} - 1))")"
        fi
    done
    mkdir -p "$(dirname "${destination}")"
    tmp="$(mktemp "${destination}.tmp.XXXXXX")"
    trap 'rm -f "${tmp}"' EXIT
    for release in "${months[@]}"; do
        url="https://download.db-ip.com/free/dbip-city-lite-${release}.mmdb.gz"
        if curl -L --proto '=https' --tlsv1.2 -sSf "${url}" -o "${tmp}"; then
            echo "downloaded DB-IP City Lite ${release}"
            mv "${tmp}" "${destination}"
            exit 0
        fi
    done
    echo "no DB-IP City Lite build available for ${months[*]}" >&2
    exit 1

wasm-datalake-geo-guest: download-datalake-dbip
    #!/usr/bin/env bash
    set -euo pipefail
    artifact="examples/datalake/geo-wasm-guest/target/wasm32-unknown-unknown/release/nervix_datalake_geo_wasm_guest.wasm"
    resource_dir="examples/datalake/geo-wasm-guest/resource"
    cargo build \
        --manifest-path examples/datalake/geo-wasm-guest/Cargo.toml \
        --target wasm32-unknown-unknown \
        --release
    test -s "${artifact}"
    rm -rf "${resource_dir}"
    mkdir -p "${resource_dir}"
    cp "${artifact}" "${resource_dir}/"
    test "$(find "${resource_dir}" -type f | wc -l)" -eq 1

provision-datalake-iceberg:
    docker compose run --rm -e ICEBERG_INIT_HOLD=false datalake-iceberg-init

duckdb-datalake:
    #!/usr/bin/env bash
    set -euo pipefail
    if ! command -v duckdb >/dev/null 2>&1; then
        echo "duckdb is required to query the datalake Iceberg tables" >&2
        exit 127
    fi
    duckdb :memory: -init examples/datalake/duckdb_iceberg.sql

wasm-processor-go-guest:
    #!/usr/bin/env bash
    set -euo pipefail
    if ! command -v tinygo >/dev/null 2>&1; then
        echo "tinygo is required to build the native non-WASI Go WASM guest" >&2
        echo "standard Go only supports js/wasm and wasip1/wasm outputs" >&2
        exit 127
    fi
    cd examples/wasm-processors/go-guest
    # TinyGo compiles against the standard library of the Go toolchain that `go` selects, and
    # automatic selection never moves below a newer host Go, so the go.mod toolchain is forced.
    toolchain="$(sed -n 's/^toolchain //p' go.mod)"
    test -n "${toolchain}"
    GOTOOLCHAIN="${toolchain}" tinygo build \
        -target=wasm-unknown \
        -scheduler=none \
        -opt=z \
        -panic=trap \
        -no-debug \
        -o nervix_wasm_processor_go_guest.wasm \
        .
    test -s nervix_wasm_processor_go_guest.wasm

[parallel]
wasm-processor-guests: wasm-processor-rust-guest wasm-processor-go-guest

generate-dev-tls:
    #!/usr/bin/env bash
    set -euo pipefail
    bash scripts/generate_dev_tls.sh

generate-test-onnx output="tests/fixtures/onnx/simple_score.onnx" alternate_output="tests/fixtures/onnx/alternate_score.onnx" batch_output="tests/fixtures/onnx/batch_score.onnx" f64_output="tests/fixtures/onnx/f64_score.onnx" matrix_output="tests/fixtures/onnx/matrix_identity.onnx" dynamic_batch_output="tests/fixtures/onnx/dynamic_batch_score.onnx" scalar_output="tests/fixtures/onnx/scalar_identity.onnx" running_sum_output="tests/fixtures/onnx/running_sum.onnx" checked_running_sum_output="tests/fixtures/onnx/checked_running_sum.onnx" paired_running_sum_output="tests/fixtures/onnx/paired_running_sum.onnx" wide_running_sum_output="tests/fixtures/onnx/wide_running_sum.onnx" slow_score_output="tests/fixtures/onnx/slow_score.onnx" table_score_output="tests/fixtures/onnx/table_score.onnx":
    python3 scripts/train_simple_onnx.py --output {{ output }} --alternate-output {{ alternate_output }} --batch-output {{ batch_output }} --f64-output {{ f64_output }} --matrix-output {{ matrix_output }} --dynamic-batch-output {{ dynamic_batch_output }} --scalar-output {{ scalar_output }} --running-sum-output {{ running_sum_output }} --checked-running-sum-output {{ checked_running_sum_output }} --paired-running-sum-output {{ paired_running_sum_output }} --wide-running-sum-output {{ wide_running_sum_output }} --slow-score-output {{ slow_score_output }} --table-score-output {{ table_score_output }}

# Install a CPU or CUDA 13 runtime. The `host` platform selects the current machine.
download-onnxruntime flavor="cpu" platform="host":
    bash scripts/download_onnxruntime.sh --flavor {{ quote(flavor) }} --platform {{ quote(platform) }}

# Check runtime package selection and the CPU/CUDA image build targets.
test-onnxruntime:
    uv run --locked python -m unittest scripts.tests.test_onnxruntime scripts.tests.test_train_simple_onnx

# Check the caller-selected destinations of every generated ONNX model.
test-onnx-fixtures:
    python3 -m unittest scripts.tests.test_train_simple_onnx

# Build both final targets with fixture binaries and check layer sharing and runtime dependencies.
test-onnxruntime-docker:
    #!/usr/bin/env bash
    set -euo pipefail
    just docker-prepare-qemu linux/amd64
    mkdir -p target
    fixture_context="$(mktemp -d "${PWD}/target/onnxruntime-docker.XXXXXX")"
    trap 'rm -rf "${fixture_context}"' EXIT
    # The release targets copy the builder's /artifacts/release.
    mkdir -p "${fixture_context}/artifacts/release/nervix-server.bundle"
    for binary in nervix-server nervix-cli nervix-plexus-format; do
        cat > "${fixture_context}/artifacts/release/${binary}" <<'SH'
    #!/bin/sh
    basename "$0"
    SH
        chmod +x "${fixture_context}/artifacts/release/${binary}"
    done
    printf 'Sonic bundle fixture\n' > "${fixture_context}/artifacts/release/nervix-server.bundle/manifest"
    for variant in cpu cuda; do
        base=al2023-base
        if [[ "${variant}" == cuda ]]; then
            base=cuda-base
        fi
        docker buildx build -f Dockerfile.al2023 --target "${base}" --platform linux/amd64 \
            --load --tag "nervix:onnxruntime-${variant}-base-check" .
        image="nervix:onnxruntime-${variant}-check"
        docker buildx build -f Dockerfile.al2023 --target "${variant}" --platform linux/amd64 \
            --build-context "builder=${fixture_context}" --load --tag "${image}" .
        test "$(docker run --rm "${image}")" = nervix-server
        docker run --rm --entrypoint /bin/sh "${image}" -c '
            set -eu
            if test -f /usr/local/lib/libonnxruntime_providers_cuda.so; then
                ldconfig -p | grep -F libcudnn.so.9
            fi
            for library in /usr/local/lib/libonnxruntime*.so /usr/lib64/libcudnn*.so.9; do
                test -f "${library}" || continue
                dependencies="$(ldd "${library}")"
                printf "%s\n%s\n" "${library}" "${dependencies}"
                # The NVIDIA container runtime injects the host driver when --gpus is used.
                missing="$(printf "%s\n" "${dependencies}" | awk '\''/not found/ && $1 != "libcuda.so.1"'\'')"
                test -z "${missing}"
            done
        '
    done
    uv run --locked python - <<'PY'
    import json
    import subprocess

    def layers(image):
        result = subprocess.check_output(["docker", "image", "inspect", image], text=True)
        return json.loads(result)[0]["RootFS"]["Layers"]

    def filesystem_history(image):
        result = subprocess.check_output([
            "docker", "image", "history", "--no-trunc", "--human=false", "--format", "json", image,
        ], text=True)
        rows = [json.loads(line) for line in result.splitlines()]
        return [row["CreatedBy"] for row in reversed(rows) if int(row["Size"]) > 0]

    al2023 = layers("nervix:onnxruntime-cpu-base-check")
    cuda = layers("nervix:onnxruntime-cuda-base-check")
    if cuda[:len(al2023)] != al2023 or len(cuda) != len(al2023) + 1:
        raise SystemExit("CUDA must add exactly one filesystem layer directly above Amazon Linux 2023")
    for variant, base in (("cpu", al2023), ("cuda", cuda)):
        image = f"nervix:onnxruntime-{variant}-check"
        runtime = layers(image)
        if runtime[:len(base)] != base or len(runtime) <= len(base):
            raise SystemExit(f"{variant}: Nervix runtime layers must follow the selected base")
        first_runtime_layer = " ".join(filesystem_history(image)[len(base)].split())
        command = first_runtime_layer.partition(" /bin/sh -c ")[2]
        if not command.startswith("microdnf --releasever=latest upgrade -y"):
            raise SystemExit(f"{variant}: Amazon Linux updates must immediately follow the selected base")

    if layers("nervix:onnxruntime-cpu-check")[-4:] != layers("nervix:onnxruntime-cuda-check")[-4:]:
        raise SystemExit("CPU and CUDA targets must share the Nervix binary and bundle layers")

    cuda_base = "nervix:onnxruntime-cuda-base-check"
    repository = subprocess.check_output([
        "docker", "run", "--rm", "--entrypoint", "cat", cuda_base, "/etc/yum.repos.d/cuda-amzn2023.repo",
    ], text=True).splitlines()
    if "enabled=0" not in repository:
        raise SystemExit("NVIDIA's repository must be disabled once the pinned CUDA packages are installed")

    # NVIDIA's packages name no vendor: they are the packages its repository key, D42D0685, signed.
    def cuda_versions(image):
        rows = subprocess.check_output([
            "docker", "run", "--rm", "--entrypoint", "rpm", image,
            "-qa", "--queryformat", "%{RSAHEADER:pgpsig}\\t%{NAME}=%{VERSION}-%{RELEASE}\\n",
        ], text=True).splitlines()
        signed = []
        for row in rows:
            signature, _, package = row.partition("\t")
            if signature.endswith("d42d0685"):
                signed.append(package)
        return sorted(signed)
    pinned = cuda_versions(cuda_base)
    if not pinned:
        raise SystemExit("The CUDA base must install its pinned packages from NVIDIA's repository")
    if pinned != cuda_versions("nervix:onnxruntime-cuda-check"):
        raise SystemExit("Amazon Linux updates must preserve the pinned CUDA package versions")
    print("Verified CPU/CUDA final targets, shared Nervix layers, Amazon Linux updates, and CUDA pins")
    PY

reset-local-dashboard-state:
    #!/usr/bin/env bash
    set -euo pipefail
    rm -rf .nervix-db

cluster-dashboard: build-all
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p .nervix-db/node1 .nervix-db/node2 .nervix-db/node3
    dashboard_password="${NERVIX_PASSWORD:-${NERVIX_INITIAL_USER_PASSWORD:-nervix-local-password}}"
    export NERVIX_PASSWORD="${dashboard_password}"
    export NERVIX_INITIAL_USER_PASSWORD="${NERVIX_INITIAL_USER_PASSWORD:-${dashboard_password}}"
    target_dir="${CARGO_TARGET_DIR:-target}"
    case "${target_dir}" in
        /*) ;;
        *) target_dir="${PWD}/${target_dir}" ;;
    esac
    cli_bin_dir="${target_dir}/cli/{{ build_mode }}"
    server_bin_dir="${target_dir}/server/{{ build_mode }}"
    export PATH="${cli_bin_dir}:${server_bin_dir}:${PATH}"
    # Inside a zellij session, `--layout` adds the tabs to that session, whose panes do not see the
    # environment exported above, so the dashboard always starts a session of its own.
    exec zellij --new-session-with-layout .zellij/layouts/local-3-nodes.kdl

dockerfmt:
    #!/usr/bin/env bash
    set -euo pipefail
    for file in Dockerfile*; do
        tmp="$(mktemp)"
        {{ validation_step }} "dockerfmt ${file}" -- dockerfmt < "${file}" > "${tmp}"
        mv "${tmp}" "${file}"
    done

dockerfmt-check:
    #!/usr/bin/env bash
    set -euo pipefail
    failed=0
    for file in Dockerfile*; do
        tmp="$(mktemp)"
        {{ validation_step }} "dockerfmt-check ${file}" -- dockerfmt < "${file}" > "${tmp}"
        if ! cmp -s "${file}" "${tmp}"; then
            echo "dockerfmt check failed for ${file}"
            diff -u "${file}" "${tmp}" || true
            failed=1
        fi
        rm -f "${tmp}"
    done
    exit "${failed}"

docker-prepare-qemu platform="linux/amd64":
    #!/usr/bin/env bash
    set -euo pipefail
    normalized_platform="{{ platform }}"
    if [[ "${normalized_platform}" == "linux/aarch64" ]]; then
        normalized_platform="linux/arm64"
    fi
    host_arch="$(uname -m)"
    case "${host_arch}" in
        x86_64) host_platform="linux/amd64" ;;
        aarch64|arm64) host_platform="linux/arm64" ;;
        *) host_platform="" ;;
    esac
    if [[ -n "${host_platform}" && "${normalized_platform}" != "${host_platform}" ]]; then
        docker run --privileged --rm tonistiigi/binfmt --install all
    fi

# Build the CPU image for amd64 or arm64.
docker-build-al2023 llvm_version="23" tag="nervix:al2023" platform="linux/amd64" push="false" cache_from="" cache_to="":
    just docker-build-linux cpu {{ quote(llvm_version) }} \
        {{ quote(tag) }} {{ quote(platform) }} {{ quote(push) }} {{ quote(cache_from) }} {{ quote(cache_to) }} ""

# Publish the wheel and interpreter used by the Python-binding endpoint chaos workload.
docker-build-chaos-client llvm_version="23" tag="nervix:chaos-client" push="false":
    just docker-build-linux chaos-client {{ quote(llvm_version) }} \
        {{ quote(tag) }} linux/amd64 {{ quote(push) }} "" "" ""

# Build Amazon Linux 2023 -> CUDA 13/cuDNN 9 -> Nervix, reusing CUDA across application builds.
docker-build-cuda llvm_version="23" tag="nervix:cuda" platform="linux/amd64" push="false" cache_from="" cache_to="":
    just docker-build-linux cuda {{ quote(llvm_version) }} \
        {{ quote(tag) }} {{ quote(platform) }} {{ quote(push) }} {{ quote(cache_from) }} {{ quote(cache_to) }} ""

# Build the Deloxide diagnostic image of the CPU runtime: the diagnostic server of one selection,
# deloxide, deloxide-order or deloxide-stress, with the ordinary CLI and formatter and the evidence
# report tool. Its io.nervix.diagnostic.selection label makes every chaos run judge the deadlock
# evidence of its nodes; it is a test artifact and never a release.
docker-build-diagnostic selection="deloxide-order" llvm_version="23" tag="nervix:diagnostic" platform="linux/amd64" push="false" cache_from="" cache_to="":
    just docker-build-linux diagnostic {{ quote(llvm_version) }} \
        {{ quote(tag) }} {{ quote(platform) }} {{ quote(push) }} {{ quote(cache_from) }} {{ quote(cache_to) }} \
        {{ quote(selection) }}

# Build the FIPS candidate image of the CPU runtime for amd64 or arm64: the server, each of its
# CPU-dispatch payloads and the CLI built on AWS-LC's FIPS module, which the builder inspects before
# the image exists, with the record of how the module was built. It is labelled with its module and
# as a candidate until release qualification; see docs/src/cryptography.md.
docker-build-fips llvm_version="23" tag="nervix:fips" platform="linux/amd64" push="false" cache_from="" cache_to="":
    just docker-build-linux cpu-fips {{ quote(llvm_version) }} \
        {{ quote(tag) }} {{ quote(platform) }} {{ quote(push) }} {{ quote(cache_from) }} {{ quote(cache_to) }} "" "" "" fips

# Build the FIPS candidate image of the CUDA runtime, for linux/amd64, as docker-build-fips does the
# CPU one.
docker-build-cuda-fips llvm_version="23" tag="nervix:cuda-fips" platform="linux/amd64" push="false" cache_from="" cache_to="":
    just docker-build-linux cuda-fips {{ quote(llvm_version) }} \
        {{ quote(tag) }} {{ quote(platform) }} {{ quote(push) }} {{ quote(cache_from) }} {{ quote(cache_to) }} "" "" "" fips

# Refuse a built image whose executables link an AWS-LC module other than their build's, a second
# module or another cryptography library: `fips` for a FIPS image, `ordinary` for any other.
fips-image-inspect image build="fips" platform="linux/amd64" nm="llvm-nm-23" readelf="llvm-readelf-23":
    python3 -m scripts.fips_module inspect --build {{ quote(build) }} --image {{ quote(image) }} \
        --platform {{ quote(platform) }} --nm {{ quote(nm) }} --readelf {{ quote(readelf) }}

# Record a built FIPS image's evidence for `just fips-module-release`: its digest, revision, platform,
# operating system, module build and, for every executable that links the module, the version
# symbol and what the executable reports when it runs in the image.
fips-image-evidence image target output nm="llvm-nm-23" readelf="llvm-readelf-23":
    python3 -m scripts.fips_module evidence --image {{ quote(image) }} --target {{ quote(target) }} \
        --output {{ quote(output) }} --nm {{ quote(nm) }} --readelf {{ quote(readelf) }}

# Write an image's software bill of materials as SPDX JSON, with the pinned syft release: its Amazon
# Linux packages and the Rust crates `cargo auditable` records in each executable.
fips-image-sbom image output:
    docker run --rm -v /var/run/docker.sock:/var/run/docker.sock \
        "anchore/syft:v1.57.2@sha256:e97e20b6e6d1699c60296b66ab337941724f9bd06ac279d893eda89601fc4b2a" \
        "docker:{{ image }}" -o spdx-json > {{ quote(output) }}

# Build one target of Dockerfile.al2023. A local build (NERVIX_LOCAL_BUILD) compiles what a local
# chaos recipe packages: the local-artifacts target exports its files to `output`, and the
# chaos-client target packages a debug wheel. The FIPS targets, cpu-fips and cuda-fips, build their
# executables on AWS-LC's FIPS module (crypto_module `fips`), and their labels name the module and
# mark them candidates until release qualification.
[private]
docker-build-linux image_target llvm_version tag platform push cache_from cache_to diagnostic_selection local_build="" output="" crypto_module="":
    #!/usr/bin/env bash
    set -euo pipefail
    case {{ quote(image_target) }}:{{ quote(diagnostic_selection) }}:{{ quote(local_build) }}:{{ quote(crypto_module) }} in
        cpu::: | cuda::: | chaos-client::: | diagnostic:deloxide:: | diagnostic:deloxide-order:: | diagnostic:deloxide-stress::) ;;
        cpu-fips:::fips | cuda-fips:::fips) ;;
        chaos-client::chaos-client:) ;;
        local-artifacts::debug: | local-artifacts::release:) ;;
        local-artifacts::deloxide: | local-artifacts::deloxide-order: | local-artifacts::deloxide-stress:) ;;
        *)
            echo "the {{ image_target }} image cannot be built with diagnostic selection '{{ diagnostic_selection }}', local build '{{ local_build }}' and crypto module '{{ crypto_module }}'" >&2
            exit 1
            ;;
    esac
    exports_files=false
    if [[ {{ quote(image_target) }} == "local-artifacts" ]]; then
        exports_files=true
    fi
    if [[ "${exports_files}" == true && -z {{ quote(output) }} ]] || [[ "${exports_files}" == false && -n {{ quote(output) }} ]]; then
        echo "the local-artifacts target, and only it, exports its files to a directory" >&2
        exit 1
    fi
    # Every image names the revision it was built from, so two images of one revision can be told
    # apart from two of different ones.
    revision="$(git rev-parse HEAD)"
    if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
        revision="${revision}-dirty"
    fi
    normalized_platform={{ quote(platform) }}
    if [[ "${normalized_platform}" == "linux/aarch64" ]]; then
        normalized_platform="linux/arm64"
    fi
    if [[ {{ quote(image_target) }} == cuda* && "${normalized_platform}" != "linux/amd64" ]]; then
        echo "CUDA images require linux/amd64; ONNX Runtime publishes no GPU archive for ${normalized_platform}" >&2
        exit 1
    fi
    just docker-prepare-qemu "${normalized_platform}"
    output_flags=(--load -t {{ quote(tag) }})
    if [[ {{ quote(push) }} == "true" ]]; then
        output_flags=(--push -t {{ quote(tag) }})
    fi
    if [[ -n {{ quote(output) }} ]]; then
        if [[ {{ quote(push) }} == "true" ]]; then
            echo "exported local artifacts are never pushed" >&2
            exit 1
        fi
        output_flags=(--output "type=local,dest="{{ quote(output) }})
    fi
    cache_flags=()
    if [[ -n {{ quote(cache_from) }} ]]; then
        cache_flags+=(--cache-from={{ quote(cache_from) }})
    fi
    if [[ -n {{ quote(cache_to) }} ]]; then
        cache_flags+=(--cache-to={{ quote(cache_to) }})
    fi
    label_flags=(--label "org.opencontainers.image.revision=${revision}")
    if [[ {{ quote(crypto_module) }} == "fips" ]]; then
        # The module the manifest pins, as the image's evidence and the release check name it.
        module="$(python3 -c 'import tomllib; module = tomllib.load(open("tests/fips-module.toml", "rb"))["module"]; print(module["crate"], module["crate_version"])')"
        label_flags+=(--label "io.nervix.crypto.module=${module}" --label "io.nervix.fips.qualification=candidate")
    fi
    # The sizing owner sizes the builds inside BuildKit, so their decisions reach the record a CI job
    # names from the plain progress output, where a RUN step's line reads `#<step> <seconds> <line>`.
    build_output="$(mktemp)"
    trap 'rm -f "${build_output}"' EXIT
    build_status=0
    # The remote compiler cache is optional: without its settings the builder keeps its cache in its
    # local store alone.
    docker buildx build \
        -f Dockerfile.al2023 \
        --target {{ quote(image_target) }} \
        --progress=plain \
        --platform "${normalized_platform}" \
        --build-arg "KACHE_VERSION=${KACHE_VERSION:-2.5.1}" \
        --build-arg RUST_VERSION={{ rust_toolchain_version }} \
        --build-arg LLVM_VERSION={{ quote(llvm_version) }} \
        --build-arg "KACHE_S3_BUCKET=${KACHE_S3_BUCKET:-}" \
        --build-arg "KACHE_S3_REGION=${KACHE_S3_REGION:-}" \
        --build-arg "KACHE_S3_ENDPOINT=${KACHE_S3_ENDPOINT:-}" \
        --build-arg "KACHE_S3_ACCESS_KEY=${KACHE_S3_ACCESS_KEY:-}" \
        --build-arg "KACHE_S3_SECRET_KEY=${KACHE_S3_SECRET_KEY:-}" \
        --build-arg NERVIX_DIAGNOSTIC_SELECTION={{ quote(diagnostic_selection) }} \
        --build-arg NERVIX_LOCAL_BUILD={{ quote(local_build) }} \
        --build-arg NERVIX_CRYPTO_MODULE={{ quote(crypto_module) }} \
        --build-arg "NERVIX_SOURCE_REVISION=${revision}" \
        "${label_flags[@]}" \
        "${cache_flags[@]}" \
        "${output_flags[@]}" \
        . 2>&1 | tee "${build_output}" || build_status=$?
    if [[ -n "${NERVIX_PARALLELISM_RECORD:-}" ]]; then
        sed -nE 's/^#[0-9]+ [0-9.]+ (build parallelism time=.*)$/\1/p' "${build_output}" >> "${NERVIX_PARALLELISM_RECORD}"
    fi
    exit "${build_status}"

docker-build-alpine alpine_version="3.23" llvm_version="21" tag="nervix:alpine" platform="linux/amd64" push="false" cache_from="" cache_to="":
    #!/usr/bin/env bash
    set -euo pipefail
    normalized_platform="{{ platform }}"
    if [[ "${normalized_platform}" == "linux/aarch64" ]]; then
        normalized_platform="linux/arm64"
    fi
    just docker-prepare-qemu "${normalized_platform}"
    output_flag="--load"
    if [[ "{{ push }}" == "true" ]]; then
        output_flag="--push"
    fi
    cache_from_flag=""
    if [[ -n "{{ cache_from }}" ]]; then
        cache_from_flag="--cache-from={{ cache_from }}"
    fi
    cache_to_flag=""
    if [[ -n "{{ cache_to }}" ]]; then
        cache_to_flag="--cache-to={{ cache_to }}"
    fi
    docker buildx build \
        -f Dockerfile.alpine \
        --progress=plain \
        --platform "${normalized_platform}" \
        --build-arg RUST_VERSION={{ rust_toolchain_version }} \
        --build-arg ALPINE_VERSION={{ alpine_version }} \
        --build-arg LLVM_VERSION={{ llvm_version }} \
        ${cache_from_flag} \
        ${cache_to_flag} \
        -t {{ tag }} \
        "${output_flag}" \
        .

kube-deps:
    bash scripts/kube_deps.sh

kube-deps-down:
    bash scripts/kube_deps_down.sh

kube-app:
    bash scripts/kube_app.sh

kube-app-down:
    bash scripts/kube_app_down.sh

kube-cli:
    bash scripts/kube_cli.sh

kube-cli-command command:
    bash scripts/kube_cli.sh --command "{{ command }}"

# Record timing and allocations for every repaired recurring task dependency.
bench-task-handles output="target/task-handles.json": build-web-console
    cargo bench --package nervix-server --bench task_handles --features benchmarks -- {{ quote(output) }}

coverage-task-handles output="target/task-handles.lcov" report="target/task-handles-coverage.json":
    cargo llvm-cov --bench task_handles --features benchmarks --no-default-ignore-filename-regex --lcov --output-path {{ quote(output) }} -- {{ quote(report) }}

# Inspect a benchmark harness from an existing successful instrumented run without rebuilding it.
coverage-task-handles-export executable profile output="target/task-handles-benchmark.lcov":
    #!/usr/bin/env bash
    set -euo pipefail
    llvm_bin="$(rustc --print sysroot)/lib/rustlib/$(rustc -vV | sed -n 's/^host: //p')/bin"
    "${llvm_bin}/llvm-profdata" merge -sparse {{ quote(profile) }} -o target/task-handles-benchmark.profdata
    "${llvm_bin}/llvm-cov" export {{ quote(executable) }} --instr-profile=target/task-handles-benchmark.profdata --format=lcov > {{ quote(output) }}

# Same-host retained relay selection, branch churn and authenticated pool leasing measurements.
bench-retained-channels: build-web-console wasm-processor-guests download-onnxruntime bench-retained-channels-bodies

# Native bodies also exercised by the coverage-producing benchmark smoke check.
bench-retained-channels-bodies:
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-server --features testing --lib relay_channel_cost -- --ignored --nocapture
    cargo test --package nervix-interconnect --lib established_pool_cost -- --ignored --nocapture

# Delivery correlation and authenticated frame costs, including retained state and reclamation.
bench-remote-owners: build-web-console wasm-processor-guests download-onnxruntime bench-remote-owners-bodies

[private]
bench-remote-owners-bodies:
    ORT_DYLIB_PATH="$(bash scripts/download_onnxruntime.sh --print-path)" cargo test --package nervix-server --features testing --lib remote_ack_owner_cost -- --ignored --nocapture
    cargo test --package nervix-interconnect --lib remote_relay_frame_cost -- --ignored --nocapture

# Native diagnostic owners and probes, composed separately from the ordinary report command.
test-deadlock-evidence-order:
    cargo test --package nervix-deadlock --features deloxide-order --lib
    cargo test --package nervix-primitives --features 'native deloxide-order' --lib
    cargo test --package nervix-deadlock --features deloxide-order --test active_cycles

test-deadlock-report:
    cargo test --package nervix-deadlock --features report-tool --test report_cli

# Collect both focused checks in their own mode's build and retain canonical completion evidence.
# The combined report is labeled diagnostic-evidence, outside ordinary coverage and its CRAP report.
coverage-deadlock output="target/deadlock.lcov":
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{ quote(cargo_target_dir + "/diagnostic-evidence") }}
    reports="$(mktemp -d {{ quote(cargo_target_dir + "/diagnostic-evidence/coverage.XXXXXX") }})"
    python3 -m scripts.native_coverage --target-dir {{ quote(cargo_target_dir) }} run test-deadlock-evidence-order --output "${reports}/order.lcov"
    python3 -m scripts.native_coverage --target-dir {{ quote(cargo_target_dir) }} run test-deadlock-report --output "${reports}/report.lcov"
    cat "${reports}/order.lcov" "${reports}/report.lcov" > "${reports}/combined.lcov"
    mkdir -p "$(dirname {{ quote(output) }})"
    mv "${reports}/combined.lcov" {{ quote(output) }}

# Focused live outward TLS publication and configuration-cache checks.
test-tls-policy *args:
    cargo test --package nervix-tls --lib {{ quote(args) }}

# Check the narrow maintained Tonic configuration entrypoints on their pinned source.
test-grpc-tls-source source filter="preconfigured_tls" *args:
    cargo test --manifest-path {{ quote(source / "tonic/Cargo.toml") }} --package tonic --lib --features tls-aws-lc,tls-ring {{ quote(filter) }} {{ quote(args) }}

fmt-grpc-tls-source source:
    cargo fmt --manifest-path {{ quote(source / "tonic/Cargo.toml") }} --package tonic

# Explore the registered TLS publication owner with complete canonical execution evidence.
test-outward-tls-publication:
    CARGO_TARGET_DIR={{ quote(cargo_target_dir + "/outward-tls-models/build") }} python3 -m scripts.tls_policy_checks --target-dir {{ quote(cargo_target_dir + "/outward-tls-models") }}

# Focused ordinary counters for value conversion, validation, parsing and TLS snapshot reuse.
coverage-outward-tls-values:
    BOLERO_RANDOM_ITERATIONS=0 cargo llvm-cov --no-report --package nervix-crypto-policy --lib
    cargo llvm-cov --no-report --package nervix-tls --lib
    cargo llvm-cov --no-report --package nervix-crypto --lib -- tls::
    BOLERO_RANDOM_ITERATIONS=0 cargo llvm-cov --no-report --package nervix-models --lib -- cluster_parameters::
    cargo llvm-cov --no-report --package nervix-plexus --lib -- cluster_parameters::
    cargo llvm-cov report --package nervix-crypto-policy --package nervix-tls --package nervix-crypto --package nervix-models --package nervix-plexus --no-default-ignore-filename-regex --lcov --output-path lcov-workspace.info
    pwd -P > coverage-source-root.txt

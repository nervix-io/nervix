#!/usr/bin/env python3
"""Reject clock APIs and imports that cross their owning architecture boundary."""

import re
from pathlib import Path

from scripts.rust_source import RustFile, _end_of_block, blank


ROOT = Path(__file__).resolve().parents[1]

# The module that owns actual-UTC observation and physical deadlines for the data plane. It lives in
# the connector contract crate, which the server's runtime and every connector crate share. Every
# rule names it through this path, so relocating the module moves every rule that concerns it.
PHYSICAL_TIME_OWNER = Path("crates/connector/src/physical_time.rs")

# The constructor of the physical-deadline capability and the actual-UTC read. The owner is its own
# crate, so both are public API and Rust visibility cannot confine them to their declared owners;
# the rules below confine them in every product source instead.
PHYSICAL_DEADLINE_CONSTRUCTION = "PhysicalDeadlineCapability::operational"
ACTUAL_UTC_READ = "actual_utc_now"

# A read of the primitive boundary's selected wall clock, by its whole name. A conversion into the
# standard time type, such as `as_system_time()`, reads no clock.
SELECTED_WALL_TIME_READ = re.compile(r"(?<![A-Za-z0-9_])system_time\(\)")

# The data plane the physical-time rules govern: the server's runtime, the branch lifetimes
# its tasks own, the checkpoint replication its replicated states own, the connector contract crate,
# and every integration crate under `crates/connectors`.
PHYSICAL_TIME_ROOTS = (
    "src/runtime",
    "crates/branches/src",
    "crates/checkpoint-replication/src",
    "crates/connector/src",
    "crates/connectors/*/src",
)


def physical_time_sources() -> list[Path]:
    """Return every Rust source under the roots the physical-time rules govern."""

    sources: list[Path] = []
    for pattern in PHYSICAL_TIME_ROOTS:
        for source_root in sorted(ROOT.glob(pattern)):
            sources.extend(sorted(source_root.rglob("*.rs")))
    return sources


def product_sources() -> list[Path]:
    """Return every product Rust source in the workspace, without tests, benchmarks or harnesses."""

    excluded_components = {"benches", "benchmark", "test-environment", "tests"}
    sources: list[Path] = []
    for source_root in (ROOT / "src", ROOT / "crates"):
        for path in sorted(source_root.rglob("*.rs")):
            relative = path.relative_to(ROOT)
            if excluded_components.intersection(relative.parts):
                continue
            if (path.name == "tests.rs" or path.name.startswith("test_")
                    or path.name.endswith("_tests.rs")):
                continue
            sources.append(path)
    return sources


def product_source(path: Path) -> str:
    source = path.read_text(encoding="utf-8")
    file = RustFile(str(path), source)
    modules = re.compile(
        r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*"
        r"(?:#\s*\[[^\]]*\]\s*)*"
        r"(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+[A-Za-z_][A-Za-z0-9_]*\s*\{"
    )
    spans = [(match.start(), _end_of_block(file.code, match.end() - 1))
             for match in modules.finditer(file.code)]
    return blank(source, spans)


def reject(
    violations: list[str], path: Path, source: str, needle: str | re.Pattern[str], reason: str
) -> None:
    def names_it(text: str) -> bool:
        if isinstance(needle, str):
            return needle in text
        return needle.search(text) is not None

    if not names_it(source):
        return
    relative = path.relative_to(ROOT)
    for line_number, line in enumerate(source.splitlines(), start=1):
        if names_it(line):
            violations.append(f"{relative}:{line_number}: {reason}: {line.strip()}")


def main() -> int:
    violations: list[str] = []

    wall_time_owners = {
        ROOT / "crates/primitives/src/time.rs",
        ROOT / "crates/models/src/timestamp.rs",
        ROOT / "src/application/domain_clock.rs",
        ROOT / "src/application/licensing/clock.rs",
        ROOT / "src/cluster.rs",
        # A joining node bounds its clock's skew to each peer it handshakes with.
        ROOT / "src/cluster/prerequisites.rs",
        ROOT / "src/metrics.rs",
        ROOT / PHYSICAL_TIME_OWNER,
        ROOT / "src/runtime_schema/syslog.rs",
        ROOT / "crates/web-console/src/clock_display.rs",
        # A diagnostic process's deadlock evidence: when the detector reported a cycle and when the
        # run started, operational times an operator correlates with the process's logs.
        ROOT / "crates/primitives/src/deadlock/detector.rs",
        ROOT / "crates/deadlock/src/run.rs",
    }
    wall_time_needles = (
        "Timestamp::now(",
        "Utc::now(",
        "SystemTime::now(",
        "OffsetDateTime::now_utc(",
        "Local::now(",
    )
    selected_wall_time_owners = wall_time_owners | {
        ROOT / "crates/interconnect/src/authentication.rs",
        # Simulated public listeners date HTTP responses with the simulated host clock.
        ROOT / "src/application/listener_io.rs",
    }
    uuid_wall_clock_owners = {
        ROOT / "crates/primitives/src/time.rs",
        ROOT / "crates/web-console/src/main.rs",
    }
    for path in product_sources():
        source = product_source(path)
        if path not in wall_time_owners:
            for needle in wall_time_needles:
                reject(
                    violations,
                    path,
                    source,
                    needle,
                    "direct actual-UTC reads are limited to declared operational and external owners",
                )
        if path not in selected_wall_time_owners:
            reject(
                violations,
                path,
                source,
                SELECTED_WALL_TIME_READ,
                "selected wall time is limited to the declared UTC owners",
            )
        if path not in uuid_wall_clock_owners:
            reject(
                violations,
                path,
                source,
                "Uuid::now_v7",
                "native time-ordered UUIDs use the primitive boundary's selected clock",
            )

    engine_sources = [
        *sorted((ROOT / "crates/nervix-vm/src").rglob("*.rs")),
        *sorted((ROOT / "crates/nervix-roto/src").rglob("*.rs")),
        *sorted((ROOT / "crates/nervix-wasm/src").rglob("*.rs")),
    ]
    for path in engine_sources:
        source = path.read_text(encoding="utf-8")
        for needle in ("Timestamp::now(", "Utc::now(", "SystemTime::now("):
            reject(
                violations,
                path,
                source,
                needle,
                "an engine must receive logical time from its caller",
            )

    runtime_root = ROOT / "src/runtime"
    actual_utc_owner = ROOT / PHYSICAL_TIME_OWNER
    actual_utc_consumers = {
        # Google states when a token ends in actual UTC. The sign-in reads the time an answer
        # arrived and whether a token is due for renewal, and its tests script such answers.
        ROOT / "crates/connectors/bigquery/src/sign_in/exchange.rs",
        ROOT / "crates/connectors/bigquery/src/sign_in/renewal.rs",
        ROOT / "crates/connectors/bigquery/src/sign_in/scripted.rs",
        ROOT / "crates/connectors/bigquery/src/transport.rs",
        ROOT / "crates/connectors/elasticsearch/src/client.rs",
        ROOT / "crates/connectors/http/src/request/mod.rs",
        ROOT / "crates/connectors/http/src/request/emitter.rs",
        ROOT / "crates/connectors/iceberg/src/table/mod.rs",
        ROOT / "crates/connectors/otel/src/otlp/mod.rs",
        ROOT / "crates/connectors/prometheus/src/query/mod.rs",
        ROOT / "crates/connectors/sentry/src/event/mod.rs",
        ROOT / "crates/connectors/snowflake/src/sql_api/service.rs",
        runtime_root / "client_ingestor.rs",
        runtime_root / "domain_clock.rs",
        runtime_root / "emitter_task.rs",
        runtime_root / "endpoint.rs",
        runtime_root / "ingestors/kafka.rs",
        runtime_root / "ingestors/connector.rs",
        runtime_root / "ingestors/connector_arriving.rs",
        runtime_root / "ingestors/connector_rate_limit.rs",
        runtime_root / "ingestors/syslog.rs",
        runtime_root / "ingestors/websockets.rs",
    }
    physical_capability_owners = {
        runtime_root / "branch_buffering.rs",
        runtime_root / "domain_clock.rs",
        runtime_root / "emitter_branch_retention.rs",
        runtime_root / "emitter_retry.rs",
        runtime_root / "internal_batch.rs",
        actual_utc_owner,
    }
    ownership_contract_sources = {
        ROOT / "crates/models/src/domain_clock.rs",
        ROOT / "crates/models/src/statement.rs",
        ROOT / "crates/nervix-roto/src/lib.rs",
        ROOT / "crates/nervix-vm/src/runtime.rs",
        ROOT / "crates/nervix-wasm/src/lib.rs",
        ROOT / "crates/plexus/src/domain/mod.rs",
        ROOT / "crates/plexus/src/generator/mod.rs",
        ROOT / "crates/plexus/src/ingestor/mod.rs",
        ROOT / "crates/plexus/src/parser_support.rs",
        ROOT / "crates/plexus/src/statement.rs",
        ROOT / "src/application/domain_clock.rs",
        ROOT / "src/application/licensing/clock.rs",
        ROOT / "src/runtime/domain_clock.rs",
        ROOT / "src/runtime/ingestion_time.rs",
        ROOT / "src/runtime/ingestor_quiesce.rs",
        actual_utc_owner,
        ROOT / "src/runtime/relay_interaction.rs",
        ROOT / "src/runtime_schema/syslog.rs",
        ROOT / "crates/web-console/src/clock_display.rs",
        *actual_utc_consumers,
    }
    for path in sorted(ownership_contract_sources):
        header = "\n".join(path.read_text(encoding="utf-8").splitlines()[:20])
        required_parts = ("//!", "Layer:", "- **Owns.**", "- **Depends on.**", "- **Must not know.**")
        if not header.startswith("//!") or any(part not in header for part in required_parts):
            relative = path.relative_to(ROOT)
            violations.append(f"{relative}: missing the required layer ownership contract")

    for path in physical_time_sources():
        source = product_source(path)
        if path != actual_utc_owner:
            for needle in ("Timestamp::now(", "Utc::now(", "SystemTime::now("):
                reject(
                    violations,
                    path,
                    source,
                    needle,
                    f"actual UTC is owned by {PHYSICAL_TIME_OWNER.as_posix()}",
                )
        reject(
            violations,
            path,
            source,
            "current_timestamp(",
            "data-plane code must name the actual-UTC boundary or use a bound logical clock",
        )

    # The owner's UTC read and capability constructor are public API of its crate, so these two rules
    # cover every product source, together with the data-plane test files they always covered.
    for path in sorted({*product_sources(), *physical_time_sources()}):
        source = product_source(path)
        if path not in actual_utc_consumers and path != actual_utc_owner:
            reject(
                violations,
                path,
                source,
                ACTUAL_UTC_READ,
                "actual UTC may enter only a declared projection or external-observation owner",
            )
        if path not in physical_capability_owners:
            reject(
                violations,
                path,
                source,
                PHYSICAL_DEADLINE_CONSTRUCTION,
                "physical deadline construction is limited to declared operational owners",
            )

    vm_runtime = ROOT / "crates/nervix-vm/src/runtime.rs"
    vm_source = product_source(vm_runtime)
    for needle in ("fn inject(", "fn inject_with_errors("):
        reject(
            violations,
            vm_runtime,
            vm_source,
            needle,
            "function injection requires an explicit execution context",
        )

    wasm_host = ROOT / "crates/nervix-wasm/src/lib.rs"
    wasm_source = product_source(wasm_host)
    for needle in (
        "pub trait DomainClock",
        "pub struct FixedDomainClock",
        "pub async fn init(",
        "pub async fn current_domain_time(",
        "pub async fn process_batch(",
        "pub async fn process_envelope(",
        "pub async fn on_timeout(",
        "pub async fn flush(",
        "pub async fn save_state(",
        "pub async fn load_state(",
        "pub async fn reset_state(",
    ):
        reject(
            violations,
            wasm_host,
            wasm_source,
            needle,
            "every public WASM guest call requires WasmExecutionContext",
        )

    wasm_guest_operations = (
        "instantiate_branch",
        "instantiate_branch_with_emitter",
        "instantiate_branch_inner",
        "init",
        "init_in_context",
        "current_domain_time",
        "current_domain_time_in_context",
        "process_batch_in_context",
        "process_envelope",
        "process_envelope_in_context",
        "on_timeout",
        "on_timeout_in_context",
        "flush",
        "flush_in_context",
        "save_state",
        "save_state_in_context",
        "load_state",
        "load_state_in_context",
        "reset_state",
        "reset_state_in_context",
    )
    for operation in wasm_guest_operations:
        signature = re.compile(
            rf"(?:pub\s+)?async\s+fn\s+{operation}\s*\((.*?)\)\s*->",
            re.DOTALL,
        )
        for match in signature.finditer(wasm_source):
            if "WasmExecutionContext" in match.group(1):
                continue
            line_number = wasm_source.count("\n", 0, match.start()) + 1
            violations.append(
                f"{wasm_host.relative_to(ROOT)}:{line_number}: "
                f"WASM guest operation '{operation}' requires no explicit execution context"
            )

    if violations:
        print("clock architecture boundary violations:")
        for violation in violations:
            print(f"  {violation}")
        return 1
    print("clock architecture boundaries are valid")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

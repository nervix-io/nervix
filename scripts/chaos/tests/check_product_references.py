#!/usr/bin/env python3
"""Verify that chaos scripts and compose overlays only reference product metrics, memory classes,
Data kinds, and NERVIX_* environment variables that still exist in the product source.

Exits 0 when every reference resolves to a current declaration, and 1 with a list of stale or
unknown references otherwise.
"""

from __future__ import annotations

import pathlib
import re
import sys

# Environment variable names used only by the chaos harness, placeholders, or negative self-tests.
ALLOWED_HARNESS_ENVS = {
    "NERVIX_IMAGE",
    "NERVIX_LOCAL_BUILD",
    "NERVIX_NAME",
    "NERVIX_HEARTBEAT",
}

# Non-metric identifiers under scripts/chaos/ that start with `nervix_`.
ALLOWED_NON_METRIC_IDENTIFIERS = {
    "nervix_client",
    "nervix_server",
    # Flattened JSON key produced by restore_samples_json for nervix_data_extra_used_bytes{extra="quiesce"}.
    "nervix_data_extra_used_bytes_quiesce",
    "nervix_image_id",
    "nervix_interconnect",
}

# Synthetic metric names used only inside unit self-tests to check helper behavior.
ALLOWED_TEST_ONLY_METRICS = {
    "nervix_build_info",
    "nervix_database_bytes",
    "nervix_missing_total",
    # Truncated sample line in restore-self-test.sh.
    "nervix_restore_stag",
}


def collect_product_envs(repo_root: pathlib.Path) -> set[str]:
    envs: set[str] = set()
    for base in ("src", "crates"):
        for path in (repo_root / base).rglob("*.rs"):
            text = path.read_text(encoding="utf-8", errors="ignore")
            envs.update(re.findall(r'"(NERVIX_[A-Z0-9_]+)"', text))
    return envs


def collect_product_metrics(repo_root: pathlib.Path) -> set[str]:
    metrics: set[str] = set()
    metrics_rs = repo_root / "src/metrics.rs"
    if metrics_rs.is_file():
        text = metrics_rs.read_text(encoding="utf-8", errors="ignore")
        for value in re.findall(r'const\s+[A-Z0-9_]+:\s*&str\s*=\s*"([a-z0-9_]+)";', text):
            metrics.add(f"nervix_{value}")
            metrics.add(f"nervix_jemalloc_{value}")
        metrics.update(re.findall(r'"(nervix_[a-z0-9_]+)"', text))
    for base in ("src/metrics", "src", "crates"):
        root = repo_root / base
        if not root.is_dir():
            continue
        for path in root.rglob("*.rs"):
            text = path.read_text(encoding="utf-8", errors="ignore")
            metrics.update(re.findall(r'"(nervix_[a-z0-9_]+)"', text))
    # Prometheus histograms and summaries expose _bucket, _sum, and _count series.
    expanded = set(metrics)
    for name in metrics:
        expanded.add(f"{name}_bucket")
        expanded.add(f"{name}_sum")
        expanded.add(f"{name}_count")
    return expanded


def collect_enum_as_str_values(path: pathlib.Path, enum_name: str) -> set[str]:
    text = path.read_text(encoding="utf-8")
    pattern = rf"impl\s+{re.escape(enum_name)}\s*\{{.*?fn\s+as_str\b.*?\n\s*\}}"
    match = re.search(pattern, text, re.S)
    if match is None:
        raise RuntimeError(f"could not locate {enum_name}::as_str in {path}")
    return set(re.findall(r'=>\s*"([a-z0-9_]+)"', match.group(0)))


def check_text(
    rel_path: str,
    text: str,
    product_envs: set[str],
    product_metrics: set[str],
    memory_classes: set[str],
    data_kinds: set[str],
) -> list[str]:
    errors: list[str] = []
    is_test = "/tests/" in f"/{rel_path}"
    for lineno, line in enumerate(text.splitlines(), 1):
        # 1. NERVIX_* environment variables (ignore prefix-only tokens ending in `_`).
        for env_name in sorted(set(re.findall(r"\b(NERVIX_[A-Z0-9_]+)\b", line))):
            if env_name.endswith("_") or env_name in ALLOWED_HARNESS_ENVS:
                continue
            if env_name not in product_envs:
                errors.append(
                    f"{rel_path}:{lineno}: unknown product env var {env_name}"
                )

        # 2. MemoryClass labels on nervix_execution_memory_* references.
        if "nervix_execution_memory_" in line:
            for cls_match in re.finditer(r'class="([^"]+)"', line):
                for cls in cls_match.group(1).strip("()").split("|"):
                    if cls not in memory_classes:
                        errors.append(
                            f"{rel_path}:{lineno}: unknown MemoryClass label class=\"{cls}\""
                        )

        # 3. DataKind labels on nervix_data_* references.
        if "nervix_data_" in line:
            for kind_match in re.finditer(r'kind="([^"]+)"', line):
                for kind in kind_match.group(1).strip("()").split("|"):
                    if kind not in data_kinds:
                        errors.append(
                            f"{rel_path}:{lineno}: unknown DataKind label kind=\"{kind}\""
                        )

        # 4. Full nervix_* metric names (skip comments and prefix-only tokens ending in `_`).
        stripped = line.lstrip()
        if stripped.startswith("#"):
            continue
        for metric in sorted(set(re.findall(r"\b(nervix_[a-z0-9_]+)\b", line))):
            if metric.endswith("_") or metric in ALLOWED_NON_METRIC_IDENTIFIERS:
                continue
            if is_test and metric in ALLOWED_TEST_ONLY_METRICS:
                continue
            if metric not in product_metrics:
                errors.append(
                    f"{rel_path}:{lineno}: unknown product metric {metric}"
                )

    return errors


def check_repo(repo_root: pathlib.Path) -> list[str]:
    product_envs = collect_product_envs(repo_root)
    product_metrics = collect_product_metrics(repo_root)
    memory_classes = collect_enum_as_str_values(
        repo_root / "crates/execution/src/limits.rs", "MemoryClass"
    )
    data_kinds = collect_enum_as_str_values(
        repo_root / "crates/execution/src/data.rs", "DataKind"
    )
    errors: list[str] = []
    chaos_root = repo_root / "scripts/chaos"
    for path in sorted(chaos_root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(repo_root).as_posix()
        if "fixtures/wasm/" in rel or rel.endswith(
            ("check_product_references.py", "test_product_references.py")
        ):
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        errors.extend(
            check_text(
                rel,
                text,
                product_envs,
                product_metrics,
                memory_classes,
                data_kinds,
            )
        )
    return errors


def main() -> int:
    repo_root = pathlib.Path(__file__).resolve().parents[3]
    errors = check_repo(repo_root)
    if errors:
        print("chaos product reference check failed:", file=sys.stderr)
        for err in errors:
            print(f"  {err}", file=sys.stderr)
        return 1
    print("chaos product reference check passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

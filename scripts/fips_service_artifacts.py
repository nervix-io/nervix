"""Reconcile the build, ELF and runtime records for one FIPS image."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath

from scripts.fips_module import SHA256, Fields, Module

SHIPPED_EXECUTABLES = frozenset(
    ("/usr/local/bin/nervix-server", "/usr/local/bin/nervix-cli", "/usr/local/bin/nervix-plexus-format")
)
SERVER_BUNDLE = "/usr/local/bin/nervix-server.bundle/"
CLI = "/usr/local/bin/nervix-cli"
ONNX_RUNTIME = "/usr/local/lib/libonnxruntime.so"
ONNX_CUDA_PROVIDER = "/usr/local/lib/libonnxruntime_providers_cuda.so"
CARGO_PACKAGE = re.compile(r"[a-zA-Z0-9_-]+ [^\s]+")


@dataclass(frozen=True)
class NativeObject:
    digest: str
    kind: str
    links: tuple[str, ...]
    backends: tuple[str, ...]


@dataclass(frozen=True)
class RuntimeLoads:
    executables: frozenset[str]
    objects: frozenset[str]


def _path(fields: Fields, key: str) -> str | None:
    text = fields.text(key)
    if text is None:
        return None
    path = PurePosixPath(text)
    if path.anchor != "/" or ".." in path.parts or str(path) != text or len(path.parts) < 2:
        fields.fail(f"{fields.where}: {text!r} is not a canonical path in the image")
        return None
    return text


def evidence_file(fields: Fields, files: set[str]) -> None:
    locator = fields.text("evidence")
    if locator is None:
        return
    filename, _, _ = locator.partition("#")
    path = PurePosixPath(filename)
    if path.is_absolute() or ".." in path.parts or not path.parts or str(path) != filename:
        fields.fail(f"{fields.where}: {locator!r} must name a file in the evidence directory")
        return
    files.add(filename)


def _cargo_packages(fields: Fields, required: set[str], module: Module, files: set[str]) -> set[str]:
    seen: set[str] = set()
    selected = f"{module.crate} {module.crate_version}"
    for binary in fields.tables("executable", "Cargo executable"):
        path = _path(binary, "path")
        packages = binary.texts("packages", empty=False)
        binary.texts("features")
        evidence_file(binary, files)
        binary.finish()
        if path is None:
            continue
        if path in seen:
            binary.fail(f"{path}: duplicate build graph")
        seen.add(path)
        for package in packages:
            if not CARGO_PACKAGE.fullmatch(package):
                binary.fail(f"{path}: Cargo package {package!r} must use the 'name version' form")
        backends = {value for value in packages if value.split(" ", 1)[0] in ("aws-lc-sys", "aws-lc-fips-sys")}
        if (backends or path in required) and backends != {selected}:
            binary.fail(f"{path}: the build graph does not select exactly {selected}: {sorted(backends)}")
    fields.finish()
    return seen


def _native_objects(fields: Fields, files: set[str]) -> dict[str, NativeObject]:
    objects: dict[str, NativeObject] = {}
    for elf in fields.tables("object", "native object"):
        path = _path(elf, "path")
        digest = elf.text("sha256", SHA256, "a sha256 file hash")
        kind = elf.choice("kind", ("rust-executable", "native-executable", "library"))
        links = elf.texts("links")
        backends = elf.texts("security_backends")
        evidence_file(elf, files)
        elf.finish()
        if path is None or digest is None or kind is None:
            continue
        if path in objects:
            elf.fail(f"{path}: duplicate native object")
        objects[path] = NativeObject(digest, kind, links, backends)
    for path, elf in objects.items():
        for linked in sorted(set(elf.links) - objects.keys()):
            fields.fail(f"{path}: linked dependency {linked} has no native evidence")
    fields.finish()
    return objects


def _loaded_objects(fields: Fields, objects: Mapping[str, NativeObject], files: set[str]) -> RuntimeLoads:
    observed_executables: set[str] = set()
    observed_objects: set[str] = set()
    runs: set[tuple[str, str]] = set()
    for run in fields.tables("run", "runtime load run"):
        executable = _path(run, "executable")
        configuration = run.text("configuration")
        evidence_file(run, files)
        if executable is not None and configuration is not None:
            identity = (executable, configuration)
            if identity in runs:
                run.fail(f"{executable}: duplicate runtime record for {configuration}")
            runs.add(identity)
            observed_executables.add(executable)
        loaded: set[str] = set()
        for entry in run.tables("object", "loaded object"):
            path = _path(entry, "path")
            digest = entry.text("sha256", SHA256, "a sha256 file hash")
            entry.finish()
            if path is None or digest is None:
                continue
            if path in loaded:
                entry.fail(f"{path}: duplicate object in the runtime record")
            loaded.add(path)
            observed_objects.add(path)
            native = objects.get(path)
            if native is None:
                entry.fail(f"{path}: loaded object has no native evidence")
            elif digest != native.digest:
                entry.fail(f"{path}: loaded bytes differ from the native evidence")
        for path in sorted(loaded & objects.keys()):
            for dependency in sorted(set(objects[path].links) - loaded):
                run.fail(f"{path}: runtime evidence is missing linked dependency {dependency}")
        if executable is not None and executable not in loaded:
            run.fail(f"{executable}: the runtime record did not observe this executable")
        run.finish()
    fields.finish()
    return RuntimeLoads(frozenset(observed_executables), frozenset(observed_objects))


def _check_backends(
    review: Fields, objects: Mapping[str, NativeObject], outcomes: Mapping[str, str], module: Module,
    files: set[str],
) -> None:
    observed = {backend for elf in objects.values() for backend in elf.backends}
    reviewed: set[str] = set()
    approved_operations: set[str] = set()
    for backend in review.tables("backend", "reviewed native backend", required=False):
        name = backend.text("name")
        operations = backend.texts("operations", empty=False)
        evidence_file(backend, files)
        backend.finish()
        if name is None:
            continue
        if name in reviewed:
            backend.fail(f"{name}: duplicate native backend review")
        reviewed.add(name)
        for operation in operations:
            if operation not in outcomes:
                backend.fail(f"{name}: {operation} does not name an inventoried operation")
            elif outcomes[operation] == "approved":
                if name != f"{module.crate} {module.crate_version}":
                    backend.fail(f"{name}: an approved operation must use the selected AWS-LC module")
                else:
                    approved_operations.add(operation)
    for name in sorted(observed - reviewed):
        review.fail(f"{name}: unaccounted native security backend")
    for name in sorted(reviewed - observed):
        review.fail(f"{name}: reviewed native backend was absent from the artifact evidence")
    expected = {operation for operation, outcome in outcomes.items() if outcome == "approved"}
    for operation in sorted(expected - approved_operations):
        review.fail(f"{operation}: the review does not trace the approved operation to the selected AWS-LC module")


def check_artifacts(
    cargo: Fields, native: Fields, loads: Fields, review: Fields, module: Module,
    module_executables: set[str], outcomes: Mapping[str, str], *, requires_cuda: bool,
) -> set[str]:
    """Check each packaged executable and payload, its graph, and the objects it linked or loaded."""

    files: set[str] = set()
    cargo_paths = _cargo_packages(cargo, module_executables, module, files)
    objects = _native_objects(native, files)
    observations = _loaded_objects(loads, objects, files)
    payloads = {path for path in objects if path.startswith(SERVER_BUNDLE)}
    if not payloads:
        native.fail("no packaged server payload was inspected")
    for path in sorted((payloads | {CLI}) - module_executables):
        native.fail(f"{path}: no approved-module evidence for a security executable")
    selected_backend = f"{module.crate} {module.crate_version}"
    for path in sorted(module_executables & objects.keys()):
        if selected_backend not in objects[path].backends:
            native.fail(f"{path}: no native evidence for {selected_backend}")
    if not any(path == ONNX_RUNTIME or path.startswith(ONNX_RUNTIME + ".") for path in observations.objects):
        loads.fail("no runtime observation of the packaged ONNX Runtime library")
    if requires_cuda and ONNX_CUDA_PROVIDER not in observations.objects:
        loads.fail("no runtime observation of the packaged CUDA execution provider")
    rust_paths = {path for path, elf in objects.items() if elf.kind == "rust-executable"}
    native_paths = {path for path, elf in objects.items() if elf.kind == "native-executable"}
    required_cargo = SHIPPED_EXECUTABLES | payloads | rust_paths
    packaged = required_cargo | module_executables | cargo_paths | native_paths | observations.executables
    for missing in sorted(required_cargo - cargo_paths):
        cargo.fail(f"{missing}: no Cargo build graph")
    for missing in sorted(packaged - objects.keys()):
        native.fail(f"{missing}: no ELF linkage evidence")
    for path in sorted((packaged & objects.keys()) - rust_paths - native_paths):
        native.fail(f"{path}: an executable was recorded as a shared library")
    for missing in sorted(packaged - observations.executables):
        loads.fail(f"{missing}: no runtime load evidence")
    _check_backends(review, objects, outcomes, module, files)
    return files

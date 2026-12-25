#!/usr/bin/env python3

"""Carry one build of the scenario suite to the shards that run it.

CI runs the scenario suite in shards. One job builds the instrumented scenario executable and
everything a run of it reads, and `pack` writes them into one archive. Each shard job checks out the
same revision, restores the archive with `unpack`, and runs its share of the suite through the
`--shard INDEX/COUNT` option of the scenario executable, which divides the scenario runs between
the shards. `matrix` writes the shard indices of a workflow matrix from the number of shards, so
the number is the only thing a workflow changes to run more or fewer shards.

The archive holds these files, under their paths below the checkout:

- every executable the build left in `target/llvm-cov-target/debug` that `cargo llvm-cov report`
  reads as an object: a file with an execute bit, outside the incremental and fingerprint
  directories, the output of a build script's run and the build scripts themselves, whose name
  without its extensions names a workspace package or target, found and matched as cargo-llvm-cov
  0.9 finds and matches it in Cargo's build layout. Those are the scenario executable,
  wherever its build unit lies, the CLI, the paced simulation driver, the native Python extension,
  the C ABI for conformance clients, the deadlock report tool and the formatter, so a shard's
  report reads the objects the build's own report would read. Each is stored without its DWARF
  debug information, most of a test executable's bytes: `objcopy --strip-debug` keeps the symbol
  table and the coverage mapping, so a shard's report is the one the build's objects give, a panic
  still names its location and a backtrace its functions, but a backtrace names no source line and
  a debugger finds no variable. The copies are stripped beside the build, whose own objects keep
  their debug information;
- the fingerprint of each build unit that holds one of those objects: cargo-llvm-cov searches a
  unit's output only beside its fingerprint, so a restored object is read as the build's is;
- the Playwright driver that the scenario build places in `target/llvm-cov-target/playwright-driver`,
  whose path the scenario executable holds. A scenario executable that names a driver
  the build did not leave fails the pack, rather than leaving a shard to whatever driver it finds;
- the ONNX fixtures and the ONNX Runtime package the ONNX scenarios load, and the WASM guests the
  WASM processor scenarios upload;
- the native Python driver wheel under `target/paced-simulation/wheels`, installed by the
  unpack recipe into a fresh CPython 3.12 environment before scenarios start;
- `target/scenario-suite/manifest.json`, which names the revision and the checkout the build ran in,
  and every file with its size.

Executables hold absolute paths below the checkout they were built in, such as the tools a
scenario starts and the Playwright driver, so a shard must run in a checkout at the same path. A
shard on another provider bind-mounts its checkout at the path the build publishes.
`unpack` refuses an archive of another revision or of another checkout path, checks that every file
the manifest names was restored at its size, and refuses an executable or library whose shared
libraries this runner lacks, before any scenario starts.

A shard compiles nothing. It runs the scenario executable directly rather than through Cargo, which
would compare the restored files with sources whose modification times the checkout set and
rebuild them. `executable` prints the path of the scenario executable among the manifest's files.

`write_archive` and `restore_archive` serve any archive of a build, and
`scripts/unit_test_archive.py` carries the workspace's unit tests with them.
"""

from __future__ import annotations

import argparse
import json
import mmap
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Collection, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

if __package__:
    from . import build_parallelism
else:
    import build_parallelism

ROOT = Path(__file__).resolve().parent.parent
COVERAGE_DEBUG = Path("target/llvm-cov-target/debug")
MANIFEST = Path("target/scenario-suite/manifest.json")
# The directories cargo-llvm-cov does not search for objects: Cargo's incremental compilation and
# fingerprints.
SKIPPED_DIRECTORIES = frozenset({"incremental", ".fingerprint", "fingerprint"})
# Cargo keeps each build unit's results in `build/<package>/<hash>` below the profile directory: its
# fingerprint, and its output in `out`. A unit that ran a build script also holds `run`, and its
# `out` is the script's output, which holds no workspace object; cargo-llvm-cov searches no `out` of
# a unit that ran a build script or keeps no fingerprint, nor any build script.
BUILD_DIRECTORY = "build"
UNIT_OUTPUT = "out"
UNIT_FINGERPRINT = "fingerprint"
BUILD_SCRIPT_RUN = "run"
BUILD_SCRIPT_STEMS = frozenset({"build-script-build", "build_script_build"})
BUILD_SCRIPT_PREFIX = "build_script_build-"
# Files with these extensions are never objects, whatever their mode.
NON_OBJECT_EXTENSIONS = frozenset({".d", ".rlib", ".rmeta"})
# The coverage recipe directs playwright-rs to assemble its driver below the coverage target
# directory. The scenario executable holds the driver directory's path from compile time.
PLAYWRIGHT_DRIVER_ROOT = COVERAGE_DEBUG.parent / "playwright-driver"
PYTHON_WHEELS = Path("target/paced-simulation/wheels")
ONNX_FIXTURES = Path("tests/fixtures/onnx")
WASM_GUESTS = (
    Path("examples/wasm-processors/rust-guest/target/wasm32-unknown-unknown/release/nervix_wasm_processor_rust_guest.wasm"),
    Path("examples/wasm-processors/go-guest/nervix_wasm_processor_go_guest.wasm"),
)
# The executable the `scenarios` test target builds into, named for its target and hash.
SCENARIO_EXECUTABLE = re.compile(r"^scenarios-[0-9a-f]+$")
# The shard counts a workflow matrix may hold; GitHub runs at most 256 jobs of one matrix.
MAXIMUM_SHARDS = 256
COMPRESSION = ("zstd", "-3")
# Each level-3 worker holds its own compression buffers as well as an input block.
COMPRESSION_MEMORY_PER_CPU = 64 * 1024**2
ELF_MAGIC = b"\x7fELF"
# What an archive's objects are stored without: their DWARF debug information. The symbol table and
# every other section stay, the coverage mapping `cargo llvm-cov report` reads among them.
STRIP = ("objcopy", "--strip-debug")
# The stripped copies wait below their paths in the checkout. An objcopy holds about the copy it
# writes in memory: 0.74 GiB for a 2.9 GiB server test executable, rounded up to a whole GiB.
STRIPPED = Path("target/archive-stripped")
STRIPPING_MEMORY_PER_CPU = 1024**3


class ShardError(Exception):
    """A pack, unpack or matrix request that cannot be carried out, with the reason."""


@dataclass(frozen=True)
class SuiteFile:
    """One file of the archive: its path below the checkout and its size."""

    path: str
    size: int

    def to_json(self) -> dict[str, object]:
        return {"path": self.path, "size": self.size}

    @staticmethod
    def from_json(entry: object) -> SuiteFile:
        if not isinstance(entry, dict):
            raise ShardError(f"a manifest file entry must be an object, not {entry!r}")
        path = entry.get("path")
        size = entry.get("size")
        if not isinstance(path, str) or not isinstance(size, int) or isinstance(size, bool):
            raise ShardError(f"a manifest file entry needs a path and a size: {entry!r}")
        return SuiteFile(path, size)


@dataclass(frozen=True)
class Manifest:
    """What an archive holds and where it was built."""

    revision: str
    root: str
    files: tuple[SuiteFile, ...]

    def to_json(self) -> dict[str, object]:
        return {
            "revision": self.revision,
            "root": self.root,
            "files": [file.to_json() for file in self.files],
        }

    @staticmethod
    def read(path: Path) -> Manifest:
        try:
            document = json.loads(path.read_text())
        except FileNotFoundError as error:
            raise ShardError(f"{path} is missing; restore its archive first") from error
        except json.JSONDecodeError as error:
            raise ShardError(f"{path} is not JSON: {error}") from error
        if not isinstance(document, dict):
            raise ShardError(f"{path} must hold a JSON object")
        revision = document.get("revision")
        root = document.get("root")
        files = document.get("files")
        if not isinstance(revision, str) or not isinstance(root, str):
            raise ShardError(f"{path} must name its revision and its root")
        if not isinstance(files, list):
            raise ShardError(f"{path} must list its files")
        return Manifest(revision, root, tuple(SuiteFile.from_json(entry) for entry in files))

    def total_size(self) -> int:
        total = 0
        for file in self.files:
            total += file.size
        return total


def matrix(count: int) -> list[int]:
    """The shard indices, counted from one, of a matrix of `count` shards."""
    if count < 1 or count > MAXIMUM_SHARDS:
        raise ShardError(f"a scenario run has from 1 to {MAXIMUM_SHARDS} shards, not {count}")
    return list(range(1, count + 1))


def workspace_targets(root: Path) -> set[str]:
    """The names of every workspace package and target, as `cargo metadata` lists them."""
    completed = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1"],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    metadata = json.loads(completed.stdout)
    names: set[str] = set()
    for package in metadata["packages"]:
        names.add(package["name"])
        for target in package["targets"]:
            names.add(target["name"])
    return names


def object_pattern(names: set[str]) -> re.Pattern[str]:
    """Matches a file name without its extensions that names one of `names`, as cargo-llvm-cov's
    object filter does: an optional `lib` prefix, the name with `-` and `_` interchangeable, and an
    optional hash."""
    alternatives = []
    for name in sorted(names):
        parts = [re.escape(part) for part in name.split("-")]
        alternatives.append("(-|_)".join(parts))
    return re.compile(r"^(lib)?(" + "|".join(alternatives) + r")(-[0-9a-f]+)?$")


def full_stem(name: str) -> str:
    """A file name without any of its extensions: `libnervix_client_ffi.so` is
    `libnervix_client_ffi`."""
    stem = name
    while True:
        shorter = Path(stem).stem
        if shorter == stem:
            return stem
        stem = shorter


def is_object(path: Path, pattern: re.Pattern[str]) -> bool:
    """Whether cargo-llvm-cov reads `path` as an object: a regular file with an execute bit, not a
    dependency, library metadata or lock file, whose full stem matches `pattern`."""
    if path.suffix in NON_OBJECT_EXTENSIONS:
        return False
    try:
        mode = path.stat().st_mode
    except FileNotFoundError:
        return False
    if not path.is_file() or mode & 0o111 == 0:
        return False
    return pattern.match(full_stem(path.name)) is not None


def is_build_script(name: str) -> bool:
    """Whether cargo-llvm-cov reads the entry `name` of the build directory as a build script, by
    its name without its last extension."""
    stem = Path(name).stem
    if stem in BUILD_SCRIPT_STEMS:
        return True
    return stem.startswith(BUILD_SCRIPT_PREFIX)


def searches_build_entry(directory: Path, name: str) -> bool:
    """Whether cargo-llvm-cov searches the subdirectory `name` of `directory`, which lies in the
    build directory or is it."""
    if is_build_script(name):
        return False
    if name != UNIT_OUTPUT:
        return True
    if not (directory / UNIT_FINGERPRINT).exists():
        return False
    ran_build_script = (directory / BUILD_SCRIPT_RUN).exists()
    return not ran_build_script


def coverage_objects(root: Path, pattern: re.Pattern[str]) -> list[Path]:
    """Every object below the coverage build's debug directory, relative to `root`."""
    debug = root / COVERAGE_DEBUG
    if not debug.is_dir():
        raise ShardError(f"{debug} is missing; build the tests first")
    build = debug / BUILD_DIRECTORY
    objects = []
    for directory, subdirectories, files in os.walk(debug):
        current = Path(directory)
        in_build = current.is_relative_to(build)
        kept = []
        for subdirectory in subdirectories:
            if subdirectory in SKIPPED_DIRECTORIES:
                continue
            if in_build and not searches_build_entry(current, subdirectory):
                continue
            kept.append(subdirectory)
        subdirectories[:] = sorted(kept)
        for name in sorted(files):
            if in_build and is_build_script(name):
                continue
            path = current / name
            if is_object(path, pattern):
                objects.append(path.relative_to(root))
    return objects


def scenario_executable(objects: Sequence[Path]) -> Path:
    """The one scenario executable among `objects`, wherever Cargo left its build unit."""
    executables = []
    for path in objects:
        if SCENARIO_EXECUTABLE.match(path.name):
            executables.append(path)
    if len(executables) != 1:
        raise ShardError(
            f"the coverage build must leave exactly one scenario executable in {COVERAGE_DEBUG}, "
            f"not {[str(path) for path in executables]}"
        )
    return executables[0]


def unit_fingerprints(root: Path, objects: Sequence[Path]) -> list[Path]:
    """The fingerprint files of every build unit whose output holds one of `objects`, relative to
    `root`. cargo-llvm-cov searches a unit's output only beside its fingerprint, so an archive
    carries them for a restored object to be read as the build's is."""
    build = COVERAGE_DEBUG / BUILD_DIRECTORY
    units = set()
    for path in objects:
        if not path.is_relative_to(build):
            continue
        # `<package>/<hash>/out/...` below the build directory.
        parts = path.relative_to(build).parts
        if len(parts) < 4 or parts[2] != UNIT_OUTPUT:
            continue
        units.add(build / parts[0] / parts[1])
    fingerprints = []
    for unit in sorted(units):
        fingerprints.extend(files_below(root, unit / UNIT_FINGERPRINT))
    return fingerprints


def files_below(root: Path, directory: Path) -> list[Path]:
    """Every file below `directory`, relative to `root`, symbolic links included as links."""
    found = []
    for current, subdirectories, files in os.walk(root / directory):
        subdirectories.sort()
        for name in sorted(files):
            found.append((Path(current) / name).relative_to(root))
    return found


def playwright_drivers(root: Path, executable: Path) -> list[Path]:
    """The Playwright driver directories the scenario executable names, relative to `root`."""
    driver_root = root / PLAYWRIGHT_DRIVER_ROOT
    candidates = sorted(path for path in driver_root.glob("playwright-*") if path.is_dir())
    named = []
    with (root / executable).open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as image:
        for candidate in candidates:
            if image.find(os.fsencode(candidate)) != -1:
                named.append(candidate.relative_to(root))
        names_a_driver = image.find(os.fsencode(driver_root / "playwright-")) != -1
    if names_a_driver and not named:
        raise ShardError(
            f"{executable} names a Playwright driver below {PLAYWRIGHT_DRIVER_ROOT}, "
            f"and the build left none of {[str(path) for path in candidates]}"
        )
    return named


def runtime_inputs(root: Path, executable: Path) -> list[Path]:
    """The generated files a scenario run reads beside its executables."""
    inputs: list[Path] = []
    for driver in playwright_drivers(root, executable):
        inputs.extend(files_below(root, driver))
    inputs.extend(generated_inputs(root))
    wheels = sorted((root / PYTHON_WHEELS).glob("nervix_client-*.whl"))
    if len(wheels) != 1:
        raise ShardError(f"expected exactly one Python driver wheel in {PYTHON_WHEELS}, found {len(wheels)}")
    inputs.append(wheels[0].relative_to(root))
    return inputs


def generated_inputs(root: Path) -> list[Path]:
    """The generated files any test may read: the ONNX fixtures and runtime and the WASM guests."""
    inputs: list[Path] = []
    fixtures = sorted((root / ONNX_FIXTURES).glob("*.onnx"))
    if not fixtures:
        raise ShardError(f"{ONNX_FIXTURES} holds no ONNX fixture; run `just generate-test-onnx` first")
    for fixture in fixtures:
        inputs.append(fixture.relative_to(root))
    runtime = onnxruntime_package(root)
    inputs.extend(files_below(root, runtime))
    for guest in WASM_GUESTS:
        if not (root / guest).is_file():
            raise ShardError(f"{guest} is missing; run `just wasm-processor-guests` first")
        inputs.append(guest)
    return inputs


def onnxruntime_package(root: Path) -> Path:
    """The ONNX Runtime package directory whose library the scenarios load, relative to `root`."""
    completed = subprocess.run(
        ["bash", "scripts/download_onnxruntime.sh", "--print-path"],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    library = Path(completed.stdout.strip())
    if not library.is_file():
        raise ShardError(f"{library} is missing; run `just download-onnxruntime` first")
    # The library lies in the package's `lib` directory.
    package = library.parent.parent
    return package.relative_to(root)


def revision(root: Path) -> str:
    completed = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, check=True, capture_output=True, text=True)
    return completed.stdout.strip()


def strip_objects(root: Path, objects: Sequence[Path]) -> set[Path]:
    """Copy every ELF object at `objects` without its debug information to its path below
    STRIPPED, and return the paths copied. Paths that are one file, as Cargo links a binary from
    its build unit's output into the profile directory, stay one file among the copies."""
    if shutil.which(STRIP[0]) is None:
        raise ShardError(f"{STRIP[0]} is not installed")
    staging = root / STRIPPED
    shutil.rmtree(staging, ignore_errors=True)
    first_paths: dict[tuple[int, int], Path] = {}
    links: list[tuple[Path, Path]] = []
    for path in objects:
        source = root / path
        if source.is_symlink() or not is_elf(source):
            continue
        status = source.stat()
        identity = (status.st_dev, status.st_ino)
        if identity in first_paths:
            links.append((first_paths[identity], path))
        else:
            first_paths[identity] = path

    def strip(path: Path) -> None:
        copy = staging / path
        copy.parent.mkdir(parents=True, exist_ok=True)
        completed = subprocess.run([*STRIP, str(root / path), str(copy)], capture_output=True, text=True)
        if completed.returncode != 0:
            raise ShardError(f"stripping {path} failed: {completed.stderr.strip()}")
        shutil.copymode(root / path, copy)

    started = time.monotonic()
    if first_paths:
        sizing = build_parallelism.size_runner("strip test archive objects", memory_per_cpu=STRIPPING_MEMORY_PER_CPU)
        with ThreadPoolExecutor(max_workers=sizing.cpus) as pool:
            list(pool.map(strip, first_paths.values()))
    for first, path in links:
        copy = staging / path
        copy.parent.mkdir(parents=True, exist_ok=True)
        os.link(staging / first, copy)
    built = sum((root / path).stat().st_size for path in first_paths.values())
    kept = sum((staging / path).stat().st_size for path in first_paths.values())
    print(
        f"stripped the debug information of {len(first_paths)} objects, {built / 2**30:.2f} GiB, "
        f"to {kept / 2**30:.2f} GiB in {time.monotonic() - started:.1f}s",
        flush=True,
    )
    return {*first_paths.values(), *(path for _, path in links)}


def write_archive(
    root: Path, archive: Path, manifest_path: Path, paths: Sequence[Path], stripped: Collection[Path] = ()
) -> Manifest:
    """Write the files at `paths`, and a manifest of them at `manifest_path`, into one archive. The
    ELF objects among `stripped` are written without their debug information, from copies that tar
    stores under the objects' own paths, so the build keeps its objects whole."""
    if shutil.which(COMPRESSION[0]) is None:
        raise ShardError(f"{COMPRESSION[0]} is not installed")
    try:
        copies = strip_objects(root, list(stripped)) if stripped else set()
        return write_listed(root, archive, manifest_path, paths, copies)
    finally:
        shutil.rmtree(root / STRIPPED, ignore_errors=True)


def write_listed(root: Path, archive: Path, manifest_path: Path, paths: Sequence[Path], copies: set[Path]) -> Manifest:
    """Write the archive of `paths`, taking the stripped copy of each path among `copies`."""
    files = []
    sources = []
    for path in paths:
        if path in copies:
            source = STRIPPED / path
        else:
            source = path
        files.append(SuiteFile(path.as_posix(), (root / source).lstat().st_size))
        sources.append(source.as_posix())
    manifest = Manifest(revision(root), str(root.resolve()), tuple(files))
    written = root / manifest_path
    written.parent.mkdir(parents=True, exist_ok=True)
    written.write_text(json.dumps(manifest.to_json(), indent=1) + "\n")
    listing = "\0".join([*sources, manifest_path.as_posix()]) + "\0"
    archive.parent.mkdir(parents=True, exist_ok=True)
    sizing = build_parallelism.size_runner("compress test archive", memory_per_cpu=COMPRESSION_MEMORY_PER_CPU)
    started = time.monotonic()
    with archive.open("wb") as output:
        # A stripped copy is stored under the path of the object it was copied from.
        tar = subprocess.Popen(
            [
                "tar", "--create", "--file=-", "--directory", str(root), "--null", "--files-from=-",
                f"--transform=s,^{STRIPPED.as_posix()}/,,",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        )
        compress = subprocess.Popen([*COMPRESSION, f"-T{sizing.cpus}", "--stdout"], stdin=tar.stdout, stdout=output)
        if tar.stdin is None or tar.stdout is None:
            raise ShardError("tar was started without its pipes")
        tar.stdout.close()
        tar.stdin.write(listing.encode())
        tar.stdin.close()
        compress_status = compress.wait()
        tar_status = tar.wait()
    if tar_status != 0 or compress_status != 0:
        raise ShardError(f"writing {archive} failed: tar exited {tar_status}, {COMPRESSION[0]} exited {compress_status}")
    elapsed = time.monotonic() - started
    print(
        f"packed {len(files)} files, {manifest.total_size() / 2**30:.2f} GiB, into {archive}: "
        f"{archive.stat().st_size / 2**30:.2f} GiB in {elapsed:.1f}s"
    )
    return manifest


def restore_archive(
    root: Path, archive: Path, manifest_path: Path, environment: Mapping[str, str] | None = None
) -> Manifest:
    """Restore an archive into the checkout at `root` and check what it restored, resolving shared
    libraries in the `environment` its executables will run in."""
    if shutil.which(COMPRESSION[0]) is None:
        raise ShardError(f"{COMPRESSION[0]} is not installed")
    if not archive.is_file():
        raise ShardError(f"{archive} is missing")
    started = time.monotonic()
    with archive.open("rb") as source:
        decompress = subprocess.Popen([COMPRESSION[0], "--decompress", "--stdout"], stdin=source, stdout=subprocess.PIPE)
        tar = subprocess.Popen(["tar", "--extract", "--file=-", "--directory", str(root)], stdin=decompress.stdout)
        if decompress.stdout is None:
            raise ShardError(f"{COMPRESSION[0]} was started without its output pipe")
        decompress.stdout.close()
        tar_status = tar.wait()
        decompress_status = decompress.wait()
    if tar_status != 0 or decompress_status != 0:
        raise ShardError(
            f"restoring {archive} failed: {COMPRESSION[0]} exited {decompress_status}, tar exited {tar_status}"
        )
    manifest = Manifest.read(root / manifest_path)
    current = revision(root)
    if manifest.revision != current:
        raise ShardError(f"{archive} was built from revision {manifest.revision}, and this checkout is {current}")
    checkout = str(root.resolve())
    if manifest.root != checkout:
        raise ShardError(
            f"{archive} was built in {manifest.root}, and this checkout is {checkout}; its executables "
            f"hold absolute paths below the checkout they were built in"
        )
    for file in manifest.files:
        path = root / file.path
        try:
            size = path.lstat().st_size
        except FileNotFoundError as error:
            raise ShardError(f"{archive} did not restore {file.path}") from error
        if size != file.size:
            raise ShardError(f"{archive} restored {file.path} with {size} bytes, not {file.size}")
    missing = missing_libraries(root, manifest, environment)
    if missing:
        lines = "\n".join(f"  {path}: {', '.join(libraries)}" for path, libraries in missing.items())
        raise ShardError(f"this runner lacks shared libraries the restored files load:\n{lines}")
    elapsed = time.monotonic() - started
    print(
        f"restored {len(manifest.files)} files, {manifest.total_size() / 2**30:.2f} GiB, of revision "
        f"{manifest.revision} in {elapsed:.1f}s"
    )
    return manifest


def pack(root: Path, archive: Path) -> Manifest:
    """Write the archive of the scenario suite's build and its runtime inputs."""
    objects = coverage_objects(root, object_pattern(workspace_targets(root)))
    executable = scenario_executable(objects)
    print(f"scenario executable {executable}")
    paths = [*objects, *unit_fingerprints(root, objects), *runtime_inputs(root, executable)]
    return write_archive(root, archive, MANIFEST, paths, stripped=objects)


def unpack(root: Path, archive: Path) -> Manifest:
    """Restore the scenario suite's archive into the checkout at `root`."""
    return restore_archive(root, archive, MANIFEST)


def missing_libraries(
    root: Path, manifest: Manifest, environment: Mapping[str, str] | None = None
) -> dict[str, list[str]]:
    """The shared libraries each restored ELF file loads that `ldd` cannot find on this runner."""
    missing: dict[str, list[str]] = {}
    for file in manifest.files:
        path = root / file.path
        if path.is_symlink() or not is_elf(path):
            continue
        completed = subprocess.run(["ldd", str(path)], capture_output=True, text=True, env=environment)
        absent = []
        for line in completed.stdout.splitlines():
            if "not found" in line:
                absent.append(line.split("=>", 1)[0].strip())
        if absent:
            missing[file.path] = absent
    return missing


def is_elf(path: Path) -> bool:
    with path.open("rb") as file:
        return file.read(len(ELF_MAGIC)) == ELF_MAGIC


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    matrix_command = commands.add_parser("matrix", help="print the shard indices of a matrix as JSON")
    matrix_command.add_argument("count", type=int)
    pack_command = commands.add_parser("pack", help="write the archive the shards restore")
    pack_command.add_argument("archive", type=Path)
    unpack_command = commands.add_parser("unpack", help="restore the archive into this checkout")
    unpack_command.add_argument("archive", type=Path)
    commands.add_parser("executable", help="print the restored scenario executable's path")
    arguments = parser.parse_args(argv)
    try:
        if arguments.command == "matrix":
            print(json.dumps(matrix(arguments.count)))
        elif arguments.command == "pack":
            pack(ROOT, arguments.archive)
        elif arguments.command == "unpack":
            unpack(ROOT, arguments.archive)
        else:
            files = Manifest.read(ROOT / MANIFEST).files
            print(ROOT / scenario_executable([Path(file.path) for file in files]))
    except ShardError as error:
        print(f"scenario shards: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

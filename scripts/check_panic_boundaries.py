#!/usr/bin/env python3

"""Reject panic catches, rethrows and hooks outside a declared panic boundary, in any source.

A panic ends the process that raised it. Only a function declared with
`nervix::panic_boundary(<kind>, reason = "...")` may observe one: the endpoint an executable installs
first thing in `main`, a client binding's entry into a host language, the WASM guest SDK's own entry
and the task join that re-raises what the runtime caught. The compiler's `nervix::caught_panic`
diagnostic checks the code a build compiles, through aliases, qualified paths and function values.
This rule is the source half: it reads every product file as text, so code behind an inactive `cfg`
and the body of a `macro_rules!` are checked too.

The scan is the debt ratchet's. Comments and literal contents are blanked, `#[cfg(test)]` items, the
test tree and in-crate test files are skipped, and repository tooling under `tools/` is outside the
product. An occurrence counts when it is not inside, or the name of, a function whose own attributes
declare the boundary; a boundary is never inherited from an enclosing module, impl or macro.

Run it from the repository root as `python3 -m scripts.check_panic_boundaries`, which is what
`just validate-panic-boundaries` does.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from typing import Sequence

from scripts.rust_source import (
    RustFile,
    Site,
    load_files,
    product_files,
    repository_root,
)

RULE = "panic-boundaries"

# Every name through which code catches a panic, re-raises a caught one, installs the process's
# panic hook, reads a task's panic out of its join error, or adapts a binding's panic.
_OPERATIONS = re.compile(
    r"\b(catch_unwind|resume_unwind|set_hook|take_hook|update_hook|into_panic|try_into_panic"
    r"|is_panic|from_panic|on_panic|PanicException|console_error_panic_hook)\b"
)
_FUNCTION = re.compile(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)")
_BOUNDARY = "nervix::panic_boundary"

# Repository tooling is outside the product layer order.
_OUTSIDE_PRODUCT = ("tools/",)


def _end_of_block(code: str, open_index: int) -> int:
    depth = 0
    for index in range(open_index, len(code)):
        char = code[index]
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return index + 1
    return len(code)


def _body(code: str, function: re.Match[str]) -> tuple[int, int] | None:
    """The span of a function's body, or None for a declaration without one."""

    depth = 0
    for index in range(function.end(), len(code)):
        char = code[index]
        if char in "(<[":
            depth += 1
        elif char in ")>]":
            # `->` is not a closing angle bracket.
            if char == ">" and code[index - 1] == "-":
                continue
            depth -= 1
        elif depth <= 0 and char == ";":
            return None
        elif depth <= 0 and char == "{":
            return index, _end_of_block(code, index)
    return None


def _declares_boundary(code: str, function: re.Match[str]) -> bool:
    """Whether the attributes written directly on `function` declare a panic boundary."""

    start = function.start()
    previous = max(code.rfind("}", 0, start), code.rfind(";", 0, start), code.rfind("{", 0, start))
    return _BOUNDARY in code[previous + 1 : start]


def _owner(code: str, offset: int) -> re.Match[str] | None:
    """The innermost function whose name or body holds `offset`."""

    owner: re.Match[str] | None = None
    for function in _FUNCTION.finditer(code):
        if function.start() > offset:
            break
        if function.start(1) == offset:
            return function
        body = _body(code, function)
        if body is not None and body[0] < offset < body[1]:
            owner = function
    return owner


def find_undeclared(files: Sequence[RustFile]) -> list[Site]:
    """Return every panic operation in product code outside a declared panic boundary."""

    sites: list[Site] = []
    for file in product_files(files):
        if file.path.startswith(_OUTSIDE_PRODUCT):
            continue
        for match in _OPERATIONS.finditer(file.product):
            owner = _owner(file.product, match.start())
            if owner is not None and _declares_boundary(file.product, owner):
                continue
            where = f"in fn {owner.group(1)}" if owner is not None else "outside any function"
            sites.append(
                file.site(
                    match.start(),
                    f"`{match.group(1)}` {where}: {file.source_line(match.start())}",
                )
            )
    return sites


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Fail when product Rust code catches, re-raises or hooks a panic outside a declared "
            "panic boundary, in active and inactive source alike."
        )
    )
    parser.add_argument(
        "--root",
        type=Path,
        help="repository to check; defaults to the repository holding this script",
    )
    arguments = parser.parse_args(argv)

    root = arguments.root if arguments.root is not None else repository_root()
    sites = find_undeclared(load_files(root))
    if not sites:
        return 0

    # One stream, so a CI log cannot print the rule below the sites it explains.
    print(
        f"error[{RULE}]: a panic ends the process where it starts. Remove the catch, rethrow or "
        "hook, or move it into the one function that declares "
        '`nervix::panic_boundary(<kind>, reason = "...")` for it (AGENTS.md, "Panics and '
        'recovery"; docs/src/errors-and-diagnostics.md, "Panics End The Process").'
    )
    for site in sites:
        print(f"  {site.render()}")
    return 1


if __name__ == "__main__":
    sys.exit(main())

"""Check build and test sizing controls without running the source under review."""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
import json
from pathlib import Path, PurePosixPath
import re
import shlex
import subprocess
import sys
import tomllib

import dockerfile
from tree_sitter import Language, Node, Parser
import tree_sitter_bash
import yaml
from yaml.nodes import MappingNode, ScalarNode, SequenceNode


ROOT = Path(__file__).resolve().parent.parent
REGISTER = "tests/parallelism-contracts.toml"
RULE = "AGENTS.md, Repository Workflow / CI labels (parallelism policy)"
SIZING_OWNER = "scripts/build_parallelism.py"
DELOXIDE_INVENTORY = "tests/deloxide-inventory.toml"
ARCHIVE_OWNER = "scripts/scenario_shards.py"
COUNTS = frozenset({
    "CARGO_BUILD_JOBS", "JUST_JOBS", "RUST_TEST_THREADS", "NERVIX_TYPED_RATCHET_JOBS",
    "NERVIX_PARALLELISM_CPUS", "NERVIX_PARALLELISM_RECIPE_JOBS", "SONIC_PARALLELISM", "VALIDATION_JOBS",
})
RETIRED = frozenset({"NERVIX_TEST_CONCURRENCY_FACTOR", "--concurrency-factor"})
SCHEDULER = frozenset({"scheduler", "scheduler_memory_pressure"})
JOB_TOOLS = frozenset({
    "cargo", "just", "make", "ninja", "cmake", "nervix-ratchet", "shuttle_checks.py", "scripts.shuttle_checks",
})
PYTHON_CARGO_COMMANDS = frozenset({"cargo_test", "cargo_command"})
COMMAND_WRAPPERS = frozenset({"command", "env", "exec", "nice", "time", "timeout", "within_budget", "uv", "uvx"})
TEXT_TOOLS = frozenset({"cat", "echo", "printf", "rg", "grep", "sed"})
INTEGER = re.compile(r"[+-]?[0-9]+")
SHELL_REFERENCE = re.compile(r"\$(?:([A-Za-z_]\w*)|\{([A-Za-z_]\w*)(?::-(.*))?\})")
ACTION_EXPRESSION = re.compile(r"\$\{\{(.+?)\}\}", re.DOTALL)
EXPRESSION_LITERAL = re.compile(r"(?<![\w.])(?:'([+-]?\d+)'|([+-]?\d+)(?![\w.]))")
EXPRESSION_REFERENCE = re.compile(r"\b(?:env|matrix|inputs)\.[A-Za-z_][\w-]*(?![\w.-])")
SHELL = Parser(Language(tree_sitter_bash.language()))

Bindings = dict[str, tuple[str, ...]]


@dataclass(frozen=True)
class Finding:
    path: str
    item: str
    line: int
    name: str
    value: str

    @property
    def key(self) -> tuple[str, str, str, str]:
        return self.path, self.item, self.name, self.value

    def message(self) -> str:
        return f"{self.path}:{self.line}: {self.item}: fixed parallelism setting {self.name}={self.value!r}. See {RULE}."


@dataclass(frozen=True)
class Word:
    text: str
    line: int


def numeric_values(value: str, bindings: Bindings, seen: frozenset[str] = frozenset()) -> set[str]:
    """Find literal counts and direct aliases, without evaluating expressions or running a shell."""
    if INTEGER.fullmatch(value):
        return {str(int(value))}
    reference = SHELL_REFERENCE.fullmatch(value)
    if reference:
        name = reference[1] or reference[2]
        fallback = (reference[3],) if reference[3] is not None else ()
        return resolve(name, bindings, seen) | {
            count for choice in fallback for count in numeric_values(choice, bindings, seen)
        }
    expression = ACTION_EXPRESSION.fullmatch(value)
    if not expression:
        return set()
    numbers = {str(int(match[1] or match[2])) for match in EXPRESSION_LITERAL.finditer(expression[1])}
    for name in EXPRESSION_REFERENCE.findall(expression[1]):
        numbers.update(resolve(name, bindings, seen))
    return numbers


def resolve(name: str, bindings: Bindings, seen: frozenset[str]) -> set[str]:
    numbers: set[str] = set()
    if name not in seen:
        for value in bindings.get(name, ()):
            numbers.update(numeric_values(value, bindings, seen | {name}))
    return numbers


def setting(path: str, item: str, line: int, name: str, value: str, bindings: Bindings) -> Iterator[Finding]:
    if name in RETIRED or name in SCHEDULER or name.startswith("KACHE_SCHEDULER"):
        yield Finding(path, item, line, name, value)
    elif name in COUNTS:
        for number in sorted(numeric_values(value, bindings)):
            yield Finding(path, item, line, name, number)


def command_findings(path: str, item: str, words: Sequence[Word], bindings: Bindings) -> Iterator[Finding]:
    names = [PurePosixPath(word.text).name for word in words]
    if not names or names[0] in TEXT_TOOLS:
        return
    # Shell wrappers can put the actual tool later in the command. A bare argument vector from
    # Python still carries the explicit test flags even if a caller supplies the executable.
    head = names[0]
    tools = {head}
    if reference := SHELL_REFERENCE.fullmatch(head):
        tools.update(PurePosixPath(value).name for value in bindings.get(reference[1] or reference[2], ()))
    if head in COMMAND_WRAPPERS or head.startswith("python"):
        tools.update(names)
    if head in {"bash", "sh"}:
        for index, word in enumerate(words[:-1]):
            if re.fullmatch(r"-[A-Za-z]*c", word.text):
                script = words[index + 1]
                yield from shell_findings(path, item, script.text, script.line, bindings)
                break
    job_options = bool(tools & JOB_TOOLS)
    before_test_arguments = True
    for index, word in enumerate(words):
        name, equals, value = word.text.partition("=")
        following = words[index + 1:index + 2]
        if name == "--":
            before_test_arguments = False
        if equals and head == "env":
            yield from setting(path, item, word.line, name, value, bindings)
        if name in RETIRED:
            yield Finding(path, item, word.line, name, value if equals else "")
        if name == "run-with-jobs" and (index == 0 or "just" in tools):
            for count in words[index + 2:index + 3]:
                yield from numeric_flag(path, item, name, count, bindings)
        if name in {"--test-threads", "--concurrency"}:
            arguments = (Word(value, word.line),) if equals else following
        elif name in {"--jobs", "-j", "--parallel"} and job_options and before_test_arguments:
            arguments = (Word(value, word.line),) if equals else following
        elif name in {"-T", "--threads"} and "zstd" in tools:
            arguments = (Word(value, word.line),) if equals else following
        elif name.startswith("-j") and before_test_arguments and job_options:
            name, arguments = "-j", (Word(word.text[2:], word.line),)
        elif name.startswith("-T") and "zstd" in tools:
            name, arguments = "-T", (Word(word.text[2:], word.line),)
        elif name in {"--scheduler", "--scheduler-memory-pressure"} and "kache" in tools:
            yield Finding(path, item, word.line, name, value if equals else "")
            continue
        else:
            continue
        for argument in arguments:
            yield from numeric_flag(path, item, name, argument, bindings)


def numeric_flag(path: str, item: str, name: str, argument: Word, bindings: Bindings) -> Iterator[Finding]:
    for number in sorted(numeric_values(argument.text, bindings)):
        yield Finding(path, item, argument.line, name, number)


def shell_findings(path: str, item: str, source: str, start: int, inherited: Bindings) -> Iterator[Finding]:
    # GitHub expressions are substituted before Bash sees a script. Keep them opaque to Bash
    # and restore each original expression when inspecting a setting or argument.
    expressions: dict[str, str] = {}

    def placeholder(match: re.Match[str]) -> str:
        key = f"__GITHUB_EXPRESSION_{len(expressions)}__"
        expressions[key] = match[0]
        return key

    script = ACTION_EXPRESSION.sub(placeholder, source).encode()

    def shell_word(node: Node) -> Word:
        raw = script[node.start_byte:node.end_byte].decode()
        try:
            parts = shlex.split(raw)
        except ValueError:
            parts = []
        value = parts[0] if len(parts) == 1 else raw
        for key, original in expressions.items():
            if key in value:
                value = value.replace(key, original)
        return Word(value, start + node.start_point.row)

    def visit(node: Node, context: str, bindings: Bindings) -> Iterator[Finding]:
        if node.type == "function_definition":
            body = node.child_by_field_name("body")
            name = node.child_by_field_name("name")
            if body is not None and name is not None:
                function = shell_word(name).text
                yield from visit(body, f"{context}.{function}" if context != "script" else function, bindings.copy())
        elif node.type == "variable_assignment":
            name = node.child_by_field_name("name")
            value = node.child_by_field_name("value")
            if name is not None and value is not None:
                name_word = shell_word(name)
                value_word = shell_word(value)
                yield from setting(path, context, name_word.line, name_word.text, value_word.text, bindings)
                bindings[name_word.text] = (*bindings.get(name_word.text, ()), value_word.text)
                yield from visit(value, context, bindings)
        else:
            if node.type == "command":
                parts = [child for index, child in enumerate(node.children)
                         if node.field_name_for_child(index) in {"name", "argument"}]
                yield from command_findings(path, context, [shell_word(child) for child in parts], bindings)
            if node.type == "redirected_statement":
                body = node.child_by_field_name("body")
                stdout = node.child_by_field_name("redirect")
                if body is not None and body.type == "command" and stdout is not None:
                    target = stdout.child_by_field_name("destination")
                    name = body.child_by_field_name("name")
                    if (target is not None and name is not None and
                            shell_word(target).text in {"$GITHUB_ENV", "$" + "{GITHUB_ENV}"} and
                            shell_word(name).text in {"echo", "printf"}):
                        for part in body.children_by_field_name("argument"):
                            word = shell_word(part)
                            key, equals, value = word.text.partition("=")
                            if equals:
                                yield from setting(path, context, word.line, key, value, bindings)
            for child in node.named_children:
                yield from visit(child, context, bindings)

    yield from visit(SHELL.parse(script).root_node, item, inherited.copy())


def yaml_mapping(node: yaml.Node | None) -> dict[str, yaml.Node]:
    if isinstance(node, MappingNode):
        return {key.value: value for key, value in node.value if isinstance(key, ScalarNode)}
    return {}


def workflow_findings(path: str, source: str) -> Iterator[Finding]:
    def visit(node: yaml.Node, parts: tuple[str, ...], inherited: Bindings,
              ancestors: frozenset[int]) -> Iterator[Finding]:
        if id(node) in ancestors:
            raise ValueError("recursive YAML alias")
        ancestors = ancestors | {id(node)}
        if isinstance(node, SequenceNode):
            for index, child in enumerate(node.value, start=1):
                yield from visit(child, (*parts, str(index)), inherited, ancestors)
        if not isinstance(node, MappingNode):
            return
        fields = yaml_mapping(node)
        item = ".".join(parts) or "workflow"
        bindings = inherited.copy()
        for key, value in yaml_mapping(fields.get("env")).items():
            if isinstance(value, ScalarNode):
                bindings[key] = bindings[f"env.{key}"] = (value.value,)
        matrix = yaml_mapping(yaml_mapping(fields.get("strategy")).get("matrix"))
        for key, value in matrix.items():
            if isinstance(value, SequenceNode):
                bindings[f"matrix.{key}"] = tuple(child.value for child in value.value if isinstance(child, ScalarNode))
        include = matrix.get("include")
        if isinstance(include, SequenceNode):
            for entry in include.value:
                for key, value in yaml_mapping(entry).items():
                    if isinstance(value, ScalarNode):
                        reference = f"matrix.{key}"
                        bindings[reference] = (*bindings.get(reference, ()), value.value)
        dispatch = yaml_mapping(yaml_mapping(fields.get("on")).get("workflow_dispatch"))
        inputs = yaml_mapping(fields.get("inputs") or dispatch.get("inputs"))
        for key, value in inputs.items():
            default = yaml_mapping(value).get("default")
            if isinstance(default, ScalarNode):
                bindings[f"inputs.{key}"] = (default.value,)
        for key, value in fields.items():
            if not isinstance(value, ScalarNode):
                yield from visit(value, (*parts, key), bindings, ancestors)
                continue
            line = value.start_mark.line + 1
            if key == "run" and (not parts or "steps" in parts):
                if value.style in {"|", ">"}:
                    line += 1
                yield from shell_findings(path, item, value.value, line, bindings)
            else:
                yield from setting(path, item, line, key, value.value, bindings)

    for root in yaml.compose_all(source, Loader=yaml.SafeLoader):
        if root is not None:
            yield from visit(root, (), {}, frozenset())


def docker_findings(path: str, source: str) -> Iterator[Finding]:
    bindings: Bindings = {}
    global_args: Bindings = {}
    before_stage = True
    for index, command in enumerate(dockerfile.parse_string(source), start=1):
        item = f"{command.cmd} {index}"
        line = command.start_line
        if command.cmd == "FROM":
            bindings = {}
            before_stage = False
        if command.cmd == "ARG":
            for argument in command.value:
                key, equals, value = argument.partition("=")
                if equals:
                    yield from setting(path, item, line, key, value, bindings)
                    bindings[key] = (value,)
                    if before_stage:
                        global_args[key] = (value,)
                elif key in global_args:
                    bindings[key] = global_args[key]
        if command.cmd == "ENV":
            for key, value in zip(command.value[::2], command.value[1::2], strict=True):
                yield from setting(path, item, line, key, value, bindings)
                bindings[key] = (value,)
        if command.cmd in {"RUN", "CMD", "ENTRYPOINT", "ONBUILD"}:
            if command.json:
                yield from command_findings(path, item, [Word(word, line) for word in command.value], bindings)
            else:
                yield from shell_findings(path, item, " ".join(command.value), line, bindings)
            for heredoc in command.heredocs:
                yield from shell_findings(path, item, heredoc.content, line + 1, bindings)


def just_value(expression: object) -> str:
    if isinstance(expression, str):
        return expression
    if isinstance(expression, list) and expression:
        kind, *args = expression
        if kind == "variable":
            return "$" + args[0]
        if kind == "call" and args[0] == "quote":
            return just_value(args[1])
    return "$DYNAMIC_JUST_VALUE"


def just_findings(root: Path, path: str, source: str) -> Iterator[Finding]:
    # Just supplies the parsed recipes, dependency arguments and interpolations. The original
    # lines supply locations, which the JSON representation does not carry.
    checked = subprocess.run(
        ["just", "--unstable", "--justfile", str(root / path), "--dump", "--dump-format", "json"],
        cwd=root, text=True, capture_output=True, check=True,
    )
    parsed = json.loads(checked.stdout)
    lines = source.splitlines()
    bindings: Bindings = {}
    for name, entry in parsed["assignments"].items():
        value = just_value(entry["value"])
        bindings[name] = (value,)
        for line, text in enumerate(lines, start=1):
            if re.match(rf"^(?:export\s+)?{re.escape(name)}\s*:=", text):
                yield from setting(path, "assignment", line, name, value, bindings)
                break
    headers = {}
    for index, text in enumerate(lines, start=1):
        header = re.match(r"^@?([-\w]+)(?=\s|:)", text)
        if header is not None and header[1] in parsed["recipes"]:
            headers[header[1]] = index
    for name, line in headers.items():
        recipe = parsed["recipes"][name]
        recipe_bindings = bindings.copy()
        for parameter in recipe["parameters"]:
            value = just_value(parameter["default"])
            recipe_bindings[parameter["name"]] = (value,)
        for dependency in recipe["dependencies"]:
            if dependency["recipe"] == "run-with-jobs":
                for value in dependency["arguments"][1:2]:
                    yield from numeric_flag(path, name, "run-with-jobs",
                                            Word(just_value(value), line), recipe_bindings)
        body = [
            "".join(fragment if isinstance(fragment, str) else just_value(fragment[0])
                    for fragment in fragments)
            for fragments in recipe["body"]
        ]
        yield from shell_findings(path, name, "\n".join(body), line + 1, recipe_bindings)
    if missing := sorted(parsed["recipes"].keys() - headers.keys()):
        raise ValueError(f"{path}: no source location for the recipes {', '.join(missing)}")


def python_word(node: ast.AST) -> Word | None:
    if isinstance(node, ast.Constant) and type(node.value) in {str, int}:
        return Word(str(node.value), node.lineno)
    if isinstance(node, ast.Name):
        return Word("$" + node.id, node.lineno)
    if isinstance(node, ast.Starred):
        return python_word(node.value)
    if isinstance(node, ast.Subscript) and isinstance(node.value, ast.Name):
        if isinstance(node.slice, ast.Constant) and type(node.slice.value) is int and node.slice.value == 0:
            return python_word(node.value)
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
        if isinstance(node.operand, ast.Constant) and type(node.operand.value) is int:
            return Word(ast.unparse(node), node.lineno)
    if isinstance(node, ast.JoinedStr):
        parts = [python_word(part.value if isinstance(part, ast.FormattedValue) else part) for part in node.values]
        if all(part is not None for part in parts):
            return Word("".join(part.text for part in parts if part is not None), node.lineno)
    return None


def python_findings(path: str, source: str) -> Iterator[Finding]:
    def visit(node: ast.AST, item: str, bindings: Bindings) -> Iterator[Finding]:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            item = node.name if item == "module" else f"{item}.{node.name}"
            bindings = bindings.copy()
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
            value = python_word(node.value)
            if isinstance(node.value, (ast.List, ast.Tuple)) and node.value.elts:
                head = python_word(node.value.elts[0])
                if head is not None and PurePosixPath(head.text).name in JOB_TOOLS | {"zstd", "kache"}:
                    value = head
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if value is None:
                    continue
                if isinstance(target, ast.Name):
                    yield from setting(path, item, target.lineno, target.id, value.text, bindings)
                    bindings[target.id] = (*bindings.get(target.id, ()), value.text)
                if isinstance(target, ast.Subscript):
                    if ast.unparse(target.value) in {"os.environ", "environ"}:
                        key = python_word(target.slice)
                        if key is not None:
                            for name in bindings.get(key.text.removeprefix("$"), (key.text,)):
                                yield from setting(path, item, key.line, name, value.text, bindings)
        if isinstance(node, ast.Dict):
            for key_node, value_node in zip(node.keys, node.values, strict=True):
                key = python_word(key_node) if key_node is not None else None
                value = python_word(value_node)
                if key is not None and value is not None:
                    yield from setting(path, item, key.line, key.text, value.text, bindings)
        if isinstance(node, (ast.List, ast.Tuple)):
            words = [python_word(child) or Word("$DYNAMIC_PYTHON_VALUE", node.lineno) for child in node.elts]
            yield from command_findings(path, item, words, bindings)
        if isinstance(node, ast.Call):
            name = ast.unparse(node.func).rsplit(".", maxsplit=1)[-1]
            if name in PYTHON_CARGO_COMMANDS:
                words = [Word("cargo", node.lineno)]
                words.extend(python_word(arg) or Word("$DYNAMIC_PYTHON_VALUE", node.lineno) for arg in node.args)
                yield from command_findings(path, item, words, bindings)
            if path == ARCHIVE_OWNER and name in {"ThreadPoolExecutor", "ProcessPoolExecutor"}:
                workers = next((arg.value for arg in node.keywords if arg.arg == "max_workers"), None)
                if workers is None and node.args:
                    workers = node.args[0]
                value = python_word(workers) if workers is not None else None
                if value is not None:
                    yield from numeric_flag(path, item, "archive workers", value, bindings)
        for child in ast.iter_child_nodes(node):
            yield from visit(child, item, bindings)

    yield from visit(ast.parse(source, filename=path), "module", {})


def toml_findings(path: str, source: str) -> Iterator[Finding]:
    document = tomllib.loads(source)
    if path == DELOXIDE_INVENTORY:
        lines = (line for line, text in enumerate(source.splitlines(), start=1)
                 if re.match(r"^\s*concurrency\s*=", text))
        for invocation in document.get("invocation", []):
            if "concurrency" in invocation:
                yield Finding(path, invocation["id"], next(lines, 1), "concurrency", str(invocation["concurrency"]))
    else:
        for key in (key for key in document if key in SCHEDULER):
            line = next((index for index, text in enumerate(source.splitlines(), start=1)
                         if re.match(rf"^\s*{key}\s*=", text)), 1)
            yield Finding(path, "kache", line, key, str(document[key]))


def scan_file(root: Path, path: str) -> Iterator[Finding]:
    if path == SIZING_OWNER:
        return
    source = (root / path).read_text(encoding="utf-8")
    file = PurePosixPath(path)
    if path == "justfile":
        yield from just_findings(root, path, source)
    elif is_dockerfile(file):
        yield from docker_findings(path, source)
    elif file.suffix in {".yaml", ".yml"}:
        yield from workflow_findings(path, source)
    elif file.suffix == ".py":
        yield from python_findings(path, source)
    elif file.suffix == ".toml":
        yield from toml_findings(path, source)
    else:
        yield from shell_findings(path, "script", source, 1, {})


def is_dockerfile(file: PurePosixPath) -> bool:
    return file.name == "Dockerfile" or file.name.startswith("Dockerfile.") or file.suffix == ".Dockerfile"


def in_scope(path: str) -> bool:
    file = PurePosixPath(path)
    if path in {"justfile", DELOXIDE_INVENTORY} or is_dockerfile(file):
        return True
    if file.suffix == ".toml" and "kache" in file.stem:
        return True
    if file.parts[:2] in {(".github", "workflows"), (".github", "actions")}:
        return file.suffix in {".yaml", ".yml", ".sh", ".bash", ".py"}
    # The scripts recipes and CI run, such as the Kani verifier's installer under tools/, apart from
    # their tests and the fixtures those tests read.
    return (file.parts[0] in {"scripts", "tools"} and file.suffix in {".sh", ".bash", ".py"}
            and "tests" not in file.parts)


def exact_name(value: object) -> bool:
    return (isinstance(value, str) and bool(value.strip()) and
            all(mark not in value for mark in "*?[]\n\r"))


def check_contracts(findings: Sequence[Finding], register: str) -> list[str]:
    document = tomllib.loads(register)
    entries = document.get("contract", [])
    if document.keys() != {"contract"} or not isinstance(entries, list):
        return [f"{REGISTER}: expected [[contract]] declarations"]
    permitted: dict[tuple[str, str, str, str], int] = {}
    issues = []
    for index, entry in enumerate(entries, start=1):
        label = f"{REGISTER}: contract {index}"
        required = {"file", "item", "control", "value", "reason"}
        if not isinstance(entry, dict) or not required <= entry.keys() <= required | {"occurrences"}:
            issues.append(f"{label}: expected file, item, control, value, reason and optional occurrences")
            continue
        path, item, control, value = (entry[key] for key in ("file", "item", "control", "value"))
        key = (path, item, control, value)
        count = entry.get("occurrences", 1)
        reason = entry["reason"]
        if (not all(exact_name(part) for part in key) or not isinstance(reason, str) or not reason.strip()
                or type(count) is not int or count < 1):
            issues.append(f"{label}: expected an exact file, item, setting, value, count and test-contract reason")
            continue
        file = PurePosixPath(path)
        if file.is_absolute() or file.as_posix() != path or ".." in file.parts or not in_scope(path):
            issues.append(f"{label}: {path!r} does not name one checked file")
            continue
        if control in RETIRED or key in permitted:
            issues.append(f"{label}: retired setting or duplicate declaration for {key!r}")
            continue
        permitted[key] = count
    used: Counter[tuple[str, str, str, str]] = Counter()
    for finding in findings:
        used[finding.key] += 1
        if used[finding.key] > permitted.get(finding.key, 0):
            issues.append(finding.message())
    for key, count in permitted.items():
        if used[key] < count:
            path, item, name, value = key
            issues.append(f"{REGISTER}: unused or stale declaration for {path} {item}: "
                          f"{name}={value!r} (expected {count}, found {used[key]})")
    return issues


def main() -> int:
    tracked = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=ROOT,
    ).decode().split("\0")
    paths = sorted({path for path in tracked if path and in_scope(path) and (ROOT / path).is_file()})
    findings = []
    try:
        for path in paths:
            findings.extend(scan_file(ROOT, path))
        findings.sort(key=lambda finding: (finding.path, finding.line, finding.item, finding.name, finding.value))
        problems = check_contracts(findings, (ROOT / REGISTER).read_text(encoding="utf-8"))
    except (OSError, ValueError, SyntaxError, subprocess.CalledProcessError, dockerfile.GoParseError, yaml.YAMLError) as error:
        print(f"parallelism validation could not read its inputs: {error}", file=sys.stderr)
        return 1
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        return 1
    print(f"parallelism settings verified in {len(paths)} files")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

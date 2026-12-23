from __future__ import annotations

import io
import subprocess
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.check_panic_boundaries import main


def write_repository(root: Path, sources: dict[str, str]) -> None:
    """Stage `sources` in a git repository, because the check reads tracked files only."""

    for path, body in sources.items():
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(body, encoding="utf-8")
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=root, check=True)
    subprocess.run(["git", "add", "-A"], cwd=root, check=True)


def run(sources: dict[str, str]) -> tuple[int, str]:
    with TemporaryDirectory() as directory:
        root = Path(directory)
        write_repository(root, sources)
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            status = main(["--root", str(root)])
        return status, out.getvalue()


class PanicBoundaryRuleTests(unittest.TestCase):
    def test_a_catch_outside_a_boundary_fails_with_its_site(self) -> None:
        status, output = run(
            {
                "src/lib.rs": """
pub fn run(job: impl FnOnce()) -> bool {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)).is_ok()
}
""",
            }
        )
        self.assertEqual(status, 1)
        self.assertIn("error[panic-boundaries]", output)
        self.assertIn("src/lib.rs:3: `catch_unwind` in fn run", output)

    def test_inactive_cfg_and_macro_bodies_are_read_as_source(self) -> None:
        status, output = run(
            {
                "src/lib.rs": """
#[cfg(target_os = "windows")]
fn on_windows(payload: Box<dyn std::any::Any + Send>) {
    std::panic::resume_unwind(payload)
}

macro_rules! contained {
    ($body:expr) => {
        ::std::panic::catch_unwind(|| $body)
    };
}
""",
            }
        )
        self.assertEqual(status, 1)
        self.assertIn("src/lib.rs:4: `resume_unwind` in fn on_windows", output)
        self.assertIn("src/lib.rs:9: `catch_unwind` outside any function", output)

    def test_an_import_or_hook_outside_a_boundary_fails(self) -> None:
        status, output = run(
            {
                "src/main.rs": """
use std::panic::{catch_unwind as contain, set_hook};

fn main() {
    set_hook(Box::new(|_| {}));
}
""",
            }
        )
        self.assertEqual(status, 1)
        self.assertIn("src/main.rs:2: `catch_unwind` outside any function", output)
        self.assertIn("src/main.rs:2: `set_hook` outside any function", output)
        self.assertIn("src/main.rs:5: `set_hook` in fn main", output)

    def test_a_declared_boundary_its_closures_and_its_name_are_allowed(self) -> None:
        status, output = run(
            {
                "src/lib.rs": """
#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(client, reason = "the binding's entry raises the fatal error")
)]
pub fn guarded(work: impl FnOnce() -> u32) -> Option<u32> {
    let contain = |work| std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
    contain(work).ok()
}

impl Policy {
    #[cfg_attr(nervix_lint, nervix::panic_boundary(client, reason = "JNI's panic adapter"))]
    fn on_panic(payload: Box<dyn std::any::Any + Send>) {}
}
""",
            }
        )
        self.assertEqual(status, 0, output)

    def test_a_boundary_is_not_inherited_from_an_enclosing_item(self) -> None:
        status, output = run(
            {
                "src/lib.rs": """
#[cfg_attr(nervix_lint, nervix::panic_boundary(client, reason = "too wide"))]
mod bindings {
    pub fn run(job: impl FnOnce()) -> bool {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)).is_ok()
    }
}
""",
            }
        )
        self.assertEqual(status, 1)
        self.assertIn("src/lib.rs:5: `catch_unwind` in fn run", output)

    def test_tests_comments_literals_and_tooling_are_outside_the_rule(self) -> None:
        status, output = run(
            {
                "src/lib.rs": """
// std::panic::catch_unwind is documented here only.
const NAME: &str = "resume_unwind";

#[cfg(test)]
mod tests {
    #[test]
    fn contained() {
        assert!(std::panic::catch_unwind(|| panic!("expected")).is_err());
    }
}
""",
                "src/owner_tests.rs": "fn f() { let _ = std::panic::catch_unwind(|| ()); }\n",
                "tests/harness.rs": "fn f() { let _ = std::panic::catch_unwind(|| ()); }\n",
                "tools/lint/src/main.rs": "fn f() { let _ = std::panic::catch_unwind(|| ()); }\n",
            }
        )
        self.assertEqual(status, 0, output)


if __name__ == "__main__":
    unittest.main()

"""Clock-source scope remains precise when test modules declare source contracts."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from scripts.check_clock_boundaries import (
    ROOT,
    SELECTED_WALL_TIME_READ,
    product_source,
    reject,
)


class ProductClockSourceTests(unittest.TestCase):
    def source(self, text: str) -> str:
        with TemporaryDirectory() as directory:
            path = Path(directory) / "source.rs"
            path.write_text(text)
            return product_source(path)

    def test_annotated_fixtures_keep_product_calls_and_line_coordinates(self) -> None:
        text = '''fn first() { Timestamp::now(); }
#[cfg(test)]
#[cfg_attr(nervix_lint, nervix::layer(harness, reason="clock fixtures"))]
mod tests { fn fixture() { Timestamp::now(); } }
fn last() { Timestamp::now(); }
'''
        source = self.source(text)
        self.assertEqual(source.count("Timestamp::now()"), 2)
        self.assertEqual(source.splitlines()[0], text.splitlines()[0])
        self.assertEqual(source.splitlines()[4], text.splitlines()[4])

    def test_comments_and_literals_cannot_change_product_scope(self) -> None:
        text = '''const TEXT: &str = r##"#[cfg(test)] mod fixtures {}"##;
// #[cfg(test)] mod fixtures {}
#[cfg_attr(nervix_lint, nervix::layer(harness, reason="reviewed boundary"))]
mod owner { fn product() { Timestamp::now(); } }
'''
        self.assertEqual(self.source(text), text)

    def test_other_cfg_branches_keep_product_clock_calls(self) -> None:
        text = '''#[cfg(feature="testing")]
mod injection { fn product() { Timestamp::now(); } }
'''
        self.assertEqual(self.source(text), text)


class SelectedWallTimeTests(unittest.TestCase):
    def test_a_read_is_reported_and_a_conversion_into_the_standard_type_is_not(self) -> None:
        source = '''let expires = Timestamp::try_from(token.as_system_time());
let imported = system_time();
let qualified = nervix_primitives::time::system_time().duration_since(UNIX_EPOCH);
'''
        violations: list[str] = []
        reject(violations, ROOT / "src/owner.rs", source, SELECTED_WALL_TIME_READ, "a clock read")
        self.assertEqual(
            violations,
            [
                "src/owner.rs:2: a clock read: let imported = system_time();",
                "src/owner.rs:3: a clock read: let qualified = "
                "nervix_primitives::time::system_time().duration_since(UNIX_EPOCH);",
            ],
        )

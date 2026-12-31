"""Unit controls for scripts/chaos/tests/check_product_references.py."""

import pathlib
import unittest

from scripts.chaos.tests import check_product_references


class ProductReferenceCheckTests(unittest.TestCase):
    def setUp(self):
        self.repo_root = pathlib.Path(__file__).resolve().parents[3]
        self.product_envs = check_product_references.collect_product_envs(self.repo_root)
        self.product_metrics = check_product_references.collect_product_metrics(self.repo_root)
        self.memory_classes = check_product_references.collect_enum_as_str_values(
            self.repo_root / "crates/execution/src/limits.rs", "MemoryClass"
        )
        self.data_kinds = check_product_references.collect_enum_as_str_values(
            self.repo_root / "crates/execution/src/data.rs", "DataKind"
        )

    def test_current_chaos_tree_has_no_stale_product_references(self):
        self.assertEqual(check_product_references.check_repo(self.repo_root), [])

    def test_rejects_removed_env_var(self):
        errors = check_product_references.check_text(
            "scripts/chaos/example.yaml",
            "      NERVIX_REMOVED_MEMORY_SETTING_BYTES: 8MiB\n",
            self.product_envs,
            self.product_metrics,
            self.memory_classes,
            self.data_kinds,
        )
        self.assertEqual(len(errors), 1)
        self.assertIn("NERVIX_REMOVED_MEMORY_SETTING_BYTES", errors[0])

    def test_rejects_removed_memory_class(self):
        errors = check_product_references.check_text(
            "scripts/chaos/example.sh",
            'nervix_execution_memory_capacity_bytes{class="removed_pool"} 67108864\n',
            self.product_envs,
            self.product_metrics,
            self.memory_classes,
            self.data_kinds,
        )
        self.assertEqual(len(errors), 1)
        self.assertIn('class="removed_pool"', errors[0])

    def test_rejects_unknown_data_kind(self):
        errors = check_product_references.check_text(
            "scripts/chaos/example.sh",
            'nervix_data_requests_waiting{kind="bogus"} 1\n',
            self.product_envs,
            self.product_metrics,
            self.memory_classes,
            self.data_kinds,
        )
        self.assertEqual(len(errors), 1)
        self.assertIn('kind="bogus"', errors[0])

    def test_rejects_unknown_metric_name(self):
        errors = check_product_references.check_text(
            "scripts/chaos/example.sh",
            "nervix_removed_counter_total 42\n",
            self.product_envs,
            self.product_metrics,
            self.memory_classes,
            self.data_kinds,
        )
        self.assertEqual(len(errors), 1)
        self.assertIn("nervix_removed_counter_total", errors[0])


if __name__ == "__main__":
    unittest.main()

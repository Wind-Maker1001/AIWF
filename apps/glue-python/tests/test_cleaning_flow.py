import unittest
from unittest.mock import patch

from aiwf.flow_context import LegacyFlowPathParamsError, normalize_job_context
from aiwf.flows import cleaning
from aiwf.flows.cleaning_advanced_quality import evaluate_advanced_quality


class CleaningAuthorityTests(unittest.TestCase):
    def test_clean_rows_returns_only_rust_authoritative_result(self):
        with patch.object(
            cleaning,
            "_try_rust_transform_rows_v3",
            return_value={
                "ok": True,
                "rows": [{"id": 1, "amount": 10.0}],
                "quality": {"input_rows": 1, "output_rows": 1},
                "audit": {"owner": "rust"},
                "response": {"operator": "transform_rows_v3"},
            },
        ) as rust:
            result = cleaning._clean_rows([{"id": "1", "amount": "10"}], {})

        self.assertEqual(result["execution_authority"], "rust")
        self.assertEqual(result["row_transform_engine"], "transform_rows_v3")
        self.assertEqual(result["rows"], [{"id": 1, "amount": 10.0}])
        self.assertNotIn("used_fallback", result)
        self.assertNotIn("legacy", result)
        rust.assert_called_once()

    def test_clean_rows_does_not_honor_retired_execution_switches(self):
        with patch.object(
            cleaning,
            "_try_rust_transform_rows_v3",
            return_value={
                "ok": True,
                "rows": [{"id": 1}],
                "quality": {"input_rows": 1, "output_rows": 1},
                "audit": {},
                "response": {"operator": "transform_rows_v3"},
            },
        ) as rust:
            result = cleaning._clean_rows(
                [{"id": 1}],
                {"rules": {"use_rust_v2": False, "allow_python_legacy_fallback": True}},
            )

        self.assertEqual(result["execution_authority"], "rust")
        rust.assert_called_once()

    def test_advanced_quality_fails_closed_when_rust_is_unavailable(self):
        with patch(
            "aiwf.flows.cleaning_advanced_quality.quality_check_v4_operator",
            return_value={"ok": False, "error": "runtime unavailable"},
        ):
            with self.assertRaisesRegex(RuntimeError, "Rust quality_check_v4 failed"):
                evaluate_advanced_quality(
                    rows=[{"amount": 10.0}],
                    params_effective={
                        "quality_rules": {
                            "advanced_rules": {
                                "outlier_zscore": {"field": "amount", "max_z": 4.0}
                            }
                        }
                    },
                )

    def test_local_standalone_is_explicitly_retired(self):
        with self.assertRaisesRegex(LegacyFlowPathParamsError, "local_standalone is retired"):
            normalize_job_context("job-1", params={"local_standalone": True})


if __name__ == "__main__":
    unittest.main()

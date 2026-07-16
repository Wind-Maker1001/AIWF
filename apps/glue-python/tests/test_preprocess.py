import unittest
from unittest.mock import patch

from aiwf import preprocess
from aiwf.preprocess_reporting import _build_quality_report


class PreprocessAuthorityTests(unittest.TestCase):
    def test_quality_report_fails_closed_when_selected_backend_fails(self):
        report = _build_quality_report(
            [{"claim_text": "claim", "source_path": "sample.pdf"}],
            {
                "engine_trace": [
                    {
                        "engine": "grobid",
                        "requested": True,
                        "ok": False,
                        "warning": "connection refused",
                    }
                ]
            },
            {"canonical_profile": "debate_evidence"},
        )

        self.assertFalse(report["ok"])
        self.assertIn("citation backend grobid failed", report["errors"])
        self.assertNotIn("backend_fallback_failures", report["metrics"])

    def test_validate_preprocess_spec_rejects_unknown_transform(self):
        result = preprocess.validate_preprocess_spec(
            {"field_transforms": [{"field": "name", "op": "unknown"}]}
        )
        self.assertFalse(result["ok"])
        self.assertTrue(any("field_transforms[0].op" in item for item in result["errors"]))

    def test_preprocess_rows_uses_rust_transform_and_quality_authorities(self):
        with patch.object(
            preprocess,
            "transform_rows_v3_operator",
            return_value={
                "ok": True,
                "rows": [{"id": 1, "amount": 10.0}],
                "quality": {"input_rows": 1, "output_rows": 1},
                "audit": {"owner": "rust"},
                "response": {"operator": "transform_rows_v3"},
            },
        ) as transform, patch.object(
            preprocess,
            "quality_check_v2_operator",
            return_value={"ok": True, "passed": True, "report": {"violations": []}},
        ) as quality:
            rows, summary = preprocess.preprocess_rows(
                [{"id": "1", "amount": "10"}],
                {},
            )

        self.assertEqual(rows, [{"id": 1, "amount": 10.0}])
        self.assertEqual(summary["execution_mode"], "rust_v3")
        self.assertEqual(summary["row_transform_engine"], "transform_rows_v3")
        self.assertEqual(summary["quality_gate_engine"], "quality_check_v2")
        transform.assert_called_once()
        quality.assert_called_once()

    def test_preprocess_rows_uses_rust_postprocess_when_requested(self):
        with patch.object(
            preprocess,
            "transform_rows_v3_operator",
            return_value={
                "ok": True,
                "rows": [{"text": "claim"}],
                "quality": {"input_rows": 1, "output_rows": 1},
                "audit": {},
                "response": {"operator": "transform_rows_v3"},
            },
        ), patch.object(
            preprocess,
            "postprocess_rows_v1_operator",
            return_value={
                "ok": True,
                "rows": [{"claim_text": "claim"}],
                "quality": {},
                "audit": {"owner": "rust"},
            },
        ) as postprocess, patch.object(
            preprocess,
            "quality_check_v2_operator",
            return_value={"ok": True, "passed": True, "report": {"violations": []}},
        ):
            rows, summary = preprocess.preprocess_rows(
                [{"text": "claim"}],
                {"standardize_evidence": True},
            )

        self.assertEqual(rows, [{"claim_text": "claim"}])
        self.assertEqual(summary["execution_mode"], "rust_v3_postprocess_v1")
        self.assertEqual(summary["postprocess_engine"], "postprocess_rows_v1")
        postprocess.assert_called_once()

    def test_preprocess_rows_fails_closed_when_rust_transform_is_unavailable(self):
        with patch.object(
            preprocess,
            "transform_rows_v3_operator",
            return_value={"ok": False, "error": "runtime unavailable"},
        ):
            with self.assertRaisesRegex(RuntimeError, "Rust preprocess semantics unavailable"):
                preprocess.preprocess_rows([{"id": 1}], {})

    def test_preprocess_rows_fails_closed_when_rust_quality_check_is_unavailable(self):
        with patch.object(
            preprocess,
            "transform_rows_v3_operator",
            return_value={
                "ok": True,
                "rows": [{"id": 1}],
                "quality": {"input_rows": 1, "output_rows": 1},
                "audit": {},
                "response": {"operator": "transform_rows_v3"},
            },
        ), patch.object(
            preprocess,
            "quality_check_v2_operator",
            return_value={"ok": False, "error": "runtime unavailable"},
        ):
            with self.assertRaisesRegex(RuntimeError, "Rust preprocess semantics unavailable"):
                preprocess.preprocess_rows([{"id": 1}], {})


if __name__ == "__main__":
    unittest.main()

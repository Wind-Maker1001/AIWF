import importlib.util
import logging
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from aiwf.flows import cleaning_precheck as cleaning_precheck_module
from aiwf.governance_surface import validate_governance_surface_entries


def _load_module(module_name: str, module_path: Path):
    spec = importlib.util.spec_from_file_location(module_name, module_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


PROJECT_ROOT = Path(__file__).resolve().parents[1]
glue_app = _load_module("aiwf_glue_python_app", PROJECT_ROOT / "app.py")


class AppRouteTests(unittest.TestCase):
    def setUp(self):
        self._old_level = glue_app.log.level
        self._old_httpx_level = logging.getLogger("httpx").level
        glue_app.log.setLevel(logging.CRITICAL)
        logging.getLogger("httpx").setLevel(logging.WARNING)
        self.client = TestClient(glue_app.app, raise_server_exceptions=False)

    def tearDown(self):
        glue_app.log.setLevel(self._old_level)
        logging.getLogger("httpx").setLevel(self._old_httpx_level)

    def test_health_and_capabilities_report_authority_split(self):
        health = self.client.get("/health")
        self.assertEqual(health.status_code, 200)
        self.assertTrue(health.json()["ok"])

        response = self.client.get("/capabilities")
        self.assertEqual(response.status_code, 200)
        capabilities = response.json()["capabilities"]
        runtime = capabilities["cleaning_runtime"]
        self.assertEqual(runtime["row_transform_primary_engine"], "transform_rows_v3")
        self.assertEqual(runtime["postprocess_primary_engine"], "postprocess_rows_v1")
        self.assertEqual(runtime["quality_gate_primary_engine"], "quality_check_v2")
        self.assertNotIn("preprocess_python_fallback_conditions", runtime)
        self.assertNotIn("row_transform_fallback_engine", runtime)

    def test_openapi_exposes_governance_and_product_routes(self):
        document = self.client.get("/openapi.json").json()
        self.assertEqual(document["openapi"], "3.1.0")
        self.assertIn("/cleaning/precheck", document["paths"])
        self.assertIn("/jobs/{job_id}/run-reference", document["paths"])
        self.assertIn("/governance/workflow-versions/{version_id}", document["paths"])
        self.assertIn("/governance/manual-reviews/submit", document["paths"])

    def test_cleaning_precheck_uses_authoritative_prediction_result(self):
        extract_payload = {
            "ok": True,
            "rows": [{"ID": "1", "Amt": "10.0"}],
            "header_mapping": [],
            "quality_decisions": [],
            "sample_rows": [],
            "candidate_profiles": [
                {
                    "profile": "finance_statement",
                    "score": 0.98,
                    "required_coverage": 1.0,
                    "recommended": True,
                    "recommended_template_id": "finance_report_v1",
                }
            ],
        }
        with patch.object(glue_app, "ingest_extract", return_value=extract_payload), patch.object(
            cleaning_precheck_module,
            "_clean_rows",
            return_value={
                "quality": {"input_rows": 1, "output_rows": 1},
                "execution_audit": {"operator": "transform_rows_v3"},
            },
        ) as clean_rows:
            response = self.client.post(
                "/cleaning/precheck",
                json={
                    "input_path": r"D:\data\finance.csv",
                    "cleaning_template": "finance_report_v1",
                    "header_mapping_mode": "auto",
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["precheck_action"], "allow")
        clean_rows.assert_called_once()

    def test_governance_meta_has_single_explicit_owner_per_concern(self):
        response = self.client.get("/governance/meta/control-plane")
        self.assertEqual(response.status_code, 200)
        boundary = response.json()["boundary"]
        self.assertEqual(boundary["governance_state_control_plane_owner"], "glue-python")
        self.assertEqual(boundary["job_lifecycle_control_plane_owner"], "base-java")
        self.assertEqual(boundary["operator_semantics_authority_owner"], "accel-rust")
        self.assertEqual(boundary["workflow_authoring_surface_owner"], "dify-native-winui")
        self.assertEqual(validate_governance_surface_entries(boundary["governance_surfaces"]), [])

    def test_quality_rule_set_round_trip(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(
            os.environ, {"AIWF_GOVERNANCE_ROOT": root}, clear=False
        ):
            saved = self.client.put(
                "/governance/quality-rule-sets/finance_default",
                json={
                    "set": {
                        "name": "Finance Default",
                        "version": "v1",
                        "scope": "workflow",
                        "rules": {"required_columns": ["amount"]},
                    }
                },
            )
            self.assertEqual(saved.status_code, 200)
            self.assertEqual(saved.json()["set"]["owner"], "glue-python")

            fetched = self.client.get("/governance/quality-rule-sets/finance_default")
            self.assertEqual(fetched.status_code, 200)
            self.assertEqual(fetched.json()["set"]["rules"], {"required_columns": ["amount"]})

    def test_workflow_version_round_trip_accepts_only_workflow_definition(self):
        workflow = {
            "workflow_id": "wf_finance",
            "version": "workflow.v1",
            "nodes": [{"id": "n1", "type": "ingest_files"}],
            "edges": [],
        }
        with tempfile.TemporaryDirectory() as root, patch.dict(
            os.environ, {"AIWF_GOVERNANCE_ROOT": root}, clear=False
        ), patch.object(
            glue_app,
            "validate_workflow_definition_authoritatively",
            return_value={"ok": True, "normalized_workflow_definition": workflow},
        ) as validate:
            saved = self.client.put(
                "/governance/workflow-versions/ver_a",
                json={"version": {"workflow_name": "Finance", "workflow_definition": workflow}},
            )
            self.assertEqual(saved.status_code, 200)
            item = saved.json()["item"]
            self.assertEqual(item["workflow_definition"], workflow)
            self.assertNotIn("graph", item)
            validate.assert_called_once()

            rejected = self.client.put(
                "/governance/workflow-versions/ver_graph",
                json={"version": {"graph": workflow}},
            )
            self.assertEqual(rejected.status_code, 400)
            self.assertEqual(rejected.json()["error_code"], "workflow_graph_invalid")
            self.assertTrue(
                any(
                    entry["code"] == "legacy_alias_forbidden"
                    for entry in rejected.json()["error_items"]
                )
            )

    def test_workflow_version_fails_closed_when_rust_validation_is_unavailable(self):
        workflow = {
            "workflow_id": "wf_unavailable",
            "version": "workflow.v1",
            "nodes": [{"id": "n1", "type": "ingest_files"}],
            "edges": [],
        }
        with tempfile.TemporaryDirectory() as root, patch.dict(
            os.environ, {"AIWF_GOVERNANCE_ROOT": root}, clear=False
        ), patch.object(
            glue_app,
            "validate_workflow_definition_authoritatively",
            side_effect=glue_app.WorkflowValidationUnavailable("connection refused"),
        ):
            response = self.client.put(
                "/governance/workflow-versions/ver_unavailable",
                json={"version": {"workflow_definition": workflow}},
            )

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json()["error_code"], "workflow_validation_unavailable")

    def test_manual_review_round_trip(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(
            os.environ, {"AIWF_GOVERNANCE_ROOT": root}, clear=False
        ):
            enqueued = self.client.post(
                "/governance/manual-reviews/enqueue",
                json={
                    "items": [
                        {
                            "run_id": "run_1",
                            "review_key": "gate_a",
                            "workflow_id": "wf_finance",
                            "node_id": "manual_review",
                        }
                    ]
                },
            )
            self.assertEqual(enqueued.status_code, 200)
            self.assertEqual(len(enqueued.json()["items"]), 1)

            submitted = self.client.post(
                "/governance/manual-reviews/submit",
                json={
                    "run_id": "run_1",
                    "review_key": "gate_a",
                    "approved": True,
                    "reviewer": "alice",
                },
            )
            self.assertEqual(submitted.status_code, 200)
            self.assertEqual(submitted.json()["item"]["status"], "approved")

            history = self.client.get("/governance/manual-reviews/history?run_id=run_1")
            self.assertEqual(history.status_code, 200)
            self.assertEqual(history.json()["items"][0]["reviewer"], "alice")

    def test_run_reference_rejects_legacy_payload_and_unknown_version(self):
        legacy = self.client.post(
            "/jobs/job-1/run-reference",
            json={
                "version_id": "ver_a",
                "graph": {"workflow_id": "wf"},
            },
        )
        self.assertEqual(legacy.status_code, 400)
        self.assertIn("legacy field not accepted", legacy.json()["error"])

        with tempfile.TemporaryDirectory() as root, patch.dict(
            os.environ, {"AIWF_GOVERNANCE_ROOT": root}, clear=False
        ):
            missing = self.client.post(
                "/jobs/job-1/run-reference",
                json={"published_version_id": "ver_missing"},
            )
        self.assertEqual(missing.status_code, 400)
        self.assertIn("unknown published workflow reference", missing.json()["error"])

    def test_run_reference_forwards_only_published_reference_to_rust(self):
        captured = {}

        def capture_rust_request(payload, **_kwargs):
            captured.update(payload)
            return {"ok": False, "error": "contract probe complete"}

        workflow = {
            "workflow_id": "wf_finance",
            "version": "workflow.v1",
            "nodes": [{"id": "n1", "type": "ingest_files"}],
            "edges": [],
        }
        request = glue_app.RunReferenceReq(published_version_id="ver_published")
        version_item = {
            "version_id": "ver_internal",
            "published_app_id": "app_finance",
            "workflow_definition": workflow,
        }
        job_context = {
            "job_root": tempfile.gettempdir(),
            "run_id": "job-1",
            "job_id": "job-1",
            "trace_id": "trace-1",
        }

        with patch.object(glue_app, "normalize_job_context", return_value=job_context), patch.object(
            glue_app, "attach_job_context", return_value={}
        ), patch.object(glue_app, "apply_quality_rule_set_to_params", return_value={}), patch.object(
            glue_app, "base_step_start_impl"
        ), patch.object(glue_app, "base_step_fail_impl"), patch.object(
            glue_app, "run_workflow_reference_v1", side_effect=capture_rust_request
        ):
            result = glue_app._run_workflow_definition_reference("job-1", request, version_item)

        self.assertFalse(result["ok"])
        self.assertEqual(captured["published_version_id"], "ver_published")
        self.assertNotIn("version_id", captured)


if __name__ == "__main__":
    unittest.main()

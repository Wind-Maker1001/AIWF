import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from aiwf.governance_workflow_apps import save_workflow_app
from aiwf.governance_workflow_versions import list_workflow_versions, save_workflow_version


ROOT = Path(__file__).resolve().parents[3]


class GovernancePersistenceContractTests(unittest.TestCase):
    def test_version_and_published_objects_match_their_json_schema_fields(self):
        with tempfile.TemporaryDirectory() as temp_dir, patch.dict(
            os.environ,
            {
                "AIWF_WORKFLOW_VERSION_STORE_PATH": str(Path(temp_dir) / "versions.json"),
                "AIWF_WORKFLOW_APP_STORE_PATH": str(Path(temp_dir) / "apps.json"),
            },
        ):
            version = save_workflow_version(
                {
                    "version_id": "version-1",
                    "workflow_definition": {
                        "workflow_id": "workflow-1",
                        "version": "1.0.0",
                        "nodes": [{"id": "input", "type": "ingest_files"}],
                        "edges": [],
                    },
                }
            )
            published = save_workflow_app(
                {
                    "app_id": "app-1",
                    "published_version_id": "version-1",
                    "params_schema": {},
                    "template_policy": {},
                }
            )

        version_schema = json.loads(
            (ROOT / "contracts" / "governance" / "workflow_version_snapshot.schema.json").read_text(encoding="utf-8")
        )
        published_schema = json.loads(
            (ROOT / "contracts" / "governance" / "workflow_published_object.schema.json").read_text(encoding="utf-8")
        )
        self.assertEqual(set(version_schema["required"]), set(version))
        self.assertEqual(set(published_schema["required"]), set(published))
        self.assertEqual(version_schema["properties"]["schema_version"]["const"], version["schema_version"])
        self.assertEqual(published_schema["properties"]["schema_version"]["const"], published["schema_version"])

    def test_version_store_rejects_unknown_schema_instead_of_loading_compatibly(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "versions.json"
            path.write_text('{"schema_version":"legacy","items":[]}', encoding="utf-8")
            with patch.dict(os.environ, {"AIWF_WORKFLOW_VERSION_STORE_PATH": str(path)}):
                with self.assertRaisesRegex(ValueError, "unsupported workflow version store schema_version"):
                    list_workflow_versions()


if __name__ == "__main__":
    unittest.main()

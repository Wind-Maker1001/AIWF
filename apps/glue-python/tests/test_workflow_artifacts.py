from __future__ import annotations

import hashlib
import tempfile
import unittest
from pathlib import Path

from aiwf.workflow_artifacts import workflow_final_artifact


def _sha256_file(path: str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class WorkflowArtifactTests(unittest.TestCase):
    def test_accepts_terminal_artifact_materialized_by_rust(self):
        with tempfile.TemporaryDirectory() as root:
            artifact_path = Path(root, "artifacts", "workflow_summary.md")
            artifact_path.parent.mkdir()
            artifact_path.write_text("# Result\n", encoding="utf-8")
            digest = _sha256_file(str(artifact_path))

            artifact = workflow_final_artifact(
                {
                    "artifact_id": "workflow_summary_001",
                    "kind": "md",
                    "path": str(artifact_path),
                    "sha256": digest,
                },
                job_root=root,
                sha256_file=_sha256_file,
            )

            self.assertEqual(artifact["sha256"], digest)
            self.assertEqual(artifact["artifact_id"], "workflow_summary_001")

    def test_rejects_artifact_outside_job_artifacts_directory(self):
        with tempfile.TemporaryDirectory() as root, tempfile.TemporaryDirectory() as outside:
            artifact_path = Path(outside, "unexpected.md")
            artifact_path.write_text("unexpected", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "artifacts_dir"):
                workflow_final_artifact(
                    {
                        "artifact_id": "unexpected",
                        "kind": "md",
                        "path": str(artifact_path),
                        "sha256": _sha256_file(str(artifact_path)),
                    },
                    job_root=root,
                    sha256_file=_sha256_file,
                )

    def test_rejects_declared_hash_mismatch(self):
        with tempfile.TemporaryDirectory() as root:
            artifact_path = Path(root, "artifacts", "workflow_summary.md")
            artifact_path.parent.mkdir()
            artifact_path.write_text("# Result\n", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "does not match"):
                workflow_final_artifact(
                    {
                        "artifact_id": "workflow_summary_001",
                        "kind": "md",
                        "path": str(artifact_path),
                        "sha256": "0" * 64,
                    },
                    job_root=root,
                    sha256_file=_sha256_file,
                )


if __name__ == "__main__":
    unittest.main()

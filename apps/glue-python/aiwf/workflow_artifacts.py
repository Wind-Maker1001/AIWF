from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any, Callable, Dict


_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")


def workflow_final_artifact(
    final_output: Dict[str, Any],
    *,
    job_root: str,
    sha256_file: Callable[[str], str],
) -> Dict[str, str]:
    """Validate Rust's terminal workflow artifact without rematerializing it in Glue."""
    artifact_id = str(final_output.get("artifact_id") or "").strip()
    kind = str(final_output.get("kind") or "").strip()
    raw_path = str(final_output.get("path") or "").strip()
    declared_sha256 = str(final_output.get("sha256") or "").strip().lower()
    if not artifact_id or not kind or not raw_path:
        raise RuntimeError("Rust terminal workflow output must declare artifact_id, kind, and path")
    if not job_root:
        raise RuntimeError("job_context.job_root is required to register a workflow artifact")

    artifact_path = Path(raw_path).resolve(strict=True)
    artifacts_root = (Path(job_root) / "artifacts").resolve(strict=False)
    try:
        artifact_path.relative_to(artifacts_root)
    except ValueError as exc:
        raise RuntimeError("Rust terminal workflow artifact must stay inside job_context.artifacts_dir") from exc
    if not artifact_path.is_file():
        raise RuntimeError(f"Rust terminal workflow artifact is not a file: {artifact_path}")

    actual_sha256 = str(sha256_file(os.fspath(artifact_path))).strip().lower()
    if not _SHA256_PATTERN.fullmatch(actual_sha256):
        raise RuntimeError("workflow artifact SHA-256 calculation returned an invalid digest")
    if declared_sha256 and declared_sha256 != actual_sha256:
        raise RuntimeError("Rust terminal workflow artifact SHA-256 does not match the materialized file")
    return {
        "artifact_id": artifact_id,
        "kind": kind,
        "path": os.fspath(artifact_path),
        "sha256": actual_sha256,
    }

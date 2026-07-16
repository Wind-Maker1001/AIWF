from __future__ import annotations

import os
from typing import Any, Callable, Dict, List, Optional

from aiwf.flow_context import normalize_job_context
from aiwf.flows.cleaning_flow_materialization import (
    materialize_local_outputs,
    materialize_office_outputs,
)
from aiwf.paths import resolve_bus_root, resolve_job_root


def resolve_base_url(s: Optional[Any], base: Optional[Any]) -> str:
    if s is not None and getattr(s, "base_url", None):
        return str(getattr(s, "base_url"))
    if base is not None and getattr(base, "base_url", None):
        return str(getattr(base, "base_url"))
    return "http://127.0.0.1:18080"


def prepare_job_layout(
    job_id: str,
    params: Dict[str, Any],
    *,
    ensure_dirs: Callable[..., Any],
) -> Dict[str, str]:
    bus_root = resolve_bus_root()
    job_context = normalize_job_context(
        job_id,
        params=params,
        job_context=params.get("job_context") if isinstance(params.get("job_context"), dict) else None,
    )
    job_root = job_context["job_root"]
    stage_dir = job_context["stage_dir"]
    artifacts_dir = job_context["artifacts_dir"]
    evidence_dir = job_context["evidence_dir"]
    ensure_dirs(stage_dir, artifacts_dir, evidence_dir)
    job_root_uri = os.path.join(job_root, "")
    input_uri = params.get("input_uri") or job_root_uri
    output_uri = params.get("output_uri") or job_root_uri
    return {
        "bus_root": bus_root,
        "job_root": job_root,
        "stage_dir": stage_dir,
        "artifacts_dir": artifacts_dir,
        "evidence_dir": evidence_dir,
        "input_uri": input_uri,
        "output_uri": output_uri,
    }


def prepare_local_clean_cache(
    params_effective: Dict[str, Any],
    job_root: str,
    *,
    load_raw_rows: Callable[..., Any],
    clean_rows: Callable[..., Any],
) -> Dict[str, Any]:
    raw_rows, source = load_raw_rows(params_effective, job_root)
    cleaned_local = clean_rows(raw_rows, params_effective)
    local_rows = cleaned_local["rows"]
    local_quality = cleaned_local["quality"]
    return {
        "raw_rows": raw_rows,
        "source": source,
        "local_rows": local_rows,
        "local_quality": local_quality,
        "local_execution": {
            "execution_mode": str(cleaned_local.get("execution_mode") or ""),
            "execution_audit": dict(cleaned_local.get("execution_audit") or {}),
            "eligibility_reason": str(cleaned_local.get("eligibility_reason") or ""),
            "execution_plan": "rust_row_transform",
            "execution_authority": "rust",
            "row_transform_engine": str(cleaned_local.get("row_transform_engine") or ""),
            "postprocess_engine": str(cleaned_local.get("postprocess_engine") or "none"),
            "quality_gate_engine": str(cleaned_local.get("quality_gate_engine") or ""),
            "materialization_engine": str(cleaned_local.get("materialization_engine") or "python"),
            "stage_provenance": list(cleaned_local.get("stage_provenance") or []),
            "profile_analysis": dict(cleaned_local.get("profile_analysis") or {}),
            "review_analysis": dict(cleaned_local.get("review_analysis") or {}),
            "header_mapping": list(cleaned_local.get("header_mapping") or []),
        },
    }

import os
import json
import re
import time
import traceback
import logging
import uuid
from typing import Any, Dict, Optional

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from aiwf import ingest
from aiwf.cleaning_spec_v2 import (
    CLEANING_SPEC_V2_CONTRACT,
    DEFAULT_HEADER_MAPPING_MODE,
    HEADER_MAPPING_MODE_VALUES,
    build_header_mapping,
    build_quality_decisions,
    candidate_profiles_from_headers,
    get_canonical_profile_registry,
    recommended_template_id_for_profile,
    reason_codes_from_quality_errors,
)
from aiwf.preprocess_evidence import analyze_debate_row_signals, analyze_debate_text_signals
from aiwf.quality_contract import header_mapping_runtime_info, normalize_value_for_field
from aiwf.runtime_catalog import get_runtime_catalog
from aiwf.dependency_status import dependency_status
from aiwf.flow_context import LegacyFlowPathParamsError, attach_job_context, normalize_job_context
from aiwf.paths import resolve_jobs_root
from aiwf.governance_quality_rule_sets import (
    QUALITY_RULE_SET_OWNER,
    QUALITY_RULE_SET_SCHEMA_VERSION,
    QUALITY_RULE_SET_STORE_SCHEMA_VERSION,
    apply_quality_rule_set_to_params,
    get_quality_rule_set,
    list_quality_rule_sets,
    remove_quality_rule_set,
    save_quality_rule_set,
)
from aiwf.flows.cleaning_reporting import QUALITY_SUMMARY_SCHEMA_VERSION
from aiwf.governance_workflow_sandbox_rules import (
    WORKFLOW_SANDBOX_RULE_OWNER,
    WORKFLOW_SANDBOX_RULE_SCHEMA_VERSION,
    WORKFLOW_SANDBOX_RULE_STORE_SCHEMA_VERSION,
    get_workflow_sandbox_rules,
    list_workflow_sandbox_rule_versions,
    rollback_workflow_sandbox_rule_version,
    set_workflow_sandbox_rules,
)
from aiwf.governance_workflow_sandbox_autofix import (
    WORKFLOW_SANDBOX_AUTOFIX_OWNER,
    WORKFLOW_SANDBOX_AUTOFIX_SCHEMA_VERSION,
    get_workflow_sandbox_autofix_state,
    list_workflow_sandbox_autofix_actions,
    save_workflow_sandbox_autofix_state,
)
from aiwf.governance_workflow_apps import (
    WORKFLOW_APP_OWNER,
    WORKFLOW_APP_SCHEMA_VERSION,
    WORKFLOW_APP_STORE_SCHEMA_VERSION,
    find_workflow_app_by_published_version_id,
    get_workflow_app,
    list_workflow_apps,
    save_workflow_app,
)
from aiwf.governance_workflow_versions import (
    WORKFLOW_VERSION_OWNER,
    WORKFLOW_VERSION_SCHEMA_VERSION,
    WORKFLOW_VERSION_STORE_SCHEMA_VERSION,
    compare_workflow_versions,
    get_workflow_version,
    list_workflow_versions,
    save_workflow_version,
)
from aiwf.governance_manual_reviews import (
    MANUAL_REVIEW_OWNER,
    MANUAL_REVIEW_QUEUE_STORE_SCHEMA_VERSION,
    MANUAL_REVIEW_SCHEMA_VERSION,
    enqueue_manual_reviews,
    filter_manual_review_history,
    list_manual_review_history,
    list_manual_reviews,
    submit_manual_review,
)
from aiwf.governance_run_baselines import (
    RUN_BASELINE_OWNER,
    RUN_BASELINE_SCHEMA_VERSION,
    RUN_BASELINE_STORE_SCHEMA_VERSION,
    get_run_baseline,
    list_run_baselines,
    save_run_baseline,
)
from aiwf.governance_surface import (
    GOVERNANCE_CONTROL_PLANE_ROLE,
    GOVERNANCE_CONTROL_PLANE_STATUS,
    GOVERNANCE_STATE_CONTROL_PLANE_OWNER,
    GOVERNANCE_SURFACE_META_ROUTE,
    GOVERNANCE_SURFACE_SCHEMA_VERSION,
    JOB_LIFECYCLE_CONTROL_PLANE_OWNER,
    OPERATOR_SEMANTICS_AUTHORITY_OWNER,
    WORKFLOW_AUTHORING_SURFACE_OWNER,
    build_governance_capability_map,
    build_governance_control_plane_boundary,
    list_governance_surface_entries,
)
from aiwf.governance_http import register_governance_routes
from aiwf.http_models import (
    CleaningPrecheckReq,
    IngestExtractReq,
    RunBaselineEnvelope,
    RunReferenceReq,
)
from aiwf.workflow_error_contracts import (
    NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY,
)
from aiwf.workflow_validation_client import (
    WORKFLOW_VALIDATION_UNAVAILABLE_CODE,
    WorkflowValidationFailure,
    WorkflowValidationUnavailable,
    validate_workflow_definition_authoritatively,
)
from aiwf.generated.accel_rust_api_client import (
    DEFAULT_BASE_URL as ACCEL_DEFAULT_BASE_URL,
    run_workflow_reference_v1,
)
from aiwf.flows.cleaning_precheck import run_cleaning_precheck
from aiwf.flows.cleaning_runtime_support import sha256_file
from aiwf.flows.cleaning_transport import (
    base_artifact_upsert_impl,
    base_step_done_impl,
    base_step_fail_impl,
    base_step_start_impl,
    headers_from_params_impl,
)
from aiwf.workflow_artifacts import workflow_final_artifact


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
log = logging.getLogger("glue")


class Settings(BaseModel):
    base_url: str = Field(default_factory=lambda: os.getenv("AIWF_BASE_URL", "http://127.0.0.1:18080"))
    jobs_root: str = Field(default_factory=resolve_jobs_root)
    api_key: Optional[str] = Field(default_factory=lambda: os.getenv("AIWF_API_KEY"))
    timeout_seconds: float = Field(default_factory=lambda: float(os.getenv("AIWF_HTTP_TIMEOUT", "30")))


settings = Settings()
runtime_catalog = get_runtime_catalog()

WORKFLOW_GRAPH_CONTRACT_AUTHORITY = "contracts/workflow/workflow.schema.json"
INGEST_EXTRACT_CONTRACT_AUTHORITY = "contracts/glue/ingest_extract.schema.json"
CLEANING_PRECHECK_CONTRACT_AUTHORITY = "contracts/glue/cleaning_precheck.schema.json"
WORKFLOW_GRAPH_ERROR_CODE = "workflow_graph_invalid"
GOVERNANCE_VALIDATION_ERROR_CODE = "governance_validation_invalid"


def _build_validation_error_item(
    *,
    message: str,
    path: str = "",
    code: str = "validation_error",
) -> dict[str, str]:
    return {
        "path": str(path or "").strip(),
        "code": str(code or "validation_error").strip() or "validation_error",
        "message": str(message or "").strip(),
    }


def _coerce_validation_error_items(
    items: Optional[list[dict[str, Any]]] = None,
    *,
    fallback_message: str = "",
    fallback_path: str = "",
    fallback_code: str = "validation_error",
) -> list[dict[str, str]]:
    normalized: list[dict[str, str]] = []
    for item in items or []:
        if not isinstance(item, dict):
            continue
        normalized.append(
            _build_validation_error_item(
                message=str(item.get("message") or ""),
                path=str(item.get("path") or ""),
                code=str(item.get("code") or "validation_error"),
            )
        )
    if normalized:
        return normalized
    if str(fallback_message or "").strip():
        return [
            _build_validation_error_item(
                message=fallback_message,
                path=fallback_path,
                code=fallback_code,
            )
        ]
    return []


def _workflow_graph_error_response(
    provider: str,
    scope: str,
    exc: ValueError,
    *,
    error_items: Optional[list[dict[str, Any]]] = None,
    fallback_path: str = "",
    fallback_code: str = "validation_error",
) -> JSONResponse:
    message = str(exc)
    return JSONResponse(
        status_code=400,
        content={
            "ok": False,
            "provider": provider,
            "error": message,
            "error_code": WORKFLOW_GRAPH_ERROR_CODE,
            "error_scope": scope,
            "graph_contract": WORKFLOW_GRAPH_CONTRACT_AUTHORITY,
            "error_item_contract": NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY,
            "error_items": _coerce_validation_error_items(
                error_items,
                fallback_message=message,
                fallback_path=fallback_path,
                fallback_code=fallback_code,
            ),
        },
    )


def _workflow_graph_validation_failure_response(
    provider: str,
    scope: str,
    exc: WorkflowValidationFailure,
) -> JSONResponse:
    return JSONResponse(
        status_code=400,
        content={
            "ok": False,
            "provider": provider,
            "error": str(exc),
            "error_code": WORKFLOW_GRAPH_ERROR_CODE,
            "error_scope": scope,
            "graph_contract": str(exc.graph_contract or WORKFLOW_GRAPH_CONTRACT_AUTHORITY),
            "error_item_contract": str(exc.error_item_contract or NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY),
            "error_items": list(exc.error_items or []),
            "notes": list(exc.notes or []),
        },
    )


def _workflow_validation_unavailable_response(
    provider: str,
    scope: str,
    exc: WorkflowValidationUnavailable,
) -> JSONResponse:
    return JSONResponse(
        status_code=503,
        content={
            "ok": False,
            "provider": provider,
            "error": str(exc),
            "error_code": WORKFLOW_VALIDATION_UNAVAILABLE_CODE,
            "error_scope": scope,
        },
    )


def _governance_validation_error_response(
    provider: str,
    scope: str,
    exc: ValueError,
    *,
    error_items: Optional[list[dict[str, Any]]] = None,
    fallback_path: str = "",
    fallback_code: str = "validation_error",
) -> JSONResponse:
    message = str(exc)
    return JSONResponse(
        status_code=400,
        content={
            "ok": False,
            "provider": provider,
            "error": message,
            "error_code": GOVERNANCE_VALIDATION_ERROR_CODE,
            "error_scope": scope,
            "error_item_contract": NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY,
            "error_items": _coerce_validation_error_items(
                error_items,
                fallback_message=message,
                fallback_path=fallback_path,
                fallback_code=fallback_code,
            ),
        },
    )


def _debug_errors_enabled() -> bool:
    env_mode = str(os.getenv("AIWF_ENV") or "").strip().lower()
    if env_mode in {"prod", "production"} or str(os.getenv("AIWF_RELEASE") or "").strip() == "1":
        return False
    v = str(os.getenv("AIWF_DEBUG_ERRORS") or os.getenv("AIWF_DEBUG") or "").strip().lower()
    return v in {"1", "true", "yes", "on"}


def _resolve_published_version_id(req: RunReferenceReq) -> str:
    forbidden = []
    extras = req.model_extra if isinstance(getattr(req, "model_extra", None), dict) else {}
    for key in ("version_id", "flow", "graph", "workflow_definition"):
        if key in extras:
            forbidden.append(key)
    if forbidden:
        raise ValueError("run-reference legacy field not accepted: " + ", ".join(forbidden) + "; use published_version_id")
    published_version_id = str(req.published_version_id or "").strip().lower()
    if not published_version_id:
        raise ValueError("published_version_id is required")
    return published_version_id


def _resolve_reference_version_item(req: RunReferenceReq) -> tuple[str, Dict[str, Any]]:
    published_version_id = _resolve_published_version_id(req)
    published_app = find_workflow_app_by_published_version_id(published_version_id)
    if published_app is None:
        raise ValueError(f"unknown published workflow reference: {published_version_id}")
    item = get_workflow_version(published_version_id)
    if item is None:
        raise ValueError(f"published workflow version missing: {published_version_id}")
    workflow_definition = item.get("workflow_definition")
    if not isinstance(workflow_definition, dict):
        raise ValueError(f"workflow version workflow_definition missing: {published_version_id}")
    validated = validate_workflow_definition_authoritatively(
        workflow_definition,
        accel_url=str(os.getenv("AIWF_ACCEL_URL") or "").strip(),
        allow_version_migration=False,
        require_non_empty_nodes=False,
        validation_scope="run",
    )
    normalized_workflow_definition = validated.get("normalized_workflow_definition")
    if not isinstance(normalized_workflow_definition, dict):
        raise ValueError(f"workflow version workflow_definition invalid: {published_version_id}")
    normalized_item = dict(item)
    normalized_item["workflow_definition"] = normalized_workflow_definition
    normalized_item["published_app_id"] = str(published_app.get("app_id") or "")
    if validated.get("notes"):
        normalized_item["workflow_definition_notes"] = list(validated.get("notes") or [])
    return published_version_id, normalized_item


def _canonicalize_workflow_reference_response(
    payload: Dict[str, Any],
    *,
    workflow_definition: Optional[Dict[str, Any]] = None,
    version_id: str = "",
    published_version_id: str = "",
) -> Dict[str, Any]:
    source = dict(payload or {})
    candidate_definition = (
        source.get("workflow_definition")
        if isinstance(source.get("workflow_definition"), dict)
        else (
            source.get("workflow")
            if isinstance(source.get("workflow"), dict)
            else (
                workflow_definition
                if isinstance(workflow_definition, dict)
                else None
            )
        )
    )
    if isinstance(candidate_definition, dict):
        source["workflow_definition"] = json.loads(json.dumps(candidate_definition, ensure_ascii=False))
    source.pop("workflow", None)
    if version_id:
        source.setdefault("version_id", version_id)
    if published_version_id or version_id:
        source.setdefault("published_version_id", published_version_id or version_id)
    source.setdefault("workflow_definition_source", "version_reference")
    return source


def _run_workflow_definition_reference(job_id: str, req: RunReferenceReq, version_item: Dict[str, Any]):
    workflow_definition = version_item.get("workflow_definition") if isinstance(version_item.get("workflow_definition"), dict) else {}
    workflow_id = str(workflow_definition.get("workflow_id") or "").strip().lower()
    if not workflow_id:
        raise ValueError(f"workflow version workflow_definition invalid: {str(version_item.get('version_id') or '')}")
    version_id = str(version_item.get("version_id") or "").strip()
    published_version_id = str(req.published_version_id or "").strip().lower()
    published_app_id = str(version_item.get("published_app_id") or "").strip()
    normalized_context = normalize_job_context(
        job_id,
        params=req.params,
        job_context=req.job_context,
    )
    params_obj = attach_job_context(
        req.params,
        job_context=normalized_context,
        trace_id=req.trace_id,
    )
    requested_quality_rule_set_id = str(req.quality_rule_set_id or "").strip()
    if requested_quality_rule_set_id:
        params_obj["quality_rule_set_id"] = requested_quality_rule_set_id
    params_obj = apply_quality_rule_set_to_params(params_obj)
    params_obj["workflow_reference"] = {
        "version_id": version_id,
        "published_version_id": published_version_id,
        "workflow_definition_source": "version_reference",
        "published_app_id": published_app_id,
    }
    headers = headers_from_params_impl(params_obj, env_api_key=settings.api_key)
    input_uri = params_obj.get("input_uri") or os.path.join(normalized_context["job_root"], "")
    output_uri = params_obj.get("output_uri") or os.path.join(normalized_context["job_root"], "")
    started_at = time.time()
    base_step_start_impl(
        base_url=settings.base_url,
        job_id=job_id,
        step_id=workflow_id,
        actor=req.actor,
        ruleset_version=req.ruleset_version,
        input_uri=input_uri,
        output_uri=output_uri,
        params=params_obj,
        headers=headers,
    )
    rust_out = run_workflow_reference_v1(
        {
            "workflow_definition": workflow_definition,
            "version_id": version_id,
            "published_version_id": published_version_id,
            "job_id": job_id,
            "actor": req.actor,
            "ruleset_version": req.ruleset_version,
            "trace_id": str(req.trace_id or ""),
            "run_id": job_id,
            "job_context": normalized_context,
            "params": params_obj,
        },
        base_url=str(os.getenv("AIWF_ACCEL_URL") or "").strip() or ACCEL_DEFAULT_BASE_URL,
        timeout=60.0,
    )
    if not rust_out.get("ok"):
        base_step_fail_impl(
            base_url=settings.base_url,
            job_id=job_id,
            step_id=workflow_id,
            actor=req.actor,
            error=str(rust_out.get("error") or "workflow reference execution failed"),
            headers=headers,
        )
        return _canonicalize_workflow_reference_response(
            rust_out,
            workflow_definition=workflow_definition,
            version_id=version_id,
            published_version_id=published_version_id,
        )

    execution = rust_out.get("execution") if isinstance(rust_out.get("execution"), dict) else {}
    final_output = rust_out.get("final_output") if isinstance(rust_out.get("final_output"), dict) else {}
    try:
        artifact = workflow_final_artifact(
            final_output,
            job_root=normalized_context["job_root"],
            sha256_file=sha256_file,
        )
        base_artifact_upsert_impl(
            base_url=settings.base_url,
            job_id=job_id,
            actor=req.actor,
            artifact_id=artifact["artifact_id"],
            kind=artifact["kind"],
            path=artifact["path"],
            sha256=artifact["sha256"],
            extra_json=None,
            headers=headers,
        )
    except Exception as exc:
        base_step_fail_impl(
            base_url=settings.base_url,
            job_id=job_id,
            step_id=workflow_id,
            actor=req.actor,
            error=str(exc),
            headers=headers,
        )
        raise
    base_step_done_impl(
        base_url=settings.base_url,
        job_id=job_id,
        step_id=workflow_id,
        actor=req.actor,
        output_hash=artifact["sha256"],
        headers=headers,
    )
    result = {
        "ok": True,
        "job_id": job_id,
        "output_hash": artifact["sha256"],
        "seconds": round(time.time() - started_at, 3),
        "artifacts": [artifact],
        "runtime": {"execution_authority": "rust"},
        "version_id": version_id,
        "published_version_id": published_version_id,
        "workflow_definition_source": "version_reference",
        "workflow_id": workflow_id,
        "published_app_id": published_app_id,
        "execution": execution,
        "final_output": final_output,
        "operator": str(rust_out.get("operator") or "workflow_reference_run_v1"),
    }
    return _canonicalize_workflow_reference_response(
        result,
        workflow_definition=workflow_definition,
        version_id=version_id,
        published_version_id=published_version_id,
    )


def _run_workflow_reference(job_id: str, req: RunReferenceReq):
    _version_id, version_item = _resolve_reference_version_item(req)
    return _run_workflow_definition_reference(job_id, req, version_item)


app = FastAPI(
    title="AIWF Glue Python API",
    version="0.1.0",
    openapi_version="3.1.0",
    generate_unique_id_function=lambda route: route.name,
)


@app.get("/health")
def health():
    return {
        "ok": True,
        "release_version": os.getenv("AIWF_RELEASE_VERSION", "0.1.0"),
        "contract_version": os.getenv("AIWF_CONTRACT_VERSION", "workflow.v1"),
        "dependencies": dependency_status(),
        "ingest_sidecar": {
            "extract_route": "/ingest/extract",
            "contract": INGEST_EXTRACT_CONTRACT_AUTHORITY,
            "supported_modalities": ["txt", "docx", "pdf", "xlsx"],
        },
    }


@app.get("/capabilities")
def capabilities():
    caps = runtime_catalog.capabilities()
    caps["ingest_sidecar"] = {
        "extract_route": "/ingest/extract",
        "contract": INGEST_EXTRACT_CONTRACT_AUTHORITY,
        "supported_modalities": ["txt", "docx", "pdf", "xlsx"],
        "header_mapping_modes": list(HEADER_MAPPING_MODE_VALUES),
        "default_header_mapping_mode": DEFAULT_HEADER_MAPPING_MODE,
        "auto_header_mapping_inputs": ["xlsx", "pdf"],
    }
    caps["cleaning_spec_v2"] = {
        "contract": CLEANING_SPEC_V2_CONTRACT,
        "profiles": sorted(get_canonical_profile_registry().keys()),
        "preprocess_options": {
            "external_enrichment_mode": ["off", "private", "public", "auto"],
            "document_parse_backend": ["auto", "local", "azure_docintelligence"],
            "citation_parse_backend": ["auto", "regex", "grobid"],
            "url_metadata_enrichment": "boolean",
        },
    }
    caps["cleaning_runtime"] = {
        "quality_rule_set_id_supported": True,
        "quality_rule_set_merge_scope": "quality_rules_only",
        "quality_summary_schema_version": QUALITY_SUMMARY_SCHEMA_VERSION,
        "cleaning_precheck_route": "/cleaning/precheck",
        "cleaning_precheck_contract": CLEANING_PRECHECK_CONTRACT_AUTHORITY,
        "cleaning_precheck_actions": ["allow", "warn", "block"],
        "quality_summary_artifacts": ["quality_summary_json", "rejections_jsonl"],
        "row_transform_primary_engine": "transform_rows_v3",
        "postprocess_primary_engine": "postprocess_rows_v1",
        "quality_gate_primary_engine": "quality_check_v2",
        "published_stage_operators": ["transform_rows_v3", "postprocess_rows_v1", "quality_check_v2"],
        "preprocess_stage_plan_schema_version": "preprocess_stage_plan.v1",
        "external_enrichment_modes": ["off", "private", "public", "auto"],
        "document_parse_backends": ["auto", "local", "azure_docintelligence"],
        "citation_parse_backends": ["auto", "regex", "grobid"],
        "url_metadata_enrichment_profile_defaults": {"debate_evidence": True},
    }
    caps["cleaning_precheck"] = {
        "route": "/cleaning/precheck",
        "contract": CLEANING_PRECHECK_CONTRACT_AUTHORITY,
        "actions": ["allow", "warn", "block"],
    }
    caps["governance"] = build_governance_capability_map()
    caps["governance_surface"] = {
        "schema_version": GOVERNANCE_SURFACE_SCHEMA_VERSION,
        "status": GOVERNANCE_CONTROL_PLANE_STATUS,
        "control_plane_role": GOVERNANCE_CONTROL_PLANE_ROLE,
        "items": list_governance_surface_entries(),
    }
    caps["control_plane_boundary"] = build_governance_control_plane_boundary()
    return {"ok": True, "capabilities": caps}


@app.get(GOVERNANCE_SURFACE_META_ROUTE)
def governance_control_plane_meta():
    return {
        "ok": True,
        "boundary": build_governance_control_plane_boundary(),
    }


def _build_header_sample_values(
    header_labels: list[str],
    rows: list[dict[str, Any]],
    sheet_frames: list[dict[str, Any]],
) -> dict[str, list[Any]]:
    samples: dict[str, list[Any]] = {str(label): [] for label in header_labels if str(label).strip()}
    if sheet_frames:
        for frame in sheet_frames:
            if not isinstance(frame, dict):
                continue
            raw_headers = frame.get("header_labels") if isinstance(frame.get("header_labels"), list) else []
            columns = frame.get("columns") if isinstance(frame.get("columns"), list) else []
            sheet_name = str(frame.get("sheet_name") or "").strip()
            matching_rows = [
                row
                for row in rows
                if isinstance(row, dict) and (not sheet_name or str(row.get("sheet_name") or "").strip() == sheet_name)
            ]
            for index, raw_header in enumerate(raw_headers):
                raw_text = str(raw_header).strip()
                if not raw_text:
                    continue
                column = str(columns[index] or "").strip() if index < len(columns) else ""
                bucket = samples.setdefault(raw_text, [])
                for row in matching_rows:
                    value = row.get(column) if column else row.get(raw_text)
                    if value in {None, ""} or not str(value).strip():
                        continue
                    bucket.append(value)
                    if len(bucket) >= 10:
                        break
    for raw_header in list(samples.keys()):
        if len(samples[raw_header]) >= 10:
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            value = row.get(raw_header)
            if value in {None, ""} or not str(value).strip():
                continue
            samples[raw_header].append(value)
            if len(samples[raw_header]) >= 10:
                break
    return samples


def _looks_numericish_text(value: Any) -> bool:
    text = str(value or "").strip()
    if not text:
        return False
    compact = re.sub(r"\s+", "", text)
    if re.fullmatch(r"[\d,.\-+/%()]+", compact):
        return True
    if re.fullmatch(r"\d{4}[-/年.]\d{1,2}[-/月.]\d{1,2}(日)?", compact):
        return True
    return False


def _recover_table_cells_from_blocks(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    text_blocks = [
        block
        for block in blocks
        if isinstance(block, dict)
        and str(block.get("text") or "").strip()
        and str(block.get("block_type") or "text") != "figure"
    ]
    if len(text_blocks) < 4:
        return []
    sorted_blocks = sorted(
        text_blocks,
        key=lambda block: (
            int((block.get("bbox") or [0, 0, 0, 0])[1]),
            int((block.get("bbox") or [0, 0, 0, 0])[0]),
        ),
    )
    row_clusters: list[list[dict[str, Any]]] = []
    for block in sorted_blocks:
        bbox = list(block.get("bbox") or [0, 0, 0, 0])
        top = int(bbox[1]) if len(bbox) >= 2 else 0
        bottom = int(bbox[3]) if len(bbox) >= 4 else top
        height = max(1, bottom - top)
        matched_cluster: Optional[list[dict[str, Any]]] = None
        for cluster in row_clusters:
            sample_bbox = list(cluster[0].get("bbox") or [0, 0, 0, 0])
            sample_top = int(sample_bbox[1]) if len(sample_bbox) >= 2 else 0
            sample_bottom = int(sample_bbox[3]) if len(sample_bbox) >= 4 else sample_top
            tolerance = max(12, int(max(height, sample_bottom - sample_top) * 0.7))
            if abs(top - sample_top) <= tolerance:
                matched_cluster = cluster
                break
        if matched_cluster is None:
            row_clusters.append([block])
        else:
            matched_cluster.append(block)
    candidate_rows = [sorted(cluster, key=lambda block: int((block.get("bbox") or [0, 0, 0, 0])[0])) for cluster in row_clusters]
    candidate_rows = [cluster for cluster in candidate_rows if len(cluster) >= 2]
    if len(candidate_rows) < 2:
        return []
    cells: list[dict[str, Any]] = []
    for row_index, cluster in enumerate(candidate_rows, start=1):
        for col_index, block in enumerate(cluster, start=1):
            cells.append(
                {
                    "cell_id": f"{str(block.get('block_id') or f'blk_{row_index}_{col_index}')}_{row_index}_{col_index}",
                    "row": row_index,
                    "col": col_index,
                    "text": str(block.get("text") or "").strip(),
                    "bbox": list(block.get("bbox") or [0, 0, 0, 0]),
                    "source_path": str(block.get("source_path") or ""),
                }
            )
    return cells if len(cells) >= 4 else []


def _recover_inline_table_cells_from_blocks(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    cells: list[dict[str, Any]] = []
    row_offset = 0
    header_width_hint: Optional[int] = None
    for block in blocks:
        if not isinstance(block, dict):
            continue
        text = str(block.get("text") or "").strip()
        normalized_text = (
            text.replace("\t", "|")
            .replace("｜", "|")
            .replace("¦", "|")
            .replace("丨", "|")
            .replace("ح", "|")
        )
        if "|" not in normalized_text:
            continue
        lines = [line.strip() for line in normalized_text.splitlines() if line.strip()]
        if len(lines) < 2:
            flat_parts = [part.strip() for part in normalized_text.split("|") if part.strip()]
            if len(flat_parts) < 2:
                continue
            if header_width_hint is None and not any(_looks_numericish_text(part) for part in flat_parts):
                header_width_hint = len(flat_parts)
                lines = [" | ".join(flat_parts)]
            elif header_width_hint is not None and len(flat_parts) >= header_width_hint:
                width = header_width_hint
                lines = [
                    " | ".join(flat_parts[index : index + width])
                    for index in range(0, len(flat_parts), width)
                    if len(flat_parts[index : index + width]) == width
                ]
            else:
                first_numeric = next((index for index, part in enumerate(flat_parts) if _looks_numericish_text(part)), -1)
                if first_numeric >= 2 and len(flat_parts) >= first_numeric * 2:
                    width = first_numeric
                    header_width_hint = width
                    lines = [
                        " | ".join(flat_parts[index : index + width])
                        for index in range(0, len(flat_parts), width)
                        if len(flat_parts[index : index + width]) == width
                    ]
                else:
                    continue
        for row_index, line in enumerate(lines, start=1):
            effective_row = row_offset + row_index
            parts = [part.strip() for part in line.split("|") if part.strip()]
            if len(parts) < 2:
                continue
            for col_index, cell_text in enumerate(parts, start=1):
                cells.append(
                    {
                        "cell_id": f"{str(block.get('block_id') or 'blk')}_{effective_row}_{col_index}",
                        "row": effective_row,
                        "col": col_index,
                        "text": cell_text,
                        "bbox": list(block.get("bbox") or [0, 0, 0, 0]),
                        "source_path": str(block.get("source_path") or ""),
                    }
                )
        row_offset += len(lines)
    return cells if len(cells) >= 4 else []


def _recover_tabular_context_from_table_cells(table_cells: list[dict[str, Any]]) -> Optional[dict[str, Any]]:
    grouped: dict[int, dict[int, str]] = {}
    for cell in table_cells:
        if not isinstance(cell, dict):
            continue
        try:
            row_index = int(cell.get("row") or 0)
            col_index = int(cell.get("col") or 0)
        except Exception:
            continue
        if row_index <= 0 or col_index <= 0:
            continue
        text = str(cell.get("text") or "").strip()
        if not text:
            continue
        grouped.setdefault(row_index, {})
        grouped[row_index][col_index] = text
    if len(grouped) < 2:
        return None
    candidate_rows = sorted(grouped.items(), key=lambda item: item[0])
    header_row_index: Optional[int] = None
    for row_index, cols in candidate_rows:
        ordered = [text for _col, text in sorted(cols.items()) if str(text).strip()]
        if len(ordered) < 2:
            continue
        numericish = sum(1 for text in ordered if _looks_numericish_text(text))
        text_ratio = (len(ordered) - numericish) / max(1, len(ordered))
        numeric_ratio = numericish / max(1, len(ordered))
        if text_ratio >= 0.6 and numeric_ratio <= 0.4:
            header_row_index = row_index
            break
    if header_row_index is None:
        fallback = next((row_index for row_index, cols in candidate_rows if len(cols) >= 2), None)
        if fallback is None:
            return None
        header_row_index = fallback
    header_cols = sorted(grouped.get(header_row_index, {}).items(), key=lambda item: item[0])
    header_labels = [str(text).strip() for _col, text in header_cols if str(text).strip()]
    if len(header_labels) < 2:
        return None
    sample_values_by_header: dict[str, list[Any]] = {header: [] for header in header_labels}
    column_map = {col: header for col, header in header_cols if str(header).strip()}
    data_rows: list[dict[str, Any]] = []
    for row_index, cols in candidate_rows:
        if row_index <= header_row_index:
            continue
        row_payload: dict[str, Any] = {}
        for col, header in column_map.items():
            value = str(cols.get(col) or "").strip()
            if not value:
                continue
            row_payload[header] = value
            bucket = sample_values_by_header.setdefault(header, [])
            if len(bucket) < 10:
                bucket.append(value)
        if row_payload:
            data_rows.append(row_payload)
    return {
        "header_labels": header_labels,
        "sample_values_by_header": sample_values_by_header,
        "header_row_index": header_row_index,
        "data_rows": data_rows,
    }


def _extract_text_fragments(rows: list[dict[str, Any]], meta: Dict[str, Any]) -> list[str]:
    seen: set[str] = set()
    texts: list[str] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        text = str(row.get("text") or "").strip()
        if text and text not in seen:
            seen.add(text)
            texts.append(text)
    blocks = meta.get("image_blocks") if isinstance(meta.get("image_blocks"), list) else []
    for block in blocks:
        if not isinstance(block, dict):
            continue
        text = str(block.get("text") or "").strip()
        if text and text not in seen:
            seen.add(text)
            texts.append(text)
    return texts


def _stable_text_signal(texts: list[str]) -> bool:
    non_empty = [text for text in texts if str(text).strip()]
    if len(non_empty) < 2:
        return False
    avg_length = sum(len(text) for text in non_empty) / max(1, len(non_empty))
    if len(non_empty) >= 3:
        return avg_length >= 20.0
    total_length = sum(len(text) for text in non_empty)
    debate_like = any(
        bool(signal.get("speaker_signal"))
        or bool(signal.get("stance_signal"))
        or bool(signal.get("source_ref_signal"))
        or bool(signal.get("quote_signal"))
        for signal in (analyze_debate_text_signals(text) for text in non_empty)
    )
    return debate_like and total_length >= 80


def _detect_structure(rows: list[dict[str, Any]], meta: Dict[str, Any]) -> str:
    sheet_frames = meta.get("sheet_frames") if isinstance(meta.get("sheet_frames"), list) else []
    table_cells = meta.get("table_cells") if isinstance(meta.get("table_cells"), list) else []
    has_tabular = bool(sheet_frames) or _recover_tabular_context_from_table_cells(table_cells) is not None
    texts = _extract_text_fragments(rows, meta)
    has_stable_text = _stable_text_signal(texts)
    if has_tabular and has_stable_text:
        return "mixed"
    if has_tabular:
        return "tabular"
    if has_stable_text:
        return "text"
    return "unknown"


def _merge_candidate_profiles(
    primary: list[dict[str, Any]],
    secondary: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    for item in primary + secondary:
        if not isinstance(item, dict):
            continue
        profile = str(item.get("profile") or "").strip()
        if not profile:
            continue
        existing = merged.get(profile)
        if existing is None:
            merged[profile] = dict(item)
            continue
        matched_fields = {
            str(field)
            for field in existing.get("matched_fields", [])
            if str(field).strip()
        }
        matched_fields.update(str(field) for field in item.get("matched_fields", []) if str(field).strip())
        best = dict(existing)
        if float(item.get("score") or 0.0) > float(existing.get("score") or 0.0):
            best.update(item)
        best["matched_fields"] = sorted(matched_fields)
        best["recommended"] = bool(existing.get("recommended")) or bool(item.get("recommended"))
        if not str(best.get("recommended_template_id") or "").strip():
            best["recommended_template_id"] = str(item.get("recommended_template_id") or "")
        signal_sources = {
            str(existing.get("signal_source") or "").strip(),
            str(item.get("signal_source") or "").strip(),
        }
        signal_sources.discard("")
        best["signal_source"] = "+".join(sorted(signal_sources)) if signal_sources else ""
        merged[profile] = best
    values = list(merged.values())
    values.sort(key=lambda item: (-float(item.get("score", 0.0)), -int(item.get("required_hits", 0)), str(item.get("profile") or "")))
    return values


def _content_candidate_profiles(rows: list[dict[str, Any]], meta: Dict[str, Any], req: IngestExtractReq) -> list[dict[str, Any]]:
    canonical_profile = str(req.canonical_profile or "").strip().lower()
    texts = [text for text in _extract_text_fragments(rows, meta) if str(text).strip()]
    if not texts:
        return []
    if canonical_profile and canonical_profile != "debate_evidence":
        return []
    claim_text_signal = _stable_text_signal(texts)
    url_signal = any(re.search(r"https?://|www\.", text, flags=re.I) for text in texts)
    speaker_signal = any(re.match(r"^[A-Za-z\u4e00-\u9fff0-9_]{1,24}[:：]", text) for text in texts[:10])
    signal_rows = [analyze_debate_text_signals(text) for text in texts[:12]]
    url_signal = any(bool(item.get("source_ref_signal")) for item in signal_rows)
    speaker_signal = any(bool(item.get("speaker_signal")) for item in signal_rows)
    stance_signal = any(bool(item.get("stance_signal")) for item in signal_rows)
    quote_signal = any(bool(item.get("quote_signal")) for item in signal_rows)
    signal_counts = {
        "speaker_prefix": sum(1 for item in signal_rows if bool(item.get("speaker_signal"))),
        "stance_marker": sum(1 for item in signal_rows if bool(item.get("stance_signal"))),
        "source_reference": sum(1 for item in signal_rows if bool(item.get("source_ref_signal"))),
        "quote_block": sum(1 for item in signal_rows if bool(item.get("quote_signal"))),
    }
    signal_hit_labels = [label for label, count in signal_counts.items() if int(count) > 0]
    if signal_hit_labels:
        signal_reason = "debate evidence signals found: " + "; ".join(
            f"{label} {signal_counts[label]}/{len(signal_rows)}" for label in signal_hit_labels
        )
    else:
        signal_reason = "no explicit debate evidence signals found in source text"
    supporting_signal = speaker_signal or stance_signal or url_signal or quote_signal
    explicit_debate = canonical_profile == "debate_evidence"
    if not explicit_debate and not supporting_signal:
        return []
    matched_fields: list[str] = []
    if claim_text_signal or explicit_debate:
        matched_fields.append("claim_text")
    if url_signal:
        matched_fields.append("source_url")
    if speaker_signal:
        matched_fields.append("speaker")
    if stance_signal:
        matched_fields.append("stance")
    if quote_signal:
        matched_fields.append("quote_text")
    if not matched_fields:
        return []
    required_total = 2 if (claim_text_signal or explicit_debate) else 1
    required_hits = 0
    if claim_text_signal or explicit_debate:
        required_hits += 1
    if supporting_signal:
        required_hits += 1
    required_coverage = round(required_hits / max(1, required_total), 6)
    confidence = round(min(0.98, 0.8 + max(0, len(matched_fields) - 1) * 0.045), 6)
    return [
        {
            "profile": "debate_evidence",
            "score": confidence,
            "required_hits": required_hits,
            "required_total": required_total,
            "avg_confidence": confidence,
            "required_coverage": 1.0 if explicit_debate else required_coverage,
            "recommended": True,
            "recommended_template_id": recommended_template_id_for_profile("debate_evidence"),
            "signal_source": "content",
            "matched_fields": matched_fields,
            "signal_counts": signal_counts,
            "signal_hit_summary": {
                "input_text_count": len(signal_rows),
                "hit_labels": signal_hit_labels,
                "recommendation_reason": signal_reason,
            },
        }
    ]


def _resolved_profile_for_tabular_metrics(
    req: IngestExtractReq,
    candidate_profiles: list[dict[str, Any]],
) -> str:
    canonical_profile = str(req.canonical_profile or "").strip().lower()
    if canonical_profile:
        return canonical_profile
    recommended = next(
        (
            item
            for item in candidate_profiles
            if isinstance(item, dict) and bool(item.get("recommended")) and str(item.get("profile") or "").strip()
        ),
        {},
    )
    return str(recommended.get("profile") or "").strip().lower()


def _derive_tabular_quality_metrics(
    *,
    req: IngestExtractReq,
    header_mapping: list[dict[str, Any]],
    candidate_profiles: list[dict[str, Any]],
    tabular_context: Optional[dict[str, Any]],
) -> dict[str, Any]:
    if not isinstance(tabular_context, dict):
        return {}
    profile_name = _resolved_profile_for_tabular_metrics(req, candidate_profiles)
    profile = get_canonical_profile_registry().get(profile_name) if profile_name else None
    if not isinstance(profile, dict):
        return {}
    data_rows = tabular_context.get("data_rows") if isinstance(tabular_context.get("data_rows"), list) else []
    if not data_rows:
        return {}
    raw_to_canonical = {
        str(item.get("raw_header") or "").strip(): str(item.get("canonical_field") or "").strip()
        for item in header_mapping
        if isinstance(item, dict)
        and str(item.get("raw_header") or "").strip()
        and str(item.get("canonical_field") or "").strip()
    }
    structured_rows: list[dict[str, Any]] = []
    for row in data_rows:
        if not isinstance(row, dict):
            continue
        payload: dict[str, Any] = {}
        for raw_header, value in row.items():
            canonical_field = raw_to_canonical.get(str(raw_header).strip())
            if canonical_field:
                payload[canonical_field] = value
        if payload:
            structured_rows.append(payload)
    if not structured_rows:
        return {}
    required_fields = [str(item) for item in (profile.get("required_fields") or []) if str(item).strip()]
    numeric_fields = [str(item) for item in (profile.get("numeric_fields") or []) if str(item).strip()]
    date_fields = [str(item) for item in (profile.get("date_fields") or []) if str(item).strip()]
    missing_cells = 0
    required_missing: dict[str, int] = {}
    for field in required_fields:
        missing = sum(1 for row in structured_rows if row.get(field) in {None, ""} or not str(row.get(field)).strip())
        required_missing[field] = missing
        missing_cells += missing
    required_total = len(structured_rows) * len(required_fields)
    numeric_total = 0
    numeric_parsed = 0
    for field in numeric_fields:
        for row in structured_rows:
            value = row.get(field)
            if value in {None, ""} or not str(value).strip():
                continue
            numeric_total += 1
            normalized = normalize_value_for_field(value, field, raw_header=field)
            try:
                float(str(normalized).replace(",", ""))
                numeric_parsed += 1
            except Exception:
                continue
    date_total = 0
    date_parsed = 0
    for field in date_fields:
        for row in structured_rows:
            value = row.get(field)
            if value in {None, ""} or not str(value).strip():
                continue
            date_total += 1
            normalized = normalize_value_for_field(value, field, raw_header=field)
            if normalized not in {None, ""}:
                date_parsed += 1
    confidences = [float(item.get("confidence") or 0.0) for item in header_mapping if isinstance(item, dict)]
    return {
        "header_confidence": round(sum(confidences) / len(confidences), 6) if confidences else 0.0,
        "numeric_parse_rate": round((numeric_parsed / numeric_total) if numeric_total > 0 else 1.0, 6),
        "date_parse_rate": round((date_parsed / date_total) if date_total > 0 else 1.0, 6),
        "required_missing_ratio": round((missing_cells / required_total) if required_total > 0 else 0.0, 6),
        "required_field_missing": required_missing,
    }


def _merge_detected_structures(file_results: list[dict[str, Any]]) -> str:
    structures = {
        str(item.get("detected_structure") or "").strip()
        for item in file_results
        if isinstance(item, dict) and str(item.get("detected_structure") or "").strip()
    }
    if not structures:
        return "unknown"
    if len(structures) == 1:
        return next(iter(structures))
    return "mixed"


def _header_mapping_trace(req: IngestExtractReq) -> list[dict[str, Any]]:
    runtime = header_mapping_runtime_info({"header_mapping_mode": req.header_mapping_mode})
    requested_mode = str(runtime.get("requested_mode") or DEFAULT_HEADER_MAPPING_MODE)
    if requested_mode != "auto":
        return []
    return [
        {
            "engine": "auto_header_mapping",
            "ok": str(runtime.get("effective_mode") or DEFAULT_HEADER_MAPPING_MODE) == "auto",
            "requested_mode": requested_mode,
            "effective_mode": str(runtime.get("effective_mode") or DEFAULT_HEADER_MAPPING_MODE),
            "reason": str(runtime.get("fallback_reason") or ""),
            "value_affinity_available": bool(runtime.get("value_affinity_available", False)),
        }
    ]


def _ingest_extract_metadata(rows: list[dict[str, Any]], meta: Dict[str, Any], req: IngestExtractReq) -> Dict[str, Any]:
    sheet_frames = meta.get("sheet_frames") if isinstance(meta.get("sheet_frames"), list) else []
    image_blocks = meta.get("image_blocks") if isinstance(meta.get("image_blocks"), list) else []
    table_cells = meta.get("table_cells") if isinstance(meta.get("table_cells"), list) else []
    if not table_cells and image_blocks:
        recovered_cells = _recover_inline_table_cells_from_blocks(image_blocks)
        if not recovered_cells:
            recovered_cells = _recover_table_cells_from_blocks(image_blocks)
        if recovered_cells:
            table_cells = recovered_cells
    input_format = str(meta.get("input_format") or "").strip().lower()
    structure_meta = dict(meta)
    structure_meta["table_cells"] = table_cells
    detected_structure = _detect_structure(rows, structure_meta)
    recovered_tabular_context: Optional[dict[str, Any]] = None
    header_labels: list[str] = []
    sample_values_by_header: dict[str, list[Any]] = {}
    signal_source = "headers"
    for frame in sheet_frames:
        if not isinstance(frame, dict):
            continue
        labels = frame.get("header_labels")
        if isinstance(labels, list):
            header_labels.extend([str(item) for item in labels if str(item).strip()])
    if header_labels:
        sample_values_by_header = _build_header_sample_values(header_labels, rows, sheet_frames)
        signal_source = "headers"
    elif table_cells:
        recovered_tabular_context = _recover_tabular_context_from_table_cells(table_cells)
        if isinstance(recovered_tabular_context, dict):
            header_labels = [str(item) for item in (recovered_tabular_context.get("header_labels") or []) if str(item).strip()]
            sample_values_by_header = dict(recovered_tabular_context.get("sample_values_by_header") or {})
            signal_source = "table_cells"
    elif input_format not in {"image", "pdf"} and rows:
        sample = rows[0] if isinstance(rows[0], dict) else {}
        fallback_labels = [str(item) for item in sample.keys() if str(item).strip()]
        generic_text_headers = {
            "text",
            "content",
            "body",
            "paragraph",
            "source_type",
            "source_file",
            "source_path",
            "page",
            "row_index",
            "sheet_name",
            "chunk_index",
            "chunk_seq",
        }
        if not fallback_labels or not all(label.strip().lower() in generic_text_headers for label in fallback_labels):
            header_labels.extend(fallback_labels)
            sample_values_by_header = _build_header_sample_values(header_labels, rows, sheet_frames)
            signal_source = "headers"
    canonical_profile = str(req.canonical_profile or "").strip().lower()
    if header_labels:
        header_mapping = build_header_mapping(
            header_labels,
            canonical_profile=canonical_profile,
            sheet_profiles=req.sheet_profiles,
            header_mapping_mode=req.header_mapping_mode,
            sample_values_by_header=sample_values_by_header,
        )
        candidate_profiles = candidate_profiles_from_headers(
            header_labels,
            sheet_profiles=req.sheet_profiles,
            header_mapping_mode=req.header_mapping_mode,
            sample_values_by_header=sample_values_by_header,
            signal_source=signal_source,
        )
        if detected_structure in {"text", "mixed"}:
            candidate_profiles = _merge_candidate_profiles(
                candidate_profiles,
                _content_candidate_profiles(rows, meta, req),
            )
    else:
        header_mapping = []
        candidate_profiles = _content_candidate_profiles(rows, meta, req)
    derived_quality_metrics = {}
    if detected_structure in {"tabular", "mixed"}:
        derived_quality_metrics = _derive_tabular_quality_metrics(
            req=req,
            header_mapping=header_mapping,
            candidate_profiles=candidate_profiles,
            tabular_context=recovered_tabular_context,
        )
    quality_report = meta.get("quality_report") if isinstance(meta.get("quality_report"), dict) else {}
    quality_blocked = bool(meta.get("quality_blocked"))
    quality_decisions = build_quality_decisions(
        quality_report=quality_report,
        quality_blocked=quality_blocked,
    )
    blocked_reason_codes = reason_codes_from_quality_errors(quality_report.get("errors") or [])
    return {
        "header_mapping": header_mapping,
        "candidate_profiles": candidate_profiles,
        "quality_decisions": quality_decisions,
        "blocked_reason_codes": blocked_reason_codes,
        "sample_rows": rows[: min(5, len(rows))],
        "header_mapping_trace": _header_mapping_trace(req),
        "detected_structure": detected_structure,
        "derived_quality_metrics": derived_quality_metrics,
        "effective_table_cells": table_cells,
    }


@app.post("/ingest/extract")
def ingest_extract(req: IngestExtractReq):
    raw_paths = []
    if str(req.input_path or "").strip():
        raw_paths.append(str(req.input_path).strip())
    raw_paths.extend([str(item).strip() for item in req.input_files if str(item).strip()])
    paths = list(dict.fromkeys(raw_paths))
    if not paths:
        return JSONResponse(status_code=400, content={"ok": False, "error": "input_path or input_files is required"})

    options = req.model_dump()
    file_results = []
    all_rows: list[dict[str, Any]] = []
    blocked_inputs: list[dict[str, Any]] = []
    all_image_blocks: list[dict[str, Any]] = []
    all_table_cells: list[dict[str, Any]] = []
    all_sheet_frames: list[dict[str, Any]] = []
    engine_trace: list[dict[str, Any]] = []
    for path in paths:
        try:
            rows, meta = ingest.load_rows_from_file(
                path,
                text_by_line=req.text_split_by_line,
                ocr_enabled=req.ocr_enabled,
                ocr_lang=req.ocr_lang,
                ocr_config=req.ocr_config,
                ocr_preprocess=req.ocr_preprocess,
                xlsx_all_sheets=req.xlsx_all_sheets,
                extra_options=options,
            )
        except Exception as exc:
            if str(req.on_file_error or "raise").strip().lower() == "raise":
                return JSONResponse(
                    status_code=400,
                    content={"ok": False, "error": str(exc), "path": path},
                )
            file_results.append(
                {
                    "path": path,
                    "ok": False,
                    "error": str(exc),
                    "input_format": "",
                    "rows": [],
                    "row_count": 0,
                    "quality_blocked": False,
                    "quality_report": None,
                    "quality_metrics": None,
                    "image_blocks": [],
                    "table_cells": [],
                    "sheet_frames": [],
                    "engine_trace": [],
                    "header_mapping": [],
                    "candidate_profiles": [],
                    "quality_decisions": [],
                    "blocked_reason_codes": [],
                    "sample_rows": [],
                    "detected_structure": "unknown",
                }
            )
            continue
        metadata = _ingest_extract_metadata(rows, meta, req)
        quality_metrics = dict(meta.get("quality_metrics") or {}) if isinstance(meta.get("quality_metrics"), dict) else {}
        if isinstance(metadata.get("derived_quality_metrics"), dict):
            for key, value in metadata["derived_quality_metrics"].items():
                quality_metrics[key] = value
        file_results.append(
            {
                "path": path,
                "ok": True,
                "rows": rows,
                "row_count": len(rows),
                "input_format": meta.get("input_format"),
                "quality_blocked": bool(meta.get("quality_blocked")),
                "quality_report": meta.get("quality_report"),
                "quality_metrics": quality_metrics,
                "image_blocks": meta.get("image_blocks") if isinstance(meta.get("image_blocks"), list) else [],
                "table_cells": list(metadata.get("effective_table_cells") or []),
                "sheet_frames": meta.get("sheet_frames") if isinstance(meta.get("sheet_frames"), list) else [],
                **metadata,
                "engine_trace": (
                    list(meta.get("engine_trace") or [])
                    + list(metadata.get("header_mapping_trace") or [])
                ),
            }
        )
        all_rows.extend(rows)
        all_image_blocks.extend(meta.get("image_blocks") if isinstance(meta.get("image_blocks"), list) else [])
        all_table_cells.extend(list(metadata.get("effective_table_cells") or []))
        all_sheet_frames.extend(meta.get("sheet_frames") if isinstance(meta.get("sheet_frames"), list) else [])
        engine_trace.extend(file_results[-1].get("engine_trace") if isinstance(file_results[-1].get("engine_trace"), list) else [])
        if bool(meta.get("quality_blocked")):
            blocked_inputs.append(
                {
                    "path": path,
                    "error": str(meta.get("quality_error") or "quality blocked"),
                    "quality_report": meta.get("quality_report"),
                }
            )

    return {
        "ok": True,
        "rows": all_rows,
        "file_results": file_results,
        "image_blocks": all_image_blocks,
        "table_cells": all_table_cells,
        "sheet_frames": all_sheet_frames,
        "quality_metrics": [item.get("quality_metrics") for item in file_results if item.get("quality_metrics")],
        "engine_trace": engine_trace,
        "quality_blocked": len(blocked_inputs) > 0,
        "blocked_inputs": blocked_inputs,
        "header_mapping": file_results[0].get("header_mapping") if file_results else [],
        "candidate_profiles": file_results[0].get("candidate_profiles") if file_results else [],
        "quality_decisions": [
            decision
            for item in file_results
            if isinstance(item, dict)
            for decision in (item.get("quality_decisions") if isinstance(item.get("quality_decisions"), list) else [])
        ],
        "blocked_reason_codes": sorted(
            {
                str(code)
                for item in file_results
                if isinstance(item, dict)
                for code in (item.get("blocked_reason_codes") if isinstance(item.get("blocked_reason_codes"), list) else [])
                if str(code).strip()
            }
        ),
        "sample_rows": all_rows[: min(5, len(all_rows))],
        "detected_structure": _merge_detected_structures(file_results),
        "contract": INGEST_EXTRACT_CONTRACT_AUTHORITY,
    }


def _json_response_content(resp: JSONResponse) -> Dict[str, Any]:
    try:
        payload = json.loads(resp.body.decode("utf-8"))
    except Exception:
        return {"ok": False, "error": "invalid json response"}
    return payload if isinstance(payload, dict) else {"ok": False, "error": "json object response expected"}


def _build_ingest_extract_request_from_precheck(req: CleaningPrecheckReq) -> IngestExtractReq:
    return IngestExtractReq(
        input_files=list(req.input_files or []),
        input_path=str(req.input_path or ""),
        header_mapping_mode=str(req.header_mapping_mode or DEFAULT_HEADER_MAPPING_MODE),
        text_split_by_line=bool(req.text_split_by_line),
        ocr_enabled=bool(req.ocr_enabled),
        ocr_lang=req.ocr_lang,
        ocr_config=req.ocr_config,
        ocr_preprocess=req.ocr_preprocess,
        xlsx_all_sheets=bool(req.xlsx_all_sheets),
        include_hidden_sheets=bool(req.include_hidden_sheets),
        sheet_allowlist=list(req.sheet_allowlist or []),
        quality_rules=dict(req.quality_rules or {}),
        image_rules=dict(req.image_rules or {}),
        xlsx_rules=dict(req.xlsx_rules or {}),
        sheet_profiles=dict(req.sheet_profiles or {}),
        canonical_profile=str(req.canonical_profile or ""),
        on_file_error=str(req.on_file_error or "raise"),
    )


def _build_cleaning_precheck_params(req: CleaningPrecheckReq) -> Dict[str, Any]:
    params: Dict[str, Any] = {
        "cleaning_template": str(req.cleaning_template or "").strip(),
        "cleaning_spec_v2": dict(req.cleaning_spec_v2 or {}),
        "rules": dict(req.rules or {}),
        "quality_rules": dict(req.quality_rules or {}),
        "image_rules": dict(req.image_rules or {}),
        "xlsx_rules": dict(req.xlsx_rules or {}),
        "sheet_profiles": dict(req.sheet_profiles or {}),
        "canonical_profile": str(req.canonical_profile or "").strip(),
        "template_expected_profile": str(req.template_expected_profile or "").strip(),
        "header_mapping_mode": str(req.header_mapping_mode or DEFAULT_HEADER_MAPPING_MODE).strip().lower() or DEFAULT_HEADER_MAPPING_MODE,
    }
    if req.blank_output_expected is not None:
        params["blank_output_expected"] = bool(req.blank_output_expected)
    if str(req.profile_mismatch_action or "").strip():
        params["profile_mismatch_action"] = str(req.profile_mismatch_action or "").strip().lower()
    return params


@app.post("/cleaning/precheck")
def cleaning_precheck(req: CleaningPrecheckReq):
    extract_resp = ingest_extract(_build_ingest_extract_request_from_precheck(req))
    extract_payload = _json_response_content(extract_resp) if isinstance(extract_resp, JSONResponse) else dict(extract_resp or {})
    if not bool(extract_payload.get("ok")):
        status_code = getattr(extract_resp, "status_code", 400) if isinstance(extract_resp, JSONResponse) else 400
        return JSONResponse(status_code=status_code, content=extract_payload)

    payload = run_cleaning_precheck(
        params=_build_cleaning_precheck_params(req),
        extract_payload=extract_payload,
    )
    payload["contract"] = CLEANING_PRECHECK_CONTRACT_AUTHORITY
    return payload


register_governance_routes(
    app,
    {
        "os": os,
        "QUALITY_RULE_SET_OWNER": QUALITY_RULE_SET_OWNER,
        "QUALITY_RULE_SET_STORE_SCHEMA_VERSION": QUALITY_RULE_SET_STORE_SCHEMA_VERSION,
        "WORKFLOW_SANDBOX_RULE_OWNER": WORKFLOW_SANDBOX_RULE_OWNER,
        "WORKFLOW_SANDBOX_RULE_STORE_SCHEMA_VERSION": WORKFLOW_SANDBOX_RULE_STORE_SCHEMA_VERSION,
        "WORKFLOW_SANDBOX_AUTOFIX_OWNER": WORKFLOW_SANDBOX_AUTOFIX_OWNER,
        "WORKFLOW_APP_OWNER": WORKFLOW_APP_OWNER,
        "WORKFLOW_APP_STORE_SCHEMA_VERSION": WORKFLOW_APP_STORE_SCHEMA_VERSION,
        "WORKFLOW_VERSION_OWNER": WORKFLOW_VERSION_OWNER,
        "WORKFLOW_VERSION_STORE_SCHEMA_VERSION": WORKFLOW_VERSION_STORE_SCHEMA_VERSION,
        "MANUAL_REVIEW_OWNER": MANUAL_REVIEW_OWNER,
        "RUN_BASELINE_OWNER": RUN_BASELINE_OWNER,
        "WORKFLOW_GRAPH_CONTRACT_AUTHORITY": WORKFLOW_GRAPH_CONTRACT_AUTHORITY,
        "WORKFLOW_GRAPH_ERROR_CODE": WORKFLOW_GRAPH_ERROR_CODE,
        "GOVERNANCE_VALIDATION_ERROR_CODE": GOVERNANCE_VALIDATION_ERROR_CODE,
        "NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY": NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY,
        "WorkflowValidationFailure": WorkflowValidationFailure,
        "WorkflowValidationUnavailable": WorkflowValidationUnavailable,
        "list_quality_rule_sets": list_quality_rule_sets,
        "get_quality_rule_set": get_quality_rule_set,
        "save_quality_rule_set": save_quality_rule_set,
        "remove_quality_rule_set": remove_quality_rule_set,
        "get_workflow_sandbox_rules": get_workflow_sandbox_rules,
        "set_workflow_sandbox_rules": set_workflow_sandbox_rules,
        "list_workflow_sandbox_rule_versions": list_workflow_sandbox_rule_versions,
        "rollback_workflow_sandbox_rule_version": rollback_workflow_sandbox_rule_version,
        "get_workflow_sandbox_autofix_state": get_workflow_sandbox_autofix_state,
        "save_workflow_sandbox_autofix_state": save_workflow_sandbox_autofix_state,
        "list_workflow_sandbox_autofix_actions": list_workflow_sandbox_autofix_actions,
        "list_workflow_apps": list_workflow_apps,
        "get_workflow_app": get_workflow_app,
        "save_workflow_app": save_workflow_app,
        "list_workflow_versions": list_workflow_versions,
        "get_workflow_version": get_workflow_version,
        "save_workflow_version": save_workflow_version,
        "compare_workflow_versions": compare_workflow_versions,
        "list_manual_reviews": list_manual_reviews,
        "enqueue_manual_reviews": enqueue_manual_reviews,
        "list_manual_review_history": list_manual_review_history,
        "filter_manual_review_history": filter_manual_review_history,
        "submit_manual_review": submit_manual_review,
        "list_run_baselines": list_run_baselines,
        "get_run_baseline": get_run_baseline,
        "save_run_baseline": save_run_baseline,
        "validate_workflow_definition_authoritatively": validate_workflow_definition_authoritatively,
        "resolve": lambda name: globals()[name],
        "_build_validation_error_item": _build_validation_error_item,
        "_governance_validation_error_response": _governance_validation_error_response,
        "_workflow_graph_validation_failure_response": _workflow_graph_validation_failure_response,
        "_workflow_validation_unavailable_response": _workflow_validation_unavailable_response,
        "_workflow_graph_error_response": _workflow_graph_error_response,
    },
)


@app.exception_handler(Exception)
async def all_exception_handler(request, exc: Exception):
    error_id = uuid.uuid4().hex[:12]
    debug = _debug_errors_enabled()
    tb = traceback.format_exc() if debug else None
    if debug:
        log.error("Unhandled exception id=%s: %s\n%s", error_id, exc, tb)
    else:
        log.error("Unhandled exception id=%s: %s", error_id, exc)

    content: Dict[str, Any] = {
        "ok": False,
        "error": "internal server error",
        "error_id": error_id,
    }
    if debug:
        content["exception"] = str(exc)
        content["traceback"] = tb
    return JSONResponse(status_code=500, content=content)


@app.post("/jobs/{job_id}/run-reference")
def run_reference(job_id: str, req: RunReferenceReq):
    t0 = time.time()
    try:
        version_id, _version_item = _resolve_reference_version_item(req)
        result = _run_workflow_definition_reference(job_id, req, _version_item)
    except WorkflowValidationFailure as exc:
        return _workflow_graph_validation_failure_response("glue-python", "workflow_reference_run", exc)
    except WorkflowValidationUnavailable as exc:
        return _workflow_validation_unavailable_response("glue-python", "workflow_reference_run", exc)
    except ValueError as exc:
        message = str(exc)
        if message.startswith("run-reference legacy field not accepted:"):
            extras = req.model_extra if isinstance(getattr(req, "model_extra", None), dict) else {}
            forbidden = [key for key in ("version_id", "flow", "graph", "workflow_definition") if key in extras]
            return JSONResponse(
                status_code=400,
                content={
                    "ok": False,
                    "provider": "glue-python",
                    "error": message,
                    "error_code": WORKFLOW_GRAPH_ERROR_CODE,
                    "error_scope": "workflow_reference_run",
                    "error_item_contract": NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY,
                    "error_items": [
                        {
                            "path": f"request.{key}",
                            "code": "legacy_alias_forbidden",
                            "message": message,
                        }
                        for key in forbidden
                    ],
                    "job_id": job_id,
                    "published_version_id": str(req.published_version_id or ""),
                },
            )
        if message == "published_version_id is required":
            return JSONResponse(
                status_code=400,
                content={
                    "ok": False,
                    "provider": "glue-python",
                    "error": message,
                    "error_code": WORKFLOW_GRAPH_ERROR_CODE,
                    "error_scope": "workflow_reference_run",
                    "error_item_contract": NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY,
                    "error_items": [
                        {
                            "path": "request.published_version_id",
                            "code": "required",
                            "message": message,
                        }
                    ],
                    "job_id": job_id,
                    "published_version_id": "",
                },
            )
        if message.startswith("unknown published workflow reference:") or message.startswith("published workflow version missing:"):
            return JSONResponse(
                status_code=400,
                content={
                    "ok": False,
                    "provider": "glue-python",
                    "error": message,
                    "error_code": WORKFLOW_GRAPH_ERROR_CODE,
                    "error_scope": "workflow_reference_run",
                    "error_item_contract": NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY,
                    "error_items": [
                        {
                            "path": "request.published_version_id",
                            "code": "not_found",
                            "message": message,
                        }
                    ],
                    "job_id": job_id,
                    "published_version_id": str(req.published_version_id or ""),
                },
            )
        if message.startswith("workflow version workflow_definition missing:") or message.startswith("workflow version workflow_definition invalid:"):
            return JSONResponse(
                status_code=400,
                content={
                    "ok": False,
                    "provider": "glue-python",
                    "error": message,
                    "error_code": WORKFLOW_GRAPH_ERROR_CODE,
                    "error_scope": "workflow_reference_run",
                    "graph_contract": WORKFLOW_GRAPH_CONTRACT_AUTHORITY,
                    "error_item_contract": NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY,
                    "error_items": [
                        {
                            "path": "version.workflow_definition",
                            "code": "required" if " missing:" in message else "validation_error",
                            "message": message,
                        }
                    ],
                    "job_id": job_id,
                    "published_version_id": str(req.published_version_id or ""),
                },
            )
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": message, "job_id": job_id, "published_version_id": str(req.published_version_id or "")},
        )
    except LegacyFlowPathParamsError as exc:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": str(exc), "job_id": job_id, "version_id": version_id},
        )

    if isinstance(result, BaseModel):
        out = result.model_dump()
    elif isinstance(result, dict):
        out = result
    else:
        out = {"result": result}

    out = _canonicalize_workflow_reference_response(
        out,
        version_id=version_id,
        published_version_id=version_id,
    )

    if out.get("ok") is False:
        status_code = 503 if str(out.get("error_code") or "") == WORKFLOW_VALIDATION_UNAVAILABLE_CODE else 400
        return JSONResponse(status_code=status_code, content=out)

    out.setdefault("ok", True)
    out.setdefault("job_id", job_id)
    out.setdefault("version_id", version_id)
    out.setdefault("published_version_id", version_id)
    out.setdefault("seconds", round(time.time() - t0, 3))
    return out

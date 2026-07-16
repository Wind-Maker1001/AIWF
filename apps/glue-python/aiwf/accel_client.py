from __future__ import annotations

from dataclasses import dataclass, field
import os
from typing import Any, Callable, Dict, Optional

from aiwf.generated import accel_rust_api_client as generated


GeneratedOperation = Callable[..., Dict[str, Any]]


@dataclass(frozen=True)
class TransformRowsOperatorResponse:
    rows: list[dict[str, Any]] = field(default_factory=list)
    quality: Dict[str, Any] = field(default_factory=dict)
    trace_id: str = ""
    audit: Dict[str, Any] = field(default_factory=dict)
    raw: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_body(cls, body: Dict[str, Any], operation: str) -> "TransformRowsOperatorResponse":
        rows = body.get("rows")
        quality = body.get("quality")
        if not isinstance(rows, list) or not isinstance(quality, dict):
            raise ValueError(f"{operation} invalid response shape")
        return cls(
            rows=rows,
            quality=quality,
            trace_id=str(body.get("trace_id") or ""),
            audit=body.get("audit") if isinstance(body.get("audit"), dict) else {},
            raw=dict(body),
        )


@dataclass(frozen=True)
class QualityCheckOperatorResponse:
    passed: bool = True
    report: Dict[str, Any] = field(default_factory=dict)
    raw: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_body(cls, body: Dict[str, Any], operation: str) -> "QualityCheckOperatorResponse":
        if not isinstance(body.get("report"), dict):
            raise ValueError(f"{operation} invalid response shape")
        return cls(
            passed=bool(body.get("passed", True)),
            report=dict(body.get("report") or {}),
            raw=dict(body),
        )


def resolve_accel_base_url(params: Dict[str, Any]) -> str:
    return str(
        params.get("accel_url")
        or os.getenv("AIWF_ACCEL_URL")
        or generated.DEFAULT_BASE_URL
    ).rstrip("/")


def resolve_accel_timeout(
    params: Dict[str, Any],
    *,
    param_key: str,
    env_key: str,
    default: float,
) -> float:
    raw = params.get(param_key)
    if raw is None:
        raw = os.getenv(env_key)
    return float(raw if raw is not None else default)


def _call_generated(
    operation: str,
    call: GeneratedOperation,
    payload: Dict[str, Any],
    *,
    params: Dict[str, Any],
    timeout: float,
) -> Dict[str, Any]:
    try:
        response = call(
            payload,
            base_url=resolve_accel_base_url(params),
            timeout=timeout,
        )
        if not isinstance(response, dict):
            raise ValueError(f"{operation} returned a non-object response")
        return {
            "attempted": True,
            "ok": True,
            "operation": operation,
            "response": response,
        }
    except Exception as exc:
        return {
            "attempted": True,
            "ok": False,
            "operation": operation,
            "error": str(exc),
        }


def _transform_result(
    result: Dict[str, Any],
    *,
    operation: str,
) -> Dict[str, Any]:
    if not result.get("ok"):
        return result
    body = result.get("response")
    if not isinstance(body, dict):
        return {
            "attempted": True,
            "ok": False,
            "operation": operation,
            "error": f"{operation} invalid response shape",
        }
    try:
        response = TransformRowsOperatorResponse.from_body(body, operation)
    except ValueError as exc:
        return {
            "attempted": True,
            "ok": False,
            "operation": operation,
            "error": str(exc),
            "response": body,
        }
    quality = dict(response.quality)
    quality["rust_transform_used"] = True
    quality["rust_transform_operator"] = str(body.get("operator") or operation)
    quality["rust_transform_trace_id"] = response.trace_id
    if response.audit:
        quality["rust_transform_audit"] = response.audit
    return {
        "attempted": True,
        "ok": True,
        "operation": operation,
        "rows": response.rows,
        "quality": quality,
        "audit": response.audit,
        "response": response.raw,
    }


def transform_rows_v2_operator(
    *,
    raw_rows: list[dict[str, Any]],
    params: Dict[str, Any],
    rules: Dict[str, Any],
    quality_gates: Dict[str, Any],
    schema_hint: Dict[str, Any],
) -> Dict[str, Any]:
    operation = "transformRowsV2"
    result = _call_generated(
        operation,
        generated.transform_rows_v2,
        {
            "run_id": str(params.get("job_id") or ""),
            "rows": raw_rows,
            "rules": rules,
            "quality_gates": quality_gates,
            "schema_hint": schema_hint,
        },
        params=params,
        timeout=resolve_accel_timeout(
            params,
            param_key="rust_v2_timeout_seconds",
            env_key="AIWF_RUST_V2_TIMEOUT",
            default=8.0,
        ),
    )
    return _transform_result(result, operation=operation)


def transform_rows_v3_operator(
    *,
    raw_rows: list[dict[str, Any]],
    params: Dict[str, Any],
    rules: Dict[str, Any],
    quality_gates: Dict[str, Any],
    schema_hint: Dict[str, Any],
    computed_fields_v3: Optional[list[dict[str, Any]]] = None,
    filter_expr_v3: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    operation = "transformRowsV3"
    result = _call_generated(
        operation,
        generated.transform_rows_v3,
        {
            "run_id": str(params.get("job_id") or ""),
            "rows": raw_rows,
            "rules": rules,
            "quality_gates": quality_gates,
            "schema_hint": schema_hint,
            "computed_fields_v3": computed_fields_v3 or [],
            "filter_expr_v3": filter_expr_v3,
        },
        params=params,
        timeout=resolve_accel_timeout(
            params,
            param_key="rust_v3_timeout_seconds",
            env_key="AIWF_RUST_V3_TIMEOUT",
            default=float(
                params.get("rust_v2_timeout_seconds")
                or os.getenv("AIWF_RUST_V2_TIMEOUT")
                or 8.0
            ),
        ),
    )
    return _transform_result(result, operation=operation)


def postprocess_rows_v1_operator(
    *,
    rows: list[dict[str, Any]],
    params: Dict[str, Any],
    payload: Dict[str, Any],
) -> Dict[str, Any]:
    operation = "postprocessRowsV1"
    result = _call_generated(
        operation,
        generated.postprocess_rows_v1,
        {"run_id": str(params.get("job_id") or ""), "rows": rows, **payload},
        params=params,
        timeout=resolve_accel_timeout(
            params,
            param_key="postprocess_rows_timeout_seconds",
            env_key="AIWF_POSTPROCESS_ROWS_TIMEOUT",
            default=8.0,
        ),
    )
    return _transform_result(result, operation=operation)


def _quality_check_operator(
    *,
    operation: str,
    call: GeneratedOperation,
    rows: list[dict[str, Any]],
    params: Dict[str, Any],
    rules: Dict[str, Any],
    metrics: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    result = _call_generated(
        operation,
        call,
        {
            "run_id": str(params.get("job_id") or ""),
            "rows": rows,
            "rules": rules,
            "metrics": metrics or {},
        },
        params=params,
        timeout=resolve_accel_timeout(
            params,
            param_key="quality_check_timeout_seconds",
            env_key="AIWF_QUALITY_CHECK_TIMEOUT",
            default=8.0,
        ),
    )
    if not result.get("ok"):
        return result
    body = result.get("response")
    if not isinstance(body, dict):
        return {
            "attempted": True,
            "ok": False,
            "operation": operation,
            "error": f"{operation} invalid response shape",
        }
    try:
        response = QualityCheckOperatorResponse.from_body(body, operation)
    except ValueError as exc:
        return {
            "attempted": True,
            "ok": False,
            "operation": operation,
            "error": str(exc),
            "response": body,
        }
    return {
        "attempted": True,
        "ok": True,
        "operation": operation,
        "passed": response.passed,
        "report": response.report,
        "response": response.raw,
    }


def quality_check_v2_operator(
    *,
    rows: list[dict[str, Any]],
    params: Dict[str, Any],
    rules: Dict[str, Any],
    metrics: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    return _quality_check_operator(
        operation="qualityCheckV2",
        call=generated.quality_check_v2,
        rows=rows,
        params=params,
        rules=rules,
        metrics=metrics,
    )


def quality_check_v4_operator(
    *,
    rows: list[dict[str, Any]],
    params: Dict[str, Any],
    rules: Dict[str, Any],
    metrics: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    return _quality_check_operator(
        operation="qualityCheckV4",
        call=generated.quality_check_v4,
        rows=rows,
        params=params,
        rules=rules,
        metrics=metrics,
    )

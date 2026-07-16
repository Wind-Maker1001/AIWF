from __future__ import annotations

from typing import Any, Dict, Optional

from aiwf.generated import base_java_api_client as generated


def headers_from_params_impl(params: Dict[str, Any], *, env_api_key: Optional[str]) -> Dict[str, str]:
    del params
    return {"X-API-Key": str(env_api_key)} if env_api_key else {}


def _api_key(headers: Dict[str, str]) -> str:
    return str(headers.get("X-API-Key") or "")


def base_step_start_impl(
    *,
    base_url: str,
    job_id: str,
    step_id: str,
    actor: str,
    ruleset_version: str,
    input_uri: Optional[str],
    output_uri: Optional[str],
    params: Dict[str, Any],
    headers: Dict[str, str],
) -> None:
    generated.start_lifecycle_step(
        {
            "ruleset_version": ruleset_version,
            "input_uri": input_uri,
            "output_uri": output_uri,
            "params": params or {},
        },
        path_params={"jobId": job_id, "stepId": step_id},
        query={"actor": actor},
        api_key=_api_key(headers),
        base_url=base_url,
    )


def base_step_done_impl(
    *,
    base_url: str,
    job_id: str,
    step_id: str,
    actor: str,
    output_hash: str,
    headers: Dict[str, str],
) -> None:
    generated.complete_lifecycle_step(
        {"output_hash": output_hash},
        path_params={"jobId": job_id, "stepId": step_id},
        query={"actor": actor},
        api_key=_api_key(headers),
        base_url=base_url,
    )


def base_step_fail_impl(
    *,
    base_url: str,
    job_id: str,
    step_id: str,
    actor: str,
    error: str,
    headers: Dict[str, str],
) -> None:
    generated.fail_lifecycle_step(
        {"error": error},
        path_params={"jobId": job_id, "stepId": step_id},
        query={"actor": actor},
        api_key=_api_key(headers),
        base_url=base_url,
    )


def base_artifact_upsert_impl(
    *,
    base_url: str,
    job_id: str,
    actor: str,
    artifact_id: str,
    kind: str,
    path: str,
    sha256: str,
    extra_json: Optional[str],
    headers: Dict[str, str],
) -> None:
    generated.register_lifecycle_artifact(
        {
            "artifact_id": artifact_id,
            "kind": kind,
            "path": path,
            "sha256": sha256,
            "extra_json": extra_json,
        },
        path_params={"jobId": job_id},
        query={"actor": actor},
        api_key=_api_key(headers),
        base_url=base_url,
    )

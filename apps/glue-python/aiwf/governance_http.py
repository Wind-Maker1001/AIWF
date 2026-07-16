from __future__ import annotations

from typing import Any, Callable, Dict

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from aiwf.http_models import (
    ManualReviewEnqueueReq,
    ManualReviewSubmitReq,
    QualityRuleSetUpsertReq,
    RunBaselineEnvelope,
    WorkflowAppUpsertReq,
    WorkflowSandboxAutoFixStateReq,
    WorkflowSandboxRuleUpdateReq,
    WorkflowVersionUpsertReq,
)


def register_governance_routes(app: FastAPI, ctx: Dict[str, Any]) -> None:
    def resolve(name: str) -> Any:
        resolver = ctx.get("resolve")
        if callable(resolver):
            return resolver(name)
        return ctx[name]

    @app.get("/governance/quality-rule-sets")
    def list_governance_quality_rule_sets(limit: int = 500):
        return {
            "ok": True,
            "provider": ctx["QUALITY_RULE_SET_OWNER"],
            "schema_version": ctx["QUALITY_RULE_SET_STORE_SCHEMA_VERSION"],
            "sets": ctx["list_quality_rule_sets"](limit),
        }

    @app.get("/governance/quality-rule-sets/{set_id}")
    def get_governance_quality_rule_set(set_id: str):
        try:
            item = ctx["get_quality_rule_set"](set_id)
        except ValueError as exc:
            return ctx["_governance_validation_error_response"](
                ctx["QUALITY_RULE_SET_OWNER"],
                "quality_rule_set",
                exc,
                error_items=[
                    ctx["_build_validation_error_item"](
                        message=f"set.id {str(exc).replace('quality rule set id ', '')}",
                        path="set.id",
                        code="validation_error",
                    )
                ],
            )
        if item is None:
            return JSONResponse(
                status_code=404,
                content={"ok": False, "error": f"quality rule set not found: {set_id}"},
            )
        return {"ok": True, "provider": ctx["QUALITY_RULE_SET_OWNER"], "set": item}

    @app.put("/governance/quality-rule-sets/{set_id}")
    def put_governance_quality_rule_set(set_id: str, req: QualityRuleSetUpsertReq):
        payload = req.set.model_dump()
        payload["id"] = str(set_id or payload.get("id") or "")
        try:
            item = ctx["save_quality_rule_set"](payload)
        except ValueError as exc:
            return ctx["_governance_validation_error_response"](
                ctx["QUALITY_RULE_SET_OWNER"],
                "quality_rule_set",
                exc,
                error_items=[
                    ctx["_build_validation_error_item"](
                        message=f"set.id {str(exc).replace('quality rule set id ', '')}",
                        path="set.id",
                        code="validation_error",
                    )
                ],
            )
        return {"ok": True, "provider": ctx["QUALITY_RULE_SET_OWNER"], "set": item}

    @app.delete("/governance/quality-rule-sets/{set_id}")
    def delete_governance_quality_rule_set(set_id: str):
        try:
            removed = ctx["remove_quality_rule_set"](set_id)
        except ValueError as exc:
            return ctx["_governance_validation_error_response"](
                ctx["QUALITY_RULE_SET_OWNER"],
                "quality_rule_set",
                exc,
                error_items=[
                    ctx["_build_validation_error_item"](
                        message=f"set.id {str(exc).replace('quality rule set id ', '')}",
                        path="set.id",
                        code="validation_error",
                    )
                ],
            )
        if not removed:
            return JSONResponse(
                status_code=404,
                content={"ok": False, "error": f"quality rule set not found: {set_id}"},
            )
        return {"ok": True, "provider": ctx["QUALITY_RULE_SET_OWNER"], "id": str(set_id)}

    @app.get("/governance/workflow-sandbox/rules")
    def get_governance_workflow_sandbox_rules():
        return {
            "ok": True,
            "provider": ctx["WORKFLOW_SANDBOX_RULE_OWNER"],
            "schema_version": ctx["WORKFLOW_SANDBOX_RULE_STORE_SCHEMA_VERSION"],
            "rules": ctx["get_workflow_sandbox_rules"](),
        }

    @app.put("/governance/workflow-sandbox/rules")
    def put_governance_workflow_sandbox_rules(req: WorkflowSandboxRuleUpdateReq):
        result = ctx["set_workflow_sandbox_rules"](req.rules, req.meta)
        return {
            "ok": True,
            "provider": ctx["WORKFLOW_SANDBOX_RULE_OWNER"],
            "rules": result["rules"],
            "version_id": str(result["version"].get("version_id") or ""),
        }

    @app.get("/governance/workflow-sandbox/rule-versions")
    def list_governance_workflow_sandbox_rule_versions(limit: int = 200):
        return {
            "ok": True,
            "provider": ctx["WORKFLOW_SANDBOX_RULE_OWNER"],
            "items": ctx["list_workflow_sandbox_rule_versions"](limit),
        }

    @app.post("/governance/workflow-sandbox/rule-versions/{version_id}/rollback")
    def rollback_governance_workflow_sandbox_rule_version(version_id: str):
        result = ctx["rollback_workflow_sandbox_rule_version"](version_id)
        if result is None:
            return JSONResponse(
                status_code=404,
                content={"ok": False, "error": f"workflow sandbox rule version not found: {version_id}"},
            )
        return {
            "ok": True,
            "provider": ctx["WORKFLOW_SANDBOX_RULE_OWNER"],
            "rules": result["rules"],
            "version_id": str(result["version"].get("version_id") or ""),
        }

    @app.get("/governance/workflow-sandbox/autofix-state")
    def get_governance_workflow_sandbox_autofix_state():
        return {
            "ok": True,
            "provider": ctx["WORKFLOW_SANDBOX_AUTOFIX_OWNER"],
            "state": ctx["get_workflow_sandbox_autofix_state"](),
        }

    @app.put("/governance/workflow-sandbox/autofix-state")
    def put_governance_workflow_sandbox_autofix_state(req: WorkflowSandboxAutoFixStateReq):
        state = ctx["save_workflow_sandbox_autofix_state"](req.model_dump())
        return {
            "ok": True,
            "provider": ctx["WORKFLOW_SANDBOX_AUTOFIX_OWNER"],
            "state": state,
        }

    @app.get("/governance/workflow-sandbox/autofix-actions")
    def list_governance_workflow_sandbox_autofix_actions(limit: int = 120):
        state = ctx["get_workflow_sandbox_autofix_state"]()
        return {
            "ok": True,
            "provider": ctx["WORKFLOW_SANDBOX_AUTOFIX_OWNER"],
            "forced_isolation_mode": str(state.get("forced_isolation_mode") or ""),
            "forced_until": str(state.get("forced_until") or ""),
            "items": ctx["list_workflow_sandbox_autofix_actions"](limit),
        }

    @app.get("/governance/workflow-apps")
    def list_governance_workflow_apps(limit: int = 200):
        return {
            "ok": True,
            "provider": ctx["WORKFLOW_APP_OWNER"],
            "schema_version": ctx["WORKFLOW_APP_STORE_SCHEMA_VERSION"],
            "items": ctx["list_workflow_apps"](limit),
        }

    @app.get("/governance/workflow-apps/{app_id}")
    def get_governance_workflow_app(app_id: str):
        try:
            item = resolve("get_workflow_app")(app_id)
        except ValueError as exc:
            return JSONResponse(status_code=400, content={"ok": False, "error": str(exc)})
        if item is None:
            return JSONResponse(
                status_code=404,
                content={"ok": False, "error": f"workflow app not found: {app_id}"},
            )
        return {"ok": True, "provider": ctx["WORKFLOW_APP_OWNER"], "item": item}

    @app.put("/governance/workflow-apps/{app_id}")
    def put_governance_workflow_app(app_id: str, req: WorkflowAppUpsertReq):
        extras = req.app.model_extra if isinstance(getattr(req.app, "model_extra", None), dict) else {}
        forbidden = [key for key in ("graph", "flow", "workflow_definition") if key in extras]
        if forbidden:
            message = "workflow app legacy field not accepted: " + ", ".join(forbidden) + "; use published_version_id"
            return JSONResponse(
                status_code=400,
                content={
                    "ok": False,
                    "provider": ctx["WORKFLOW_APP_OWNER"],
                    "error": message,
                    "error_code": ctx["GOVERNANCE_VALIDATION_ERROR_CODE"],
                    "error_scope": "workflow_app",
                    "error_item_contract": ctx["NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY"],
                    "error_items": [
                        {
                            "path": f"app.{key}",
                            "code": "legacy_alias_forbidden",
                            "message": message,
                        }
                        for key in forbidden
                    ],
                },
            )
        payload = req.app.model_dump()
        payload["app_id"] = str(app_id or payload.get("app_id") or "")
        try:
            item = resolve("save_workflow_app")(payload)
        except ValueError as exc:
            return ctx["_governance_validation_error_response"](
                ctx["WORKFLOW_APP_OWNER"],
                "workflow_app",
                exc,
                fallback_path="app",
            )
        return {"ok": True, "provider": ctx["WORKFLOW_APP_OWNER"], "item": item}

    @app.get("/governance/workflow-versions")
    def list_governance_workflow_versions(limit: int = 200, workflow_name: str = ""):
        return {
            "ok": True,
            "provider": ctx["WORKFLOW_VERSION_OWNER"],
            "schema_version": ctx["WORKFLOW_VERSION_STORE_SCHEMA_VERSION"],
            "items": ctx["list_workflow_versions"](limit, workflow_name),
        }

    @app.get("/governance/workflow-versions/{version_id}")
    def get_governance_workflow_version(version_id: str):
        try:
            item = resolve("get_workflow_version")(version_id)
        except ValueError as exc:
            return JSONResponse(status_code=400, content={"ok": False, "error": str(exc)})
        if item is None:
            return JSONResponse(
                status_code=404,
                content={"ok": False, "error": f"version not found: {version_id}"},
            )
        return {"ok": True, "provider": ctx["WORKFLOW_VERSION_OWNER"], "item": item}

    @app.put("/governance/workflow-versions/{version_id}")
    def put_governance_workflow_version(version_id: str, req: WorkflowVersionUpsertReq):
        extras = req.version.model_extra if isinstance(getattr(req.version, "model_extra", None), dict) else {}
        forbidden = [key for key in ("graph", "flow") if key in extras]
        if forbidden:
            message = "workflow version legacy field not accepted: " + ", ".join(forbidden) + "; use workflow_definition"
            return JSONResponse(
                status_code=400,
                content={
                    "ok": False,
                    "provider": ctx["WORKFLOW_VERSION_OWNER"],
                    "error": message,
                    "error_code": ctx["WORKFLOW_GRAPH_ERROR_CODE"],
                    "error_scope": "workflow_version",
                    "graph_contract": ctx["WORKFLOW_GRAPH_CONTRACT_AUTHORITY"],
                    "error_item_contract": ctx["NODE_CONFIG_VALIDATION_ERROR_CONTRACT_AUTHORITY"],
                    "error_items": [
                        {
                            "path": f"workflow.{key}",
                            "code": "legacy_alias_forbidden",
                            "message": message,
                        }
                        for key in forbidden
                    ],
                },
            )
        payload = req.version.model_dump()
        payload["version_id"] = str(version_id or payload.get("version_id") or "")
        try:
            workflow_definition = (
                payload.get("workflow_definition")
                if isinstance(payload.get("workflow_definition"), dict)
                else {}
            )
            validated = resolve("validate_workflow_definition_authoritatively")(
                workflow_definition,
                accel_url=str(ctx["os"].getenv("AIWF_ACCEL_URL") or "").strip(),
                allow_version_migration=False,
                require_non_empty_nodes=False,
                validation_scope="governance_write",
            )
            normalized_workflow_definition = validated.get("normalized_workflow_definition")
            if isinstance(normalized_workflow_definition, dict):
                payload["workflow_definition"] = normalized_workflow_definition
            item = resolve("save_workflow_version")(payload)
        except ctx["WorkflowValidationFailure"] as exc:
            return ctx["_workflow_graph_validation_failure_response"](
                ctx["WORKFLOW_VERSION_OWNER"],
                "workflow_version",
                exc,
            )
        except ctx["WorkflowValidationUnavailable"] as exc:
            return ctx["_workflow_validation_unavailable_response"](
                ctx["WORKFLOW_VERSION_OWNER"],
                "workflow_version",
                exc,
            )
        except ValueError as exc:
            return ctx["_workflow_graph_error_response"](
                ctx["WORKFLOW_VERSION_OWNER"],
                "workflow_version",
                exc,
                fallback_path="workflow_definition",
            )
        return {"ok": True, "provider": ctx["WORKFLOW_VERSION_OWNER"], "item": item}

    @app.post("/governance/workflow-versions/compare")
    def post_governance_workflow_version_compare(req: Dict[str, Any]):
        version_a = str((req or {}).get("version_a") or "").strip()
        version_b = str((req or {}).get("version_b") or "").strip()
        try:
            result = ctx["compare_workflow_versions"](version_a, version_b)
        except ValueError as exc:
            return JSONResponse(status_code=400, content={"ok": False, "error": str(exc)})
        return {"provider": ctx["WORKFLOW_VERSION_OWNER"], **result}

    @app.get("/governance/manual-reviews")
    def list_governance_manual_reviews(limit: int = 200):
        return {
            "ok": True,
            "provider": ctx["MANUAL_REVIEW_OWNER"],
            "items": ctx["list_manual_reviews"](limit),
        }

    @app.post("/governance/manual-reviews/enqueue")
    def post_governance_manual_reviews_enqueue(req: ManualReviewEnqueueReq):
        items = ctx["enqueue_manual_reviews"]([item.model_dump() for item in req.items])
        return {
            "ok": True,
            "provider": ctx["MANUAL_REVIEW_OWNER"],
            "items": items,
        }

    @app.get("/governance/manual-reviews/history")
    def list_governance_manual_review_history(
        limit: int = 200,
        run_id: str = "",
        reviewer: str = "",
        status: str = "",
        date_from: str = "",
        date_to: str = "",
    ):
        items = ctx["list_manual_review_history"](limit)
        filtered = ctx["filter_manual_review_history"](items, {
            "run_id": run_id,
            "reviewer": reviewer,
            "status": status,
            "date_from": date_from,
            "date_to": date_to,
        })
        return {
            "ok": True,
            "provider": ctx["MANUAL_REVIEW_OWNER"],
            "items": filtered,
        }

    @app.post("/governance/manual-reviews/submit")
    def post_governance_manual_review_submit(req: ManualReviewSubmitReq):
        try:
            result = ctx["submit_manual_review"](
                req.run_id,
                req.review_key,
                approved=req.approved,
                reviewer=req.reviewer,
                comment=req.comment,
            )
        except ValueError as exc:
            return JSONResponse(status_code=400, content={"ok": False, "error": str(exc)})
        return {
            "ok": True,
            "provider": ctx["MANUAL_REVIEW_OWNER"],
            "item": result["item"],
            "remaining": result["remaining"],
        }

    @app.get("/governance/run-baselines")
    def list_governance_run_baselines(limit: int = 200):
        return {
            "ok": True,
            "provider": ctx["RUN_BASELINE_OWNER"],
            "items": ctx["list_run_baselines"](limit),
        }

    @app.get("/governance/run-baselines/{baseline_id}")
    def get_governance_run_baseline(baseline_id: str):
        try:
            item = ctx["get_run_baseline"](baseline_id)
        except ValueError as exc:
            return JSONResponse(status_code=400, content={"ok": False, "error": str(exc)})
        if item is None:
            return JSONResponse(
                status_code=404,
                content={"ok": False, "error": f"baseline not found: {baseline_id}"},
            )
        return {"ok": True, "provider": ctx["RUN_BASELINE_OWNER"], "item": item}

    @app.put("/governance/run-baselines/{baseline_id}")
    def put_governance_run_baseline(baseline_id: str, req: RunBaselineEnvelope):
        payload = req.baseline.model_dump()
        payload["baseline_id"] = str(baseline_id or payload.get("baseline_id") or "")
        try:
            item = ctx["save_run_baseline"](payload)
        except ValueError as exc:
            return JSONResponse(status_code=400, content={"ok": False, "error": str(exc)})
        return {"ok": True, "provider": ctx["RUN_BASELINE_OWNER"], "item": item}

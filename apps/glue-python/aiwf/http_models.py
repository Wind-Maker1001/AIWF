from __future__ import annotations

from typing import Any, Dict, Optional

from pydantic import BaseModel, ConfigDict, Field


class RunReq(BaseModel):
    actor: str = "glue"
    ruleset_version: str = "v1"
    trace_id: Optional[str] = None
    quality_rule_set_id: str = ""
    job_context: Optional[Dict[str, str]] = None
    params: Dict[str, Any] = Field(default_factory=dict)


class RunReferenceReq(BaseModel):
    model_config = ConfigDict(extra="allow")
    published_version_id: Optional[str] = None
    actor: str = "glue"
    ruleset_version: str = "v1"
    trace_id: Optional[str] = None
    quality_rule_set_id: str = ""
    job_context: Optional[Dict[str, str]] = None
    params: Dict[str, Any] = Field(default_factory=dict)


class QualityRuleSetReq(BaseModel):
    id: Optional[str] = None
    name: Optional[str] = None
    version: str = "v1"
    scope: str = "workflow"
    rules: Dict[str, Any] = Field(default_factory=dict)


class QualityRuleSetUpsertReq(BaseModel):
    set: QualityRuleSetReq


class WorkflowSandboxRuleUpdateReq(BaseModel):
    rules: Dict[str, Any] = Field(default_factory=dict)
    meta: Dict[str, Any] = Field(default_factory=dict)


class WorkflowSandboxAutoFixStateReq(BaseModel):
    violation_events: list[Dict[str, Any]] = Field(default_factory=list)
    forced_isolation_mode: str = ""
    forced_until: str = ""
    last_actions: list[Dict[str, Any]] = Field(default_factory=list)
    green_streak: int = 0


class WorkflowAppReq(BaseModel):
    model_config = ConfigDict(extra="allow")
    app_id: Optional[str] = None
    name: Optional[str] = None
    workflow_id: Optional[str] = None
    published_version_id: Optional[str] = None
    params_schema: Dict[str, Any] = Field(default_factory=dict)
    template_policy: Dict[str, Any] = Field(default_factory=dict)


class WorkflowAppUpsertReq(BaseModel):
    app: WorkflowAppReq


class WorkflowVersionReq(BaseModel):
    model_config = ConfigDict(extra="allow")
    version_id: Optional[str] = None
    ts: Optional[str] = None
    workflow_id: Optional[str] = None
    workflow_name: Optional[str] = None
    path: Optional[str] = None
    workflow_definition: Optional[Dict[str, Any]] = None


class WorkflowVersionUpsertReq(BaseModel):
    version: WorkflowVersionReq


class ManualReviewItemReq(BaseModel):
    run_id: str
    review_key: Optional[str] = None
    workflow_id: Optional[str] = None
    node_id: Optional[str] = None
    reviewer: Optional[str] = None
    comment: Optional[str] = None
    created_at: Optional[str] = None
    status: str = "pending"
    approved: Optional[bool] = None


class ManualReviewEnqueueReq(BaseModel):
    items: list[ManualReviewItemReq] = Field(default_factory=list)


class ManualReviewSubmitReq(BaseModel):
    run_id: str
    review_key: str
    approved: bool
    reviewer: str = "reviewer"
    comment: str = ""


class RunBaselineReq(BaseModel):
    baseline_id: Optional[str] = None
    name: Optional[str] = None
    run_id: str
    workflow_id: Optional[str] = None
    created_at: Optional[str] = None
    notes: str = ""


class RunBaselineEnvelope(BaseModel):
    baseline: RunBaselineReq


class IngestExtractReq(BaseModel):
    input_files: list[str] = Field(default_factory=list)
    input_path: str = ""
    header_mapping_mode: str = "strict"
    text_split_by_line: bool = False
    ocr_enabled: bool = True
    ocr_lang: Optional[str] = None
    ocr_config: Optional[str] = None
    ocr_preprocess: Optional[str] = None
    xlsx_all_sheets: bool = True
    include_hidden_sheets: bool = False
    sheet_allowlist: list[str] = Field(default_factory=list)
    quality_rules: Dict[str, Any] = Field(default_factory=dict)
    image_rules: Dict[str, Any] = Field(default_factory=dict)
    xlsx_rules: Dict[str, Any] = Field(default_factory=dict)
    sheet_profiles: Dict[str, Any] = Field(default_factory=dict)
    canonical_profile: str = ""
    on_file_error: str = "raise"


class CleaningPrecheckReq(BaseModel):
    input_files: list[str] = Field(default_factory=list)
    input_path: str = ""
    cleaning_template: str = ""
    cleaning_spec_v2: Dict[str, Any] = Field(default_factory=dict)
    rules: Dict[str, Any] = Field(default_factory=dict)
    quality_rules: Dict[str, Any] = Field(default_factory=dict)
    image_rules: Dict[str, Any] = Field(default_factory=dict)
    xlsx_rules: Dict[str, Any] = Field(default_factory=dict)
    sheet_profiles: Dict[str, Any] = Field(default_factory=dict)
    canonical_profile: str = ""
    template_expected_profile: str = ""
    blank_output_expected: Optional[bool] = None
    profile_mismatch_action: str = ""
    header_mapping_mode: str = "strict"
    text_split_by_line: bool = False
    ocr_enabled: bool = True
    ocr_lang: Optional[str] = None
    ocr_config: Optional[str] = None
    ocr_preprocess: Optional[str] = None
    xlsx_all_sheets: bool = True
    include_hidden_sheets: bool = False
    sheet_allowlist: list[str] = Field(default_factory=list)
    on_file_error: str = "raise"

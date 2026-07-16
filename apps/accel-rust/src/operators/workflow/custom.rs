use super::support::{parse_workflow_input, serialize_workflow_output};
use super::*;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

const MAX_DESKTOP_TEXT_INPUT_BYTES: u64 = 16 * 1024 * 1024;

fn workflow_parameter<'a>(input: &'a Value, key: &str) -> Option<&'a Value> {
    input.get(key).or_else(|| {
        input
            .get("params")
            .and_then(Value::as_object)
            .and_then(|params| params.get(key))
    })
}

fn workflow_predecessor_value<'a>(input: &'a Value, key: &str) -> Option<&'a Value> {
    input
        .get("workflow_inputs")
        .and_then(Value::as_object)
        .and_then(|inputs| inputs.values().find_map(|value| value.get(key)))
}

fn workflow_content(input: &Value) -> Option<String> {
    input
        .get("content")
        .and_then(Value::as_str)
        .or_else(|| input.get("text").and_then(Value::as_str))
        .or_else(|| workflow_predecessor_value(input, "content").and_then(Value::as_str))
        .or_else(|| workflow_predecessor_value(input, "text").and_then(Value::as_str))
        .map(str::to_string)
}

fn sha256_text(text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    format!("{:x}", hasher.finalize())
}

fn desktop_input_paths(input: &Value) -> Result<Vec<PathBuf>, String> {
    let value = workflow_parameter(input, "input_files")
        .ok_or_else(|| "ingest_files requires params.input_files".to_string())?;
    let raw_paths = if let Some(path) = value.as_str() {
        vec![path.to_string()]
    } else if let Some(items) = value.as_array() {
        items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| "ingest_files input_files entries must be strings".to_string())
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        return Err("ingest_files params.input_files must be a string or string array".to_string());
    };
    if raw_paths.is_empty() {
        return Err("ingest_files requires at least one input file".to_string());
    }
    raw_paths
        .into_iter()
        .map(|path| {
            let trimmed = path.trim();
            if trimmed.is_empty() {
                return Err("ingest_files input path must not be empty".to_string());
            }
            let candidate = PathBuf::from(trimmed);
            let extension = candidate
                .extension()
                .and_then(|value| value.to_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            if !matches!(extension.as_str(), "md" | "txt") {
                return Err(format!(
                    "ingest_files unsupported product input '{}'; supported extensions are .md and .txt",
                    candidate.display()
                ));
            }
            let canonical = candidate.canonicalize().map_err(|err| {
                format!("ingest_files cannot open '{}': {err}", candidate.display())
            })?;
            let metadata = canonical.metadata().map_err(|err| {
                format!("ingest_files cannot inspect '{}': {err}", canonical.display())
            })?;
            if !metadata.is_file() {
                return Err(format!("ingest_files path is not a file: '{}'", canonical.display()));
            }
            if metadata.len() > MAX_DESKTOP_TEXT_INPUT_BYTES {
                return Err(format!(
                    "ingest_files input exceeds {} bytes: '{}'",
                    MAX_DESKTOP_TEXT_INPUT_BYTES,
                    canonical.display()
                ));
            }
            Ok(canonical)
        })
        .collect()
}

fn normalize_markdown(text: &str) -> String {
    let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
    let mut lines = Vec::new();
    let mut blank_lines = 0usize;
    for raw in normalized.lines() {
        let line = raw.trim_end();
        if line.is_empty() {
            blank_lines += 1;
            if blank_lines <= 2 {
                lines.push("");
            }
        } else {
            blank_lines = 0;
            lines.push(line);
        }
    }
    while lines.first() == Some(&"") {
        lines.remove(0);
    }
    while lines.last() == Some(&"") {
        lines.pop();
    }
    let mut output = lines.join("\n");
    if !output.is_empty() {
        output.push('\n');
    }
    output
}

pub(super) fn workflow_transform_rows_v2_handler(
    state: &AppState,
    input: Value,
) -> Result<Value, String> {
    let req = parse_workflow_input::<TransformRowsReq>(input)?;
    let resp = run_transform_rows_v2_with_cache(
        req,
        None,
        Some(&state.transform_cache),
        Some(&state.metrics),
    )?;
    serialize_workflow_output(resp)
}

pub(super) fn workflow_plugin_health_v1_handler(
    _: &AppState,
    input: Value,
) -> Result<Value, String> {
    let req = parse_workflow_input::<PluginHealthReq>(input)?;
    let plugin = safe_pkg_token(&req.plugin)?;
    let details = run_plugin_healthcheck(&plugin, req.tenant_id.as_deref())?;
    Ok(json!({
        "ok": true,
        "operator": "plugin_health_v1",
        "status": "done",
        "plugin": plugin,
        "details": details
    }))
}

pub(super) fn workflow_schema_registry_v2_register_handler(
    state: &AppState,
    input: Value,
) -> Result<Value, String> {
    let req = parse_workflow_input::<SchemaRegisterReq>(input)?;
    let mut resp = run_schema_registry_register_v1(state, req)?;
    resp.operator = "schema_registry_v2_register".to_string();
    serialize_workflow_output(resp)
}

pub(super) fn workflow_schema_registry_v2_get_handler(
    state: &AppState,
    input: Value,
) -> Result<Value, String> {
    let req = parse_workflow_input::<SchemaGetReq>(input)?;
    let mut resp = run_schema_registry_get_v1(state, req)?;
    resp.operator = "schema_registry_v2_get".to_string();
    serialize_workflow_output(resp)
}

pub(super) fn workflow_schema_registry_v2_infer_handler(
    state: &AppState,
    input: Value,
) -> Result<Value, String> {
    let req = parse_workflow_input::<SchemaInferReq>(input)?;
    let mut resp = run_schema_registry_infer_v1(state, req)?;
    resp.operator = "schema_registry_v2_infer".to_string();
    serialize_workflow_output(resp)
}

pub(super) fn workflow_ingest_files_handler(_: &AppState, input: Value) -> Result<Value, String> {
    let paths = desktop_input_paths(&input)?;
    let mut documents = Vec::with_capacity(paths.len());
    let mut contents = Vec::with_capacity(paths.len());
    let mut total_bytes = 0u64;
    for path in paths {
        let bytes = fs::read(&path)
            .map_err(|err| format!("ingest_files cannot read '{}': {err}", path.display()))?;
        let content = String::from_utf8(bytes)
            .map_err(|_| format!("ingest_files requires UTF-8 text: '{}'", path.display()))?;
        total_bytes += content.len() as u64;
        documents.push(json!({
            "path": path.to_string_lossy(),
            "bytes": content.len(),
            "sha256": sha256_text(&content),
        }));
        contents.push(content);
    }
    let content = contents.join("\n\n");
    Ok(json!({
        "ok": true,
        "operator": "ingest_files",
        "status": "done",
        "documents": documents,
        "document_count": documents.len(),
        "total_bytes": total_bytes,
        "content": content,
        "sha256": sha256_text(&content),
    }))
}

pub(super) fn workflow_clean_md_handler(_: &AppState, input: Value) -> Result<Value, String> {
    let source = workflow_content(&input)
        .ok_or_else(|| "clean_md requires predecessor content".to_string())?;
    let content = normalize_markdown(&source);
    if content.trim().is_empty() {
        return Err("clean_md produced empty content".to_string());
    }
    let job_root = input
        .get("job_context")
        .and_then(Value::as_object)
        .and_then(|context| context.get("job_root"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "clean_md requires job_context.job_root".to_string())?;
    let stage_dir = Path::new(job_root).join("stage");
    fs::create_dir_all(&stage_dir)
        .map_err(|err| format!("clean_md cannot create '{}': {err}", stage_dir.display()))?;
    let corpus_path = stage_dir.join("canonical_input.md");
    fs::write(&corpus_path, content.as_bytes())
        .map_err(|err| format!("clean_md cannot write '{}': {err}", corpus_path.display()))?;
    Ok(json!({
        "ok": true,
        "operator": "clean_md",
        "status": "done",
        "job_id": input.get("job_id").cloned().unwrap_or_else(|| json!("")),
        "canonical_path": corpus_path.to_string_lossy(),
        "content": content,
        "chars": content.chars().count(),
        "sha256": sha256_text(&content),
        "rust_v2_used": true,
        "warnings": [],
    }))
}

pub(super) fn workflow_compute_rust_handler(_: &AppState, input: Value) -> Result<Value, String> {
    let text = workflow_content(&input)
        .ok_or_else(|| "compute_rust requires predecessor content".to_string())?;
    let resp = run_compute_metrics(ComputeReq {
        run_id: input
            .get("run_id")
            .and_then(Value::as_str)
            .map(str::to_string),
        text: text.clone(),
    })?;
    let mut output = serialize_workflow_output(resp)?;
    if let Some(map) = output.as_object_mut() {
        map.insert("operator".to_string(), json!("compute_rust"));
        map.insert("content".to_string(), json!(text));
    }
    Ok(output)
}

pub(super) fn workflow_ai_refine_handler(_: &AppState, input: Value) -> Result<Value, String> {
    let detail = input
        .get("workflow_inputs")
        .and_then(Value::as_object)
        .and_then(|map| {
            map.values()
                .find_map(|value| value.get("detail").and_then(Value::as_str))
        })
        .unwrap_or("");
    Ok(json!({
        "ok": true,
        "operator": "ai_refine",
        "status": "done",
        "ai_mode": "compat",
        "ai_text_chars": detail.len(),
        "detail": detail,
    }))
}

pub(super) fn workflow_ai_audit_handler(_: &AppState, input: Value) -> Result<Value, String> {
    let should_block = input
        .get("config")
        .and_then(Value::as_object)
        .and_then(|config| config.get("force_block"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Ok(json!({
        "ok": !should_block,
        "operator": "ai_audit",
        "status": if should_block { "quality_blocked" } else { "done" },
        "passed": !should_block,
        "reasons": if should_block { json!(["forced_block"]) } else { json!([]) },
        "metrics_hash": "",
        "ai_hash": "",
    }))
}

pub(super) fn workflow_md_output_handler(_: &AppState, input: Value) -> Result<Value, String> {
    let content = workflow_content(&input)
        .ok_or_else(|| "md_output requires reviewed predecessor content".to_string())?;
    let job_root = input
        .get("job_context")
        .and_then(Value::as_object)
        .and_then(|context| context.get("job_root"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "md_output requires job_context.job_root".to_string())?;
    let artifacts_dir = Path::new(job_root).join("artifacts");
    fs::create_dir_all(&artifacts_dir).map_err(|err| {
        format!(
            "md_output cannot create '{}': {err}",
            artifacts_dir.display()
        )
    })?;
    let path = artifacts_dir.join("workflow_summary.md");
    fs::write(&path, content.as_bytes())
        .map_err(|err| format!("md_output cannot write '{}': {err}", path.display()))?;
    let sha256 = sha256_text(&content);
    Ok(json!({
        "ok": true,
        "operator": "md_output",
        "status": "done",
        "artifact_id": "workflow_summary_001",
        "kind": "md",
        "path": path.to_string_lossy(),
        "bytes": content.len(),
        "sha256": sha256,
    }))
}

pub(super) fn workflow_sql_chart_v1_handler(_: &AppState, input: Value) -> Result<Value, String> {
    let cfg = input.as_object().cloned().unwrap_or_default();
    let rows = cfg
        .get("rows")
        .and_then(Value::as_array)
        .cloned()
        .or_else(|| {
            cfg.get("workflow_inputs")
                .and_then(Value::as_object)
                .and_then(|map| {
                    map.values()
                        .find_map(|value| value.get("rows").and_then(Value::as_array).cloned())
                })
        })
        .unwrap_or_default();
    let category_field = cfg
        .get("category_field")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("category");
    let value_field = cfg
        .get("value_field")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("value");
    let series_field = cfg
        .get("series_field")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("series");
    let chart_type = cfg
        .get("chart_type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("bar");
    let top_n = cfg
        .get("top_n")
        .and_then(Value::as_u64)
        .map(|value| value.max(1) as usize)
        .unwrap_or(100);

    let mut grouped: HashMap<String, HashMap<String, f64>> = HashMap::new();
    let mut categories = Vec::<String>::new();
    let mut series_names = Vec::<String>::new();
    for row in &rows {
        let Some(obj) = row.as_object() else {
            continue;
        };
        let category = value_to_string(obj.get(category_field).unwrap_or(&Value::Null));
        if !grouped.contains_key(&category) {
            categories.push(category.clone());
            grouped.insert(category.clone(), HashMap::new());
        }
        let series = value_to_string(obj.get(series_field).unwrap_or(&Value::Null));
        if !series_names.iter().any(|item| item == &series) {
            series_names.push(series.clone());
        }
        let value = obj
            .get(value_field)
            .and_then(Value::as_f64)
            .unwrap_or_else(|| {
                obj.get(value_field)
                    .map(value_to_string)
                    .and_then(|text| text.parse::<f64>().ok())
                    .unwrap_or(0.0)
            });
        let entry = grouped
            .entry(category)
            .or_default()
            .entry(series)
            .or_insert(0.0);
        *entry += value;
    }

    categories.truncate(top_n);
    let series = series_names
        .into_iter()
        .map(|name| {
            json!({
                "name": name,
                "data": categories
                    .iter()
                    .map(|category| grouped.get(category).and_then(|bucket| bucket.get(&name)).copied().unwrap_or(0.0))
                    .collect::<Vec<_>>()
            })
        })
        .collect::<Vec<_>>();

    Ok(json!({
        "ok": true,
        "operator": "sql_chart_v1",
        "status": "done",
        "chart_type": chart_type,
        "categories": categories,
        "series": series,
        "rows_in": rows.len(),
    }))
}

pub(super) fn workflow_manual_review_handler(_: &AppState, input: Value) -> Result<Value, String> {
    let params = input
        .get("params")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let review_key = input
        .get("review_key")
        .or_else(|| params.get("review_key"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| "manual_review".to_string());
    let review_bag = params
        .get("manual_review")
        .and_then(Value::as_object)
        .and_then(|bag| bag.get(&review_key))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let reviewer = review_bag
        .get("reviewer")
        .and_then(Value::as_str)
        .or_else(|| input.get("default_reviewer").and_then(Value::as_str))
        .or_else(|| params.get("default_reviewer").and_then(Value::as_str))
        .unwrap_or("unassigned");
    let comment = review_bag
        .get("comment")
        .and_then(Value::as_str)
        .or_else(|| input.get("default_comment").and_then(Value::as_str))
        .or_else(|| params.get("default_comment").and_then(Value::as_str))
        .unwrap_or("");
    if review_bag
        .get("approved")
        .and_then(Value::as_bool)
        .is_none()
    {
        return Ok(json!({
            "ok": false,
            "operator": "manual_review",
            "status": "pending_review",
            "review_key": review_key,
            "reviewer": reviewer,
            "comment": comment,
            "pending_reviews": [{
                "run_id": input.get("run_id").cloned().unwrap_or_else(|| json!("")),
                "workflow_id": input.get("job_id").cloned().unwrap_or_else(|| json!("")),
                "node_id": input.get("step_id").cloned().unwrap_or_else(|| json!(review_key)),
                "review_key": review_key,
                "reviewer": reviewer,
                "comment": comment,
                "status": "pending",
            }],
        }));
    }
    let approved = review_bag
        .get("approved")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let content = workflow_content(&input);
    Ok(json!({
        "ok": approved,
        "operator": "manual_review",
        "status": if approved { "approved" } else { "rejected" },
        "approved": approved,
        "review_key": review_key,
        "reviewer": reviewer,
        "comment": comment,
        "content": content,
    }))
}

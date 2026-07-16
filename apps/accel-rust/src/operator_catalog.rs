use crate::operators::workflow::workflow_step_operator_names;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[path = "operator_catalog_data.rs"]
mod data;

#[derive(Clone, Debug)]
pub(crate) struct OperatorMetadata {
    pub(crate) operator: String,
    pub(crate) version: Option<String>,
    pub(crate) domain: &'static str,
    pub(crate) catalog: &'static str,
    pub(crate) streaming: bool,
    pub(crate) cache: bool,
    pub(crate) checkpoint: bool,
    pub(crate) io_contract: bool,
}

impl OperatorMetadata {
    fn new(operator: impl Into<String>, domain: &'static str, catalog: &'static str) -> Self {
        let operator = operator.into();
        Self {
            version: data::infer_operator_version(&operator),
            operator,
            domain,
            catalog,
            streaming: false,
            cache: false,
            checkpoint: false,
            io_contract: false,
        }
    }

    fn with_capabilities(
        mut self,
        streaming: bool,
        cache: bool,
        checkpoint: bool,
        io_contract: bool,
    ) -> Self {
        self.streaming = streaming;
        self.cache = cache;
        self.checkpoint = checkpoint;
        self.io_contract = io_contract;
        self
    }

    pub(crate) fn to_capabilities_item(&self) -> Value {
        let mut out = json!({
            "operator": self.operator.clone(),
            "streaming": self.streaming,
            "cache": self.cache,
            "checkpoint": self.checkpoint,
            "io_contract": self.io_contract,
            "domain": self.domain,
            "catalog": self.catalog,
        });
        if let Some(version) = &self.version
            && let Some(obj) = out.as_object_mut()
        {
            obj.insert("version".to_string(), json!(version));
        }
        out
    }

    pub(crate) fn to_workflow_resolution_metadata(&self) -> Value {
        let mut out = json!({
            "operator": self.operator.clone(),
            "domain": self.domain,
            "catalog": self.catalog,
            "capabilities": {
                "streaming": self.streaming,
                "cache": self.cache,
                "checkpoint": self.checkpoint,
                "io_contract": self.io_contract,
            }
        });
        if let Some(version) = &self.version
            && let Some(obj) = out.as_object_mut()
        {
            obj.insert("version".to_string(), json!(version));
        }
        out
    }
}

pub(crate) fn capability_catalog_entries() -> Vec<OperatorMetadata> {
    data::published_operator_catalog().to_vec()
}

pub(crate) fn workflow_catalog_entries() -> Vec<OperatorMetadata> {
    let mut items = workflow_step_operator_names()
        .into_iter()
        .filter_map(resolve_operator_metadata)
        .collect::<Vec<_>>();
    items.sort_by(|a, b| a.operator.cmp(&b.operator));
    items
}

const DESKTOP_PRODUCT_OPERATORS: &[&str] = &[
    "aggregate_rows_v2",
    "clean_md",
    "columnar_eval_v1",
    "compute_rust",
    "ingest_files",
    "join_rows_v2",
    "load_rows_v3",
    "manual_review",
    "md_output",
    "query_lang_v1",
    "sql_chart_v1",
];

const SERVICE_ONLY_OPERATORS: &[&str] = &["data_source_browser_v1", "save_rows_v1", "workflow_run"];

pub(crate) fn operator_manifest() -> Value {
    let workflow_names = workflow_step_operator_names()
        .into_iter()
        .map(str::to_string)
        .collect::<BTreeSet<_>>();
    let product_names = DESKTOP_PRODUCT_OPERATORS
        .iter()
        .map(|name| (*name).to_string())
        .collect::<BTreeSet<_>>();

    let mut known = BTreeMap::<String, OperatorMetadata>::new();
    for entry in workflow_catalog_entries()
        .into_iter()
        .chain(capability_catalog_entries())
    {
        known.entry(entry.operator.clone()).or_insert(entry);
    }
    for name in SERVICE_ONLY_OPERATORS {
        let entry = resolve_operator_metadata(name)
            .unwrap_or_else(|| panic!("missing Rust operator metadata for {name}"));
        known.entry(entry.operator.clone()).or_insert(entry);
    }

    let operators = known
        .into_values()
        .map(|entry| {
            let is_product = product_names.contains(&entry.operator);
            let mut item = json!({
                "operator": entry.operator,
                "version": entry.version,
                "domain": entry.domain,
                "source_module": entry.catalog,
                "published": is_product,
                "workflow_exposable": workflow_names.contains(&entry.operator),
                "desktop_exposable": is_product,
                "palette_hidden": data::infer_palette_hidden(&entry.operator),
                "direct_http_only": false,
                "internal_only": !is_product,
                "capabilities": {
                    "streaming": entry.streaming,
                    "cache": entry.cache,
                    "checkpoint": entry.checkpoint,
                    "io_contract": entry.io_contract,
                }
            });
            if entry.operator == "transform_rows_v2"
                && let Some(obj) = item.as_object_mut()
            {
                obj.insert(
                    "contracts".to_string(),
                    json!({
                        "request_schema": "#/components/schemas/TransformRowsReq",
                        "response_schema": "#/components/schemas/TransformRowsResp",
                        "rules_schema": "#/components/schemas/TransformRowsRuleSet",
                        "schema_hint_schema": "#/components/schemas/TransformRowsSchemaHint",
                        "audit_schema": "#/components/schemas/TransformRowsAudit",
                    }),
                );
            }
            item
        })
        .collect::<Vec<_>>();

    let count = |field: &str| {
        operators
            .iter()
            .filter(|item| item.get(field).and_then(Value::as_bool) == Some(true))
            .count()
    };
    json!({
        "manifest_version": "v1",
        "authority": "rust_operator_catalog",
        "owner": "apps/accel-rust",
        "source_inputs": [
            "apps/accel-rust/src/operator_catalog.rs",
            "apps/accel-rust/src/operator_catalog_data.rs",
            "apps/accel-rust/src/operators/workflow/engine.rs"
        ],
        "operators": operators,
        "summary": {
            "known_operator_count": operators.len(),
            "published_operator_count": count("published"),
            "workflow_exposable_count": count("workflow_exposable"),
            "desktop_exposable_count": count("desktop_exposable"),
            "direct_http_only_count": count("direct_http_only"),
            "internal_only_count": count("internal_only"),
        }
    })
}

pub(crate) fn metadata_domain_summaries(entries: &[OperatorMetadata]) -> Vec<Value> {
    let mut grouped: std::collections::BTreeMap<&'static str, Vec<String>> =
        std::collections::BTreeMap::new();
    for entry in entries {
        grouped
            .entry(entry.domain)
            .or_default()
            .push(entry.operator.clone());
    }
    grouped
        .into_iter()
        .map(|(name, operators)| {
            json!({
                "name": name,
                "operator_count": operators.len(),
                "operators": operators,
            })
        })
        .collect()
}

fn resolve_workflow_only_operator_metadata(operator: &str) -> Option<OperatorMetadata> {
    match operator {
        "ingest_files" => Some(OperatorMetadata::new(
            operator,
            "transform",
            "workflow.local_ingest",
        )),
        "clean_md" => Some(OperatorMetadata::new(
            operator,
            "transform",
            "workflow.local_transform",
        )),
        "compute_rust" => Some(OperatorMetadata::new(
            operator,
            "execution",
            "workflow.local_compute",
        )),
        "manual_review" => Some(OperatorMetadata::new(
            operator,
            "governance",
            "workflow.local_review",
        )),
        "ai_refine" => Some(OperatorMetadata::new(
            operator,
            "intelligence",
            "workflow.local_ai",
        )),
        "ai_audit" => Some(OperatorMetadata::new(
            operator,
            "governance",
            "workflow.local_ai",
        )),
        "md_output" => Some(OperatorMetadata::new(
            operator,
            "execution",
            "workflow.local_output",
        )),
        "sql_chart_v1" => Some(OperatorMetadata::new(
            operator,
            "analysis",
            "workflow.local_output",
        )),
        _ => None,
    }
}

pub(crate) fn resolve_operator_metadata(operator: &str) -> Option<OperatorMetadata> {
    let normalized = data::normalize_operator(operator);
    if normalized.is_empty() {
        return None;
    }
    if let Some(entry) = data::published_operator_catalog()
        .iter()
        .find(|entry| entry.operator == normalized)
    {
        return Some(entry.clone());
    }
    if let Some(entry) = resolve_workflow_only_operator_metadata(&normalized) {
        return Some(entry);
    }
    let (domain, catalog) = data::infer_domain_catalog(&normalized)?;
    Some(
        OperatorMetadata::new(normalized.clone(), domain, catalog).with_capabilities(
            data::infer_streaming(&normalized),
            data::infer_cache(&normalized),
            data::infer_checkpoint(&normalized),
            data::infer_io_contract(&normalized),
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn workflow_catalog_entries_cover_registered_workflow_steps() {
        let workflow_ops = workflow_step_operator_names()
            .into_iter()
            .map(|item| item.to_string())
            .collect::<BTreeSet<_>>();
        let catalog_ops = workflow_catalog_entries()
            .into_iter()
            .map(|entry| entry.operator)
            .collect::<BTreeSet<_>>();
        assert_eq!(catalog_ops, workflow_ops);
    }

    #[test]
    fn domain_summaries_group_entries() {
        let entries = vec![
            resolve_operator_metadata("transform_rows_v2").expect("transform_rows_v2"),
            resolve_operator_metadata("transform_rows_v3").expect("transform_rows_v3"),
            resolve_operator_metadata("io_contract_v1").expect("io_contract_v1"),
        ];
        let domains = metadata_domain_summaries(&entries);
        assert!(domains.iter().any(|item| {
            item.get("name").and_then(|v| v.as_str()) == Some("transform")
                && item.get("operator_count").and_then(|v| v.as_u64()) == Some(2)
        }));
        assert!(
            domains
                .iter()
                .any(|item| { item.get("name").and_then(|v| v.as_str()) == Some("governance") })
        );
    }

    #[test]
    fn operator_manifest_publishes_only_the_desktop_product_palette() {
        let manifest = operator_manifest();
        let items = manifest["operators"].as_array().expect("operators");
        let published = items
            .iter()
            .filter(|item| item["published"] == true)
            .filter_map(|item| item["operator"].as_str())
            .collect::<BTreeSet<_>>();
        let expected = DESKTOP_PRODUCT_OPERATORS
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        assert_eq!(published, expected);
        assert!(items.iter().all(|item| {
            item["workflow_exposable"] != true || item["operator"] != "workflow_run"
        }));
    }
}

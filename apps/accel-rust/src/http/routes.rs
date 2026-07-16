use crate::transform_support::operator_allowed_for_tenant;
use accel_rust::app_state::AppState;
use axum::{
    Json,
    Router,
    body::Body,
    extract::Request,
    middleware::{self, Next},
    response::Response,
};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug)]
pub(crate) struct RouteContract {
    pub(crate) method: &'static str,
    pub(crate) path: &'static str,
    pub(crate) operation_id: &'static str,
}

macro_rules! define_route_group {
    ($fn_name:ident, $contracts_name:ident, { $($method:ident $path:literal => $handler:path, $operation_id:literal;)+ }) => {
        pub(super) const $contracts_name: &[super::RouteContract] = &[
            $(super::RouteContract {
                method: stringify!($method),
                path: $path,
                operation_id: $operation_id,
            },)+
        ];

        pub(super) fn $fn_name() -> axum::Router<accel_rust::app_state::AppState> {
            axum::Router::new()
                $(.route($path, axum::routing::$method($handler)))+
        }
    };
    (guarded $fn_name:ident, $contracts_name:ident, { $($method:ident $path:literal => $handler:path, $operation_id:literal;)+ }) => {
        pub(super) const $contracts_name: &[super::RouteContract] = &[
            $(super::RouteContract {
                method: stringify!($method),
                path: $path,
                operation_id: $operation_id,
            },)+
        ];

        pub(super) fn $fn_name() -> axum::Router<accel_rust::app_state::AppState> {
            super::operator_guarded(
                axum::Router::new()
                    $(.route($path, axum::routing::$method($handler)))+
            )
        }
    };
}

#[path = "routes_support.rs"]
mod support;

#[path = "routes/system.rs"]
mod system;
#[path = "routes/transform.rs"]
mod transform;
#[path = "routes/table.rs"]
mod table;
#[path = "routes/integration.rs"]
mod integration;
#[path = "routes/storage_schema.rs"]
mod storage_schema;
#[path = "routes/analysis.rs"]
mod analysis;
#[path = "routes/governance.rs"]
mod governance;
#[path = "routes/orchestration.rs"]
mod orchestration;

pub(super) fn operator_guarded(router: Router<AppState>) -> Router<AppState> {
    router.route_layer(middleware::from_fn(enforce_operator_route_policy))
}

async fn enforce_operator_route_policy(request: Request, next: Next) -> Response {
    let path = request.uri().path().to_string();
    let Some(operator) = support::operator_name_from_path(&path) else {
        return next.run(request).await;
    };

    let (parts, body) = request.into_parts();
    let bytes = match support::request_body_bytes(&parts.method, body).await {
        Ok(bytes) => bytes,
        Err(err) => return support::bad_request_response(&operator, &err),
    };
    let tenant_id = support::tenant_from_query(parts.uri.query())
        .or_else(|| support::tenant_from_body_bytes(&bytes));

    if !operator_allowed_for_tenant(&operator, tenant_id.as_deref()) {
        return support::forbidden_response(&operator, tenant_id.as_deref());
    }

    let request = Request::from_parts(parts, Body::from(bytes));
    next.run(request).await
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .merge(system::system_routes())
        .merge(transform::transform_routes())
        .merge(table::table_routes())
        .merge(integration::integration_routes())
        .merge(storage_schema::storage_schema_routes())
        .merge(analysis::analysis_routes())
        .merge(governance::governance_routes())
        .merge(orchestration::orchestration_routes())
        .with_state(state)
}

pub(crate) fn route_contracts() -> Vec<RouteContract> {
    [
        system::SYSTEM_CONTRACTS,
        transform::TRANSFORM_CONTRACTS,
        table::TABLE_CONTRACTS,
        integration::INTEGRATION_CONTRACTS,
        storage_schema::STORAGE_SCHEMA_CONTRACTS,
        analysis::ANALYSIS_CONTRACTS,
        governance::GOVERNANCE_CONTRACTS,
        orchestration::ORCHESTRATION_CONTRACTS,
    ]
    .into_iter()
    .flatten()
    .copied()
    .collect()
}

pub(crate) fn openapi_document() -> Value {
    let mut document: Value = serde_yaml::from_str(include_str!(
        "../../../../contracts/rust/openapi.v2.yaml"
    ))
    .expect("embedded Rust OpenAPI template must parse");
    let root = document
        .as_object_mut()
        .expect("embedded Rust OpenAPI must be an object");
    root.remove("servers");

    let previous_paths = root
        .remove("paths")
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut paths = Map::new();
    let mut operation_ids = BTreeSet::new();
    for contract in route_contracts() {
        assert!(
            operation_ids.insert(contract.operation_id),
            "duplicate Rust OpenAPI operationId: {}",
            contract.operation_id
        );
        let mut operation = previous_paths
            .get(contract.path)
            .and_then(Value::as_object)
            .and_then(|path_item| path_item.get(contract.method))
            .cloned()
            .unwrap_or_else(|| generic_operation(contract));
        operation["operationId"] = json!(contract.operation_id);
        paths
            .entry(contract.path.to_string())
            .or_insert_with(|| Value::Object(Map::new()))[contract.method] = operation;
    }
    root.insert("paths".to_string(), Value::Object(paths));
    root.insert(
        "x-aiwf-generated-by".to_string(),
        json!("apps/accel-rust route registry"),
    );
    document
}

fn generic_operation(contract: RouteContract) -> Value {
    let mut operation = json!({
        "summary": "Internal Rust runtime operation",
        "operationId": contract.operation_id,
        "responses": {
            "200": {
                "description": "successful response",
                "content": {
                    "application/json": { "schema": {} }
                }
            }
        }
    });
    if contract.method != "get" {
        operation["requestBody"] = json!({
            "required": true,
            "content": {
                "application/json": { "schema": {} }
            }
        });
    }
    operation
}

pub(super) async fn openapi_document_handler() -> Json<Value> {
    Json(openapi_document())
}

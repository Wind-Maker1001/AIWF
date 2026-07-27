use super::*;

#[tokio::test]
async fn workflow_contract_validation_endpoint_returns_invalid_with_error_items() {
    let state = AppState {
        service: "accel-rust".to_string(),
        tasks: Arc::new(Mutex::new(HashMap::<String, TaskState>::new())),
        metrics: Arc::new(Mutex::new(ServiceMetrics::default())),
        task_cfg: Arc::new(Mutex::new(TaskStoreConfig {
            ttl_sec: 3600,
            max_tasks: 1000,
            store_path: None,
            remote_enabled: false,
            backend: "memory".to_string(),
            base_api_url: None,
            base_api_key: None,
            sql_host: "localhost".to_string(),
            sql_port: 1433,
            sql_db: "master".to_string(),
            sql_user: None,
            sql_password: None,
            sql_use_windows_auth: true,
        })),
        cancel_flags: Arc::new(Mutex::new(HashMap::new())),
        tenant_running: Arc::new(Mutex::new(HashMap::new())),
        idempotency_index: Arc::new(Mutex::new(HashMap::new())),
        transform_cache: Arc::new(Mutex::new(HashMap::new())),
        schema_registry: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = build_router(state);
    let request = json!({
        "workflow_definition": {
            "workflow_id": "wf_invalid",
            "version": "1.0.0",
            "nodes": [{ "id": "n1", "type": "unknown_future_node" }],
            "edges": [],
        },
        "allow_version_migration": false,
        "require_non_empty_nodes": true,
        "validation_scope": "run",
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/operators/workflow_contract_v1/validate")
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .expect("workflow contract validation request"),
        )
        .await
        .expect("workflow contract validation response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("workflow contract validation body");
    let payload: Value = serde_json::from_slice(&body).expect("workflow contract validation json");
    assert_eq!(payload.get("ok").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(payload.get("valid").and_then(|v| v.as_bool()), Some(false));
    assert_eq!(
        payload.get("status").and_then(|v| v.as_str()),
        Some("invalid")
    );
    assert_eq!(
        payload
            .pointer("/error_items/0/path")
            .and_then(|v| v.as_str()),
        Some("workflow.nodes"),
    );
    assert_eq!(
        payload
            .pointer("/error_items/0/code")
            .and_then(|v| v.as_str()),
        Some("unknown_node_type"),
    );
}

#[tokio::test]
async fn workflow_reference_run_endpoint_executes_published_cleaning_reference_and_rejects_legacy_alias()
 {
    let state = AppState {
        service: "accel-rust".to_string(),
        tasks: Arc::new(Mutex::new(HashMap::<String, TaskState>::new())),
        metrics: Arc::new(Mutex::new(ServiceMetrics::default())),
        task_cfg: Arc::new(Mutex::new(TaskStoreConfig {
            ttl_sec: 3600,
            max_tasks: 1000,
            store_path: None,
            remote_enabled: false,
            backend: "memory".to_string(),
            base_api_url: None,
            base_api_key: None,
            sql_host: "localhost".to_string(),
            sql_port: 1433,
            sql_db: "master".to_string(),
            sql_user: None,
            sql_password: None,
            sql_use_windows_auth: true,
        })),
        cancel_flags: Arc::new(Mutex::new(HashMap::new())),
        tenant_running: Arc::new(Mutex::new(HashMap::new())),
        idempotency_index: Arc::new(Mutex::new(HashMap::new())),
        transform_cache: Arc::new(Mutex::new(HashMap::new())),
        schema_registry: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = build_router(state);
    let bus_root = std::env::temp_dir().join(format!(
        "aiwf-accel-ref-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis()
    ));
    let _env = TestEnvGuard::set(&[("AIWF_BUS", bus_root.to_string_lossy().to_string())]);
    let request = json!({
        "job_id": "job_ref_1",
        "published_version_id": "ver_cleaning_001",
        "trace_id": "trace-ref",
        "job_context": {
            "job_root": bus_root.join("jobs").join("job_ref_1").to_string_lossy().to_string()
        },
        "params": {
            "rows": [{ "id": 1, "amount": 10.0 }],
            "office_outputs_enabled": false
        },
        "workflow_definition": {
            "workflow_id": "cleaning",
            "version": "workflow.v1",
            "nodes": [{ "id": "cleaning", "type": "cleaning", "config": {} }],
            "edges": []
        }
    });

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/operators/workflow_reference_run_v1")
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .expect("workflow reference run request"),
        )
        .await
        .expect("workflow reference run response");
    let status = response.status();
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("workflow reference run body");
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let payload: Value = serde_json::from_slice(&body).expect("workflow reference run json");
    assert_eq!(payload.get("ok").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(
        payload.get("workflow_id").and_then(|v| v.as_str()),
        Some("cleaning")
    );
    assert_eq!(
        payload.get("published_version_id").and_then(|v| v.as_str()),
        Some("ver_cleaning_001")
    );
    assert_eq!(
        payload
            .pointer("/execution/operator")
            .and_then(|v| v.as_str()),
        Some("workflow_run"),
    );
    assert_eq!(
        payload
            .pointer("/final_output/operator")
            .and_then(|v| v.as_str()),
        Some("cleaning"),
    );
    assert!(
        payload
            .pointer("/final_output/outputs/cleaned_parquet/path")
            .and_then(|v| v.as_str())
            .is_some(),
    );

    let legacy_response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/operators/workflow_reference_run_v1")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "version_id": "ver_legacy_001",
                        "published_version_id": "ver_cleaning_001",
                        "workflow_definition": {
                            "workflow_id": "wf_legacy",
                            "version": "1.0.0",
                            "nodes": [{ "id": "caps", "type": "capabilities_v1", "config": {} }],
                            "edges": []
                        }
                    })
                    .to_string(),
                ))
                .expect("legacy workflow reference request"),
        )
        .await
        .expect("legacy workflow reference response");
    assert_eq!(legacy_response.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn workflow_reference_run_endpoint_returns_structured_invalid_contract() {
    let state = AppState {
        service: "accel-rust".to_string(),
        tasks: Arc::new(Mutex::new(HashMap::<String, TaskState>::new())),
        metrics: Arc::new(Mutex::new(ServiceMetrics::default())),
        task_cfg: Arc::new(Mutex::new(TaskStoreConfig {
            ttl_sec: 3600,
            max_tasks: 1000,
            store_path: None,
            remote_enabled: false,
            backend: "memory".to_string(),
            base_api_url: None,
            base_api_key: None,
            sql_host: "localhost".to_string(),
            sql_port: 1433,
            sql_db: "master".to_string(),
            sql_user: None,
            sql_password: None,
            sql_use_windows_auth: true,
        })),
        cancel_flags: Arc::new(Mutex::new(HashMap::new())),
        tenant_running: Arc::new(Mutex::new(HashMap::new())),
        idempotency_index: Arc::new(Mutex::new(HashMap::new())),
        transform_cache: Arc::new(Mutex::new(HashMap::new())),
        schema_registry: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = build_router(state);
    let request = json!({
        "job_id": "job_ref",
        "published_version_id": "ver_invalid",
        "workflow_definition": {
            "workflow_id": "wf_invalid",
            "version": "1.0.0",
            "nodes": [{ "id": "n1", "type": "unknown_future_node" }],
            "edges": []
        }
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/operators/workflow_reference_run_v1")
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .expect("workflow reference invalid request"),
        )
        .await
        .expect("workflow reference invalid response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("workflow reference invalid body");
    let payload: Value = serde_json::from_slice(&body).expect("workflow reference invalid json");
    assert_eq!(payload.get("ok").and_then(|v| v.as_bool()), Some(false));
    assert_eq!(
        payload.get("status").and_then(|v| v.as_str()),
        Some("invalid")
    );
    assert_eq!(
        payload
            .pointer("/error_items/0/code")
            .and_then(|v| v.as_str()),
        Some("unknown_node_type"),
    );
}

#[tokio::test]
async fn workflow_reference_run_endpoint_executes_generic_workflow_step_plan() {
    let state = AppState {
        service: "accel-rust".to_string(),
        tasks: Arc::new(Mutex::new(HashMap::<String, TaskState>::new())),
        metrics: Arc::new(Mutex::new(ServiceMetrics::default())),
        task_cfg: Arc::new(Mutex::new(TaskStoreConfig {
            ttl_sec: 3600,
            max_tasks: 1000,
            store_path: None,
            remote_enabled: false,
            backend: "memory".to_string(),
            base_api_url: None,
            base_api_key: None,
            sql_host: "localhost".to_string(),
            sql_port: 1433,
            sql_db: "master".to_string(),
            sql_user: None,
            sql_password: None,
            sql_use_windows_auth: true,
        })),
        cancel_flags: Arc::new(Mutex::new(HashMap::new())),
        tenant_running: Arc::new(Mutex::new(HashMap::new())),
        idempotency_index: Arc::new(Mutex::new(HashMap::new())),
        transform_cache: Arc::new(Mutex::new(HashMap::new())),
        schema_registry: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = build_router(state);
    let request = json!({
        "job_id": "job_caps_1",
        "published_version_id": "ver_caps_001",
        "workflow_definition": {
            "workflow_id": "wf_caps",
            "version": "1.0.0",
            "nodes": [{ "id": "caps", "type": "capabilities_v1", "config": {} }],
            "edges": []
        }
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/operators/workflow_reference_run_v1")
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .expect("workflow reference generic request"),
        )
        .await
        .expect("workflow reference generic response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("workflow reference generic body");
    let payload: Value = serde_json::from_slice(&body).expect("workflow reference generic json");
    assert_eq!(payload.get("ok").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(
        payload
            .pointer("/compiled_plan/steps/0/operator")
            .and_then(|v| v.as_str()),
        Some("capabilities_v1"),
    );
}

#[tokio::test]
async fn workflow_draft_run_endpoint_executes_desktop_linear_graph() {
    let state = AppState {
        service: "accel-rust".to_string(),
        tasks: Arc::new(Mutex::new(HashMap::<String, TaskState>::new())),
        metrics: Arc::new(Mutex::new(ServiceMetrics::default())),
        task_cfg: Arc::new(Mutex::new(TaskStoreConfig {
            ttl_sec: 3600,
            max_tasks: 1000,
            store_path: None,
            remote_enabled: false,
            backend: "memory".to_string(),
            base_api_url: None,
            base_api_key: None,
            sql_host: "localhost".to_string(),
            sql_port: 1433,
            sql_db: "master".to_string(),
            sql_user: None,
            sql_password: None,
            sql_use_windows_auth: true,
        })),
        cancel_flags: Arc::new(Mutex::new(HashMap::new())),
        tenant_running: Arc::new(Mutex::new(HashMap::new())),
        idempotency_index: Arc::new(Mutex::new(HashMap::new())),
        transform_cache: Arc::new(Mutex::new(HashMap::new())),
        schema_registry: Arc::new(Mutex::new(HashMap::new())),
    };
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let job_root =
        std::env::temp_dir().join(format!("aiwf_desktop_e2e_{}_{}", std::process::id(), stamp));
    std::fs::create_dir_all(&job_root).expect("create workflow job root");
    let input_path = job_root.join("input.md");
    std::fs::write(&input_path, "\r\n# Title  \r\n\r\n\r\n\r\n- value 42  \r\n")
        .expect("write workflow input");
    let app = build_router(state);
    let request = json!({
        "job_id": "draft_run_1",
        "run_id": "draft_run_1",
        "job_context": { "job_root": job_root.to_string_lossy() },
        "params": {
            "input_files": [input_path.to_string_lossy()],
            "manual_review": {
                "content_release": {
                    "approved": true,
                    "reviewer": "desktop-acceptance"
                }
            }
        },
        "workflow_definition": {
            "workflow_id": "wf_draft",
            "version": "1.0.0",
            "nodes": [
                { "id": "n1", "type": "ingest_files", "config": {} },
                { "id": "n2", "type": "clean_md", "config": {} },
                { "id": "n3", "type": "compute_rust", "config": {} },
                { "id": "n4", "type": "manual_review", "config": { "review_key": "content_release" } },
                { "id": "n5", "type": "md_output", "config": {} }
            ],
            "edges": [
                { "from": "n1", "to": "n2" },
                { "from": "n2", "to": "n3" },
                { "from": "n3", "to": "n4" },
                { "from": "n4", "to": "n5" }
            ]
        }
    });
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/operators/workflow_draft_run_v1")
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .expect("workflow draft run request"),
        )
        .await
        .expect("workflow draft run response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("workflow draft run body");
    let payload: Value = serde_json::from_slice(&body).expect("workflow draft run json");
    assert_eq!(payload.get("ok").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(
        payload
            .get("workflow_definition_source")
            .and_then(|v| v.as_str()),
        Some("draft_inline")
    );
    assert_eq!(
        payload
            .pointer("/compiled_plan/ordered_node_ids/0")
            .and_then(|v| v.as_str()),
        Some("n1"),
    );
    assert_eq!(
        payload
            .pointer("/final_output/operator")
            .and_then(|v| v.as_str()),
        Some("md_output"),
    );
    assert_eq!(
        payload
            .pointer("/execution/context/n4/approved")
            .and_then(Value::as_bool),
        Some(true),
    );
    assert!(
        payload
            .pointer("/execution/context/n3/metrics/chars")
            .and_then(Value::as_u64)
            .unwrap_or_default()
            > 0
    );
    let artifact_path = payload
        .pointer("/final_output/path")
        .and_then(Value::as_str)
        .expect("artifact path");
    assert!(std::path::Path::new(artifact_path).is_file());
    assert_eq!(
        std::fs::read_to_string(artifact_path).expect("read artifact"),
        "# Title\n\n\n- value 42\n"
    );
    assert_eq!(
        payload
            .pointer("/final_output/sha256")
            .and_then(Value::as_str)
            .map(str::len),
        Some(64),
    );
    std::fs::remove_dir_all(&job_root).expect("remove workflow job root");
}

#[tokio::test]
async fn workflow_draft_run_endpoint_executes_sql_chart_node() {
    let state = AppState {
        service: "accel-rust".to_string(),
        tasks: Arc::new(Mutex::new(HashMap::<String, TaskState>::new())),
        metrics: Arc::new(Mutex::new(ServiceMetrics::default())),
        task_cfg: Arc::new(Mutex::new(TaskStoreConfig {
            ttl_sec: 3600,
            max_tasks: 1000,
            store_path: None,
            remote_enabled: false,
            backend: "memory".to_string(),
            base_api_url: None,
            base_api_key: None,
            sql_host: "localhost".to_string(),
            sql_port: 1433,
            sql_db: "master".to_string(),
            sql_user: None,
            sql_password: None,
            sql_use_windows_auth: true,
        })),
        cancel_flags: Arc::new(Mutex::new(HashMap::new())),
        tenant_running: Arc::new(Mutex::new(HashMap::new())),
        idempotency_index: Arc::new(Mutex::new(HashMap::new())),
        transform_cache: Arc::new(Mutex::new(HashMap::new())),
        schema_registry: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = build_router(state);
    let request = json!({
        "job_id": "draft_chart_1",
        "run_id": "draft_chart_1",
        "workflow_definition": {
            "workflow_id": "wf_chart",
            "version": "1.0.0",
            "nodes": [
                {
                    "id": "q1",
                    "type": "query_lang_v1",
                    "config": {
                        "rows": [
                            { "category": "books", "series": "north", "value": 12 },
                            { "category": "books", "series": "north", "value": 8 },
                            { "category": "games", "series": "north", "value": 5 }
                        ],
                        "query": "limit 10"
                    }
                },
                {
                    "id": "chart",
                    "type": "sql_chart_v1",
                    "config": {
                        "rows": [],
                        "input_map": {
                            "rows": { "from": "q1", "path": "rows" }
                        },
                        "chart_type": "bar",
                        "category_field": "category",
                        "value_field": "value",
                        "series_field": "series",
                        "top_n": 20
                    }
                }
            ],
            "edges": [
                { "from": "q1", "to": "chart" }
            ]
        }
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/operators/workflow_draft_run_v1")
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .expect("workflow draft chart request"),
        )
        .await
        .expect("workflow draft chart response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("workflow draft chart body");
    let payload: Value = serde_json::from_slice(&body).expect("workflow draft chart json");
    assert_eq!(payload.get("ok").and_then(|v| v.as_bool()), Some(true));
    assert_eq!(
        payload
            .pointer("/final_output/operator")
            .and_then(|v| v.as_str()),
        Some("sql_chart_v1"),
    );
    assert_eq!(
        payload
            .pointer("/final_output/categories/0")
            .and_then(|v| v.as_str()),
        Some("books"),
    );
    assert_eq!(
        payload
            .pointer("/final_output/series/0/name")
            .and_then(|v| v.as_str()),
        Some("north"),
    );
}

#[tokio::test]
async fn workflow_reference_run_endpoint_rejects_edge_missing_node() {
    let state = AppState {
        service: "accel-rust".to_string(),
        tasks: Arc::new(Mutex::new(HashMap::<String, TaskState>::new())),
        metrics: Arc::new(Mutex::new(ServiceMetrics::default())),
        task_cfg: Arc::new(Mutex::new(TaskStoreConfig {
            ttl_sec: 3600,
            max_tasks: 1000,
            store_path: None,
            remote_enabled: false,
            backend: "memory".to_string(),
            base_api_url: None,
            base_api_key: None,
            sql_host: "localhost".to_string(),
            sql_port: 1433,
            sql_db: "master".to_string(),
            sql_user: None,
            sql_password: None,
            sql_use_windows_auth: true,
        })),
        cancel_flags: Arc::new(Mutex::new(HashMap::new())),
        tenant_running: Arc::new(Mutex::new(HashMap::new())),
        idempotency_index: Arc::new(Mutex::new(HashMap::new())),
        transform_cache: Arc::new(Mutex::new(HashMap::new())),
        schema_registry: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = build_router(state);
    let request = json!({
        "job_id": "job_edge_1",
        "published_version_id": "ver_edge_001",
        "workflow_definition": {
            "workflow_id": "wf_edge",
            "version": "1.0.0",
            "nodes": [{ "id": "caps", "type": "capabilities_v1", "config": {} }],
            "edges": [{ "from": "caps", "to": "missing" }]
        }
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/operators/workflow_reference_run_v1")
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .expect("workflow reference edge invalid request"),
        )
        .await
        .expect("workflow reference edge invalid response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("workflow reference edge invalid body");
    let payload: Value =
        serde_json::from_slice(&body).expect("workflow reference edge invalid json");
    assert_eq!(
        payload.get("error").and_then(|v| v.as_str()),
        Some("edge to does not exist: missing")
    );
}

#[tokio::test]
async fn workflow_reference_run_endpoint_rejects_unsupported_when_semantics() {
    let state = AppState {
        service: "accel-rust".to_string(),
        tasks: Arc::new(Mutex::new(HashMap::<String, TaskState>::new())),
        metrics: Arc::new(Mutex::new(ServiceMetrics::default())),
        task_cfg: Arc::new(Mutex::new(TaskStoreConfig {
            ttl_sec: 3600,
            max_tasks: 1000,
            store_path: None,
            remote_enabled: false,
            backend: "memory".to_string(),
            base_api_url: None,
            base_api_key: None,
            sql_host: "localhost".to_string(),
            sql_port: 1433,
            sql_db: "master".to_string(),
            sql_user: None,
            sql_password: None,
            sql_use_windows_auth: true,
        })),
        cancel_flags: Arc::new(Mutex::new(HashMap::new())),
        tenant_running: Arc::new(Mutex::new(HashMap::new())),
        idempotency_index: Arc::new(Mutex::new(HashMap::new())),
        transform_cache: Arc::new(Mutex::new(HashMap::new())),
        schema_registry: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = build_router(state);
    let request = json!({
        "job_id": "job_when_1",
        "published_version_id": "ver_when_001",
        "workflow_definition": {
            "workflow_id": "wf_when",
            "version": "1.0.0",
            "nodes": [
              { "id": "caps", "type": "capabilities_v1", "config": {} },
              { "id": "next", "type": "capabilities_v1", "config": {} }
            ],
            "edges": [{ "from": "caps", "to": "next", "when": { "field": "approved" } }]
        }
    });

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/operators/workflow_reference_run_v1")
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .expect("workflow reference when invalid request"),
        )
        .await
        .expect("workflow reference when invalid response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("workflow reference when invalid body");
    let payload: Value =
        serde_json::from_slice(&body).expect("workflow reference when invalid json");
    assert_eq!(
        payload.get("error").and_then(|v| v.as_str()),
        Some("edge.when type unsupported: caps->next"),
    );
}

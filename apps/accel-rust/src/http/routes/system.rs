define_route_group!(system_routes, SYSTEM_CONTRACTS, {
    get "/health" => crate::http::health, "getHealth";
    get "/capabilities" => crate::http::capabilities_operator, "getCapabilities";
    get "/metrics" => crate::http::metrics, "getMetrics";
    get "/metrics_v2" => crate::http::metrics_v2, "getMetricsV2";
    get "/metrics_v2/prom" => crate::http::metrics_v2_prom, "getMetricsV2Prom";
    get "/openapi.json" => super::openapi_document_handler, "getOpenApi";
    post "/admin/reload_runtime_config" => crate::http::reload_runtime_config, "reloadRuntimeConfig";
});

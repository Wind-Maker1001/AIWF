define_route_group!(guarded integration_routes, INTEGRATION_CONTRACTS, {
    post "/operators/plugin_exec_v1" => crate::http::plugin_exec_v1_operator, "pluginExecV1";
    post "/operators/plugin_health_v1" => crate::http::plugin_health_v1_operator, "pluginHealthV1";
    post "/operators/plugin_registry_v1" => crate::http::plugin_registry_v1_operator, "pluginRegistryV1";
    post "/operators/plugin_operator_v1" => crate::http::plugin_operator_v1_operator, "pluginOperatorV1";
    post "/operators/rules_compile_v1" => crate::http::rules_compile_v1_operator, "rulesCompileV1";
    post "/operators/rules_package_v1/publish" => crate::http::rules_package_publish_v1_operator, "rulesPackagePublishV1";
    post "/operators/rules_package_v1/get" => crate::http::rules_package_get_v1_operator, "rulesPackageGetV1";
    post "/operators/udf_wasm_v1/apply" => crate::http::udf_wasm_v1_operator, "applyUdfWasmV1";
    post "/operators/udf_wasm_v2/apply" => crate::http::udf_wasm_v2_operator, "applyUdfWasmV2";
});

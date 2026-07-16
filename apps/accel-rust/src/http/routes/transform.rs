define_route_group!(guarded transform_routes, TRANSFORM_CONTRACTS, {
    post "/operators/cleaning" => crate::http::cleaning_operator, "cleaning";
    post "/operators/compute_metrics" => crate::http::compute_metrics_operator, "computeMetrics";
    post "/operators/transform_rows_v2" => crate::http::transform_rows_v2_operator, "transformRowsV2";
    post "/operators/transform_rows_v3" => crate::http::transform_rows_v3_operator, "transformRowsV3";
    get "/operators/transform_rows_v2/cache_stats" => crate::http::transform_rows_v2_cache_stats_operator, "getTransformRowsV2CacheStats";
    post "/operators/transform_rows_v2/cache_clear" => crate::http::transform_rows_v2_cache_clear_operator, "clearTransformRowsV2Cache";
    post "/operators/transform_rows_v2/stream" => crate::http::transform_rows_v2_stream_operator, "transformRowsV2Stream";
    post "/operators/transform_rows_v2/submit" => crate::http::transform_rows_v2_submit_operator, "submitTransformRowsV2";
    post "/operators/text_preprocess_v2" => crate::http::text_preprocess_v2_operator, "textPreprocessV2";
    post "/operators/postprocess_rows_v1" => crate::http::postprocess_rows_v1_operator, "postprocessRowsV1";
    post "/operators/normalize_schema_v1" => crate::http::normalize_schema_v1_operator, "normalizeSchemaV1";
    post "/operators/entity_extract_v1" => crate::http::entity_extract_v1_operator, "entityExtractV1";
    post "/operators/aggregate_pushdown_v1" => crate::http::aggregate_pushdown_v1_operator, "aggregatePushdownV1";
});

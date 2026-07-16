define_route_group!(guarded table_routes, TABLE_CONTRACTS, {
    post "/operators/join_rows_v1" => crate::http::join_rows_v1_operator, "joinRowsV1";
    post "/operators/join_rows_v2" => crate::http::join_rows_v2_operator, "joinRowsV2";
    post "/operators/join_rows_v3" => crate::http::join_rows_v3_operator, "joinRowsV3";
    post "/operators/join_rows_v4" => crate::http::join_rows_v4_operator, "joinRowsV4";
    post "/operators/aggregate_rows_v1" => crate::http::aggregate_rows_v1_operator, "aggregateRowsV1";
    post "/operators/aggregate_rows_v2" => crate::http::aggregate_rows_v2_operator, "aggregateRowsV2";
    post "/operators/aggregate_rows_v3" => crate::http::aggregate_rows_v3_operator, "aggregateRowsV3";
    post "/operators/aggregate_rows_v4" => crate::http::aggregate_rows_v4_operator, "aggregateRowsV4";
    post "/operators/quality_check_v1" => crate::http::quality_check_v1_operator, "qualityCheckV1";
    post "/operators/quality_check_v2" => crate::http::quality_check_v2_operator, "qualityCheckV2";
    post "/operators/quality_check_v3" => crate::http::quality_check_v3_operator, "qualityCheckV3";
    post "/operators/quality_check_v4" => crate::http::quality_check_v4_operator, "qualityCheckV4";
    post "/operators/window_rows_v1" => crate::http::window_rows_v1_operator, "windowRowsV1";
});

define_route_group!(orchestration_routes, ORCHESTRATION_CONTRACTS, {
    post "/workflow/run" => crate::http::workflow_run_operator, "workflowRun";
    get "/tasks/{task_id}" => crate::http::get_task_operator, "getTask";
    post "/tasks/{task_id}/cancel" => crate::http::cancel_task_operator, "cancelTask";
});

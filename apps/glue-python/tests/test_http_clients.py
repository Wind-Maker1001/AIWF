import unittest
from unittest.mock import patch

from aiwf import accel_client
from aiwf.flows.cleaning_transport import (
    base_step_start_impl,
    headers_from_params_impl,
)
from aiwf.generated import accel_rust_api_client, base_java_api_client


class _JsonResponse:
    status_code = 200
    text = ""

    def __init__(self, payload):
        self._payload = payload
        self.content = b"{}" if payload is not None else b""

    def json(self):
        return self._payload


class HttpClientTests(unittest.TestCase):
    def test_generated_base_client_materializes_lifecycle_route(self):
        with patch(
            "aiwf.generated.base_java_api_client.requests.request",
            return_value=_JsonResponse({"ok": True}),
        ) as request:
            base_java_api_client.start_lifecycle_step(
                {"ruleset_version": "v1"},
                path_params={"jobId": "job-1", "stepId": "cleaning"},
                query={"actor": "desktop"},
                api_key="secret",
                base_url="http://base",
            )

        self.assertEqual(request.call_args.args[0], "POST")
        self.assertEqual(
            request.call_args.args[1],
            "http://base/api/v1/jobs/job-1/steps/cleaning/start",
        )
        self.assertEqual(request.call_args.kwargs["params"], {"actor": "desktop"})
        self.assertEqual(request.call_args.kwargs["headers"], {"X-API-Key": "secret"})

    def test_lifecycle_adapter_uses_generated_method(self):
        with patch.object(base_java_api_client, "start_lifecycle_step", return_value={"ok": True}) as call:
            base_step_start_impl(
                base_url="http://base",
                job_id="job-1",
                step_id="cleaning",
                actor="desktop",
                ruleset_version="v1",
                input_uri="in",
                output_uri="out",
                params={"rows": []},
                headers={"X-API-Key": "secret"},
            )

        self.assertEqual(call.call_args.kwargs["path_params"], {"jobId": "job-1", "stepId": "cleaning"})
        self.assertEqual(call.call_args.kwargs["api_key"], "secret")

    def test_generated_rust_client_uses_declared_operation(self):
        with patch(
            "aiwf.generated.accel_rust_api_client.requests.request",
            return_value=_JsonResponse({"rows": [], "quality": {}}),
        ) as request:
            accel_rust_api_client.transform_rows_v3(
                {"rows": []},
                base_url="http://rust",
            )

        self.assertEqual(request.call_args.args[0], "POST")
        self.assertEqual(
            request.call_args.args[1],
            "http://rust/operators/transform_rows_v3",
        )

    def test_accel_adapter_calls_generated_transform_and_normalizes_response(self):
        with patch.object(
            accel_rust_api_client,
            "transform_rows_v3",
            return_value={
                "operator": "transform_rows_v3",
                "rows": [{"id": 1}],
                "quality": {"output_rows": 1},
                "trace_id": "trace-1",
                "audit": {"owner": "rust"},
            },
        ) as call:
            result = accel_client.transform_rows_v3_operator(
                raw_rows=[{"id": 1}],
                params={"job_id": "job-1", "accel_url": "http://rust"},
                rules={},
                quality_gates={},
                schema_hint={"source": "test"},
            )

        self.assertTrue(result["ok"])
        self.assertEqual(result["operation"], "transformRowsV3")
        self.assertEqual(result["rows"], [{"id": 1}])
        self.assertEqual(result["quality"]["rust_transform_trace_id"], "trace-1")
        self.assertEqual(call.call_args.kwargs["base_url"], "http://rust")

    def test_accel_adapter_rejects_invalid_generated_response_shape(self):
        with patch.object(
            accel_rust_api_client,
            "transform_rows_v2",
            return_value={"rows": "bad-shape", "quality": {}},
        ):
            result = accel_client.transform_rows_v2_operator(
                raw_rows=[{"id": 1}],
                params={},
                rules={},
                quality_gates={},
                schema_hint={},
            )

        self.assertFalse(result["ok"])
        self.assertIn("invalid response shape", result["error"])

    def test_callback_headers_ignore_user_supplied_api_key(self):
        headers = headers_from_params_impl({"api_key": "user-key"}, env_api_key="service-key")
        self.assertEqual(headers, {"X-API-Key": "service-key"})


if __name__ == "__main__":
    unittest.main()

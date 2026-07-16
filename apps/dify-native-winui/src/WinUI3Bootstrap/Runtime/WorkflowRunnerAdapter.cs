using System.Net;
using System.Text.Json;
using System.Text.Json.Nodes;
using AIWF.Native.Runtime.Generated;

namespace AIWF.Native.Runtime;

public sealed record WorkflowHttpResult(
    HttpStatusCode StatusCode,
    bool IsSuccessStatusCode,
    string Body);

public sealed class WorkflowRunnerAdapter
{
    private readonly AccelRustApiClient _accel;
    private readonly GluePythonApiClient _glue;
    private readonly BaseJavaApiClient _base;

    public WorkflowRunnerAdapter(HttpClient http)
    {
        _accel = new AccelRustApiClient(http);
        _glue = new GluePythonApiClient(http);
        _base = new BaseJavaApiClient(http);
    }

    public async Task<WorkflowHttpResult> CheckHealthAsync(
        string baseUrl,
        string? apiKey,
        CancellationToken cancellationToken = default)
    {
        return From(await _glue.HealthAsync(baseUrl, apiKey, cancellationToken: cancellationToken));
    }

    public async Task<WorkflowHttpResult> RunWorkflowReferenceAsync(
        string baseUrl,
        string? apiKey,
        string jobId,
        JsonObject payload,
        CancellationToken cancellationToken = default)
    {
        return From(await _base.RunLifecycleWorkflowReferenceAsync(
            baseUrl,
            apiKey,
            payload,
            pathParameters: new Dictionary<string, string> { ["jobId"] = jobId.Trim() },
            cancellationToken: cancellationToken));
    }

    public async Task<JsonObject> PrecheckCleaningAsync(
        string baseUrl,
        string? apiKey,
        JsonObject payload,
        CancellationToken cancellationToken = default)
    {
        return ParseRequiredJsonObject(From(await _glue.CleaningPrecheckAsync(
            baseUrl,
            apiKey,
            payload,
            cancellationToken: cancellationToken)));
    }

    public Task<WorkflowHttpResult> ValidateWorkflowContractV1RawAsync(
        string baseUrl,
        string? apiKey,
        JsonNode payload,
        CancellationToken cancellationToken = default) =>
        _accel.ValidateWorkflowContractV1Async(baseUrl, apiKey, payload, cancellationToken: cancellationToken);

    public Task<WorkflowHttpResult> RunWorkflowDraftV1Async(
        string baseUrl,
        string? apiKey,
        JsonNode payload,
        CancellationToken cancellationToken = default) =>
        _accel.RunWorkflowDraftV1Async(baseUrl, apiKey, payload, cancellationToken: cancellationToken);

    public Task<WorkflowHttpResult> RunWorkflowReferenceV1Async(
        string baseUrl,
        string? apiKey,
        JsonNode payload,
        CancellationToken cancellationToken = default) =>
        _accel.RunWorkflowReferenceV1Async(baseUrl, apiKey, payload, cancellationToken: cancellationToken);

    public async Task<JsonObject> ValidateWorkflowContractV1Async(
        string baseUrl,
        string? apiKey,
        JsonNode payload,
        CancellationToken cancellationToken = default)
    {
        var result = await ValidateWorkflowContractV1RawAsync(baseUrl, apiKey, payload, cancellationToken);
        return ParseRequiredJsonObject(result);
    }

    public async Task<JsonObject> DataSourceBrowserV1Async(
        string baseUrl,
        string? apiKey,
        JsonNode payload,
        CancellationToken cancellationToken = default)
    {
        return ParseRequiredJsonObject(await _accel.DataSourceBrowserV1Async(
            baseUrl,
            apiKey,
            payload,
            cancellationToken: cancellationToken));
    }

    public async Task<JsonObject> LoadRowsV3Async(
        string baseUrl,
        string? apiKey,
        JsonNode payload,
        CancellationToken cancellationToken = default)
    {
        return ParseRequiredJsonObject(await _accel.LoadRowsV3Async(
            baseUrl,
            apiKey,
            payload,
            cancellationToken: cancellationToken));
    }

    public async Task<JsonObject> RuntimeStatsV1Async(
        string baseUrl,
        string? apiKey,
        JsonNode payload,
        CancellationToken cancellationToken = default)
    {
        return ParseRequiredJsonObject(await _accel.RuntimeStatsV1Async(
            baseUrl,
            apiKey,
            payload,
            cancellationToken: cancellationToken));
    }

    private static JsonObject ParseRequiredJsonObject(WorkflowHttpResult result)
    {
        JsonNode? parsed = null;
        try
        {
            parsed = JsonNode.Parse(result.Body);
        }
        catch
        {
        }

        if (!result.IsSuccessStatusCode)
        {
            var message = parsed?["error"]?.GetValue<string>()
                ?? $"HTTP {(int)result.StatusCode}";
            throw new InvalidOperationException(message);
        }

        if (parsed is not JsonObject root)
        {
            throw new InvalidOperationException("JSON object response expected.");
        }

        return root;
    }

    private static WorkflowHttpResult From(GluePythonApiResponse response) =>
        new(response.StatusCode, response.IsSuccessStatusCode, response.Body);

    private static WorkflowHttpResult From(BaseJavaApiResponse response) =>
        new(response.StatusCode, response.IsSuccessStatusCode, response.Body);
}

using System.Text.Json.Nodes;
using System.Globalization;
using System.Net;
using AIWF.Native.Runtime.Generated;

namespace AIWF.Native.Runtime;

/// <summary>
/// The only runtime boundary visible to desktop UI and business coordinators.
/// Its operations are expressed in product terms and never expose transport,
/// ports, routes, or individual sidecars.
/// </summary>
public interface IDesktopRuntimeFacade : IAsyncDisposable
{
    Task<RuntimeReadiness> EnsureReadyAsync(CancellationToken cancellationToken = default);
    Task<WorkflowHttpResult> CheckHealthAsync(string? apiKey, CancellationToken cancellationToken = default);
    Task<JsonObject> PrecheckCleaningAsync(string? apiKey, JsonObject payload, CancellationToken cancellationToken = default);
    Task<string> EnsureLifecycleJobAsync(string? apiKey, string owner, string requestedJobId, CancellationToken cancellationToken = default);
    Task<WorkflowHttpResult> RunLifecycleReferenceAsync(string? apiKey, string jobId, JsonObject payload, CancellationToken cancellationToken = default);
    Task<WorkflowHttpResult> ValidateWorkflowAsync(JsonObject workflowDefinition, string? apiKey, CancellationToken cancellationToken = default);
    Task<JsonObject> ValidateWorkflowPayloadAsync(JsonNode payload, string? apiKey, CancellationToken cancellationToken = default);
    Task<WorkflowHttpResult> RunDraftAsync(JsonObject request, string? apiKey, CancellationToken cancellationToken = default);
    Task<WorkflowHttpResult> RunReferenceAsync(JsonObject request, string? apiKey, CancellationToken cancellationToken = default);
    Task<JsonObject> BrowseDataSourceAsync(JsonNode payload, string? apiKey, CancellationToken cancellationToken = default);
    Task<JsonObject> LoadRowsAsync(JsonNode payload, string? apiKey, CancellationToken cancellationToken = default);
    Task<JsonObject> GetRuntimeStatsAsync(JsonNode payload, string? apiKey, CancellationToken cancellationToken = default);

    Task<GovernanceControlPlaneBoundary> GetGovernanceControlPlaneBoundaryAsync(string? apiKey, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceManualReviewItem>> ListManualReviewsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceManualReviewItem>> ListManualReviewHistoryAsync(string? apiKey, int limit = 120, string? runId = null, string? reviewer = null, string? status = null, string? dateFrom = null, string? dateTo = null, CancellationToken cancellationToken = default);
    Task<GovernanceManualReviewItem> SubmitManualReviewAsync(string? apiKey, string runId, string reviewKey, bool approved, string reviewer, string comment, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceWorkflowRunItem>> ListWorkflowRunsAsync(string? apiKey, int limit = 80, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceWorkflowRunRecordItem>> ListWorkflowRunRecordsAsync(string? apiKey, int limit = 80, CancellationToken cancellationToken = default);
    Task<GovernanceWorkflowRunRecordDetail> GetWorkflowRunRecordAsync(string? apiKey, string runId, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceTimelineEntry>> GetWorkflowRunTimelineAsync(string? apiKey, string runId, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceFailureSummaryEntry>> GetWorkflowFailureSummaryAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceAuditEventItem>> ListWorkflowAuditEventsAsync(string? apiKey, int limit = 80, string? action = null, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceQualityRuleSetItem>> ListQualityRuleSetsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceRunBaselineItem>> ListRunBaselinesAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default);
    Task<GovernanceRunBaselineItem> SaveRunBaselineAsync(string? apiKey, string baselineId, string name, string runId, string workflowId, string createdAt, string notes, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceWorkflowVersionItem>> ListWorkflowVersionsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default);
    Task<GovernanceWorkflowVersionCompareResult> CompareWorkflowVersionsAsync(string? apiKey, string versionA, string versionB, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceWorkflowAppItem>> ListWorkflowAppsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default);
    Task<GovernanceSavedWorkflowVersionItem> SaveWorkflowVersionAsync(string? apiKey, string versionId, string workflowId, string workflowName, JsonObject workflowDefinition, CancellationToken cancellationToken = default);
    Task<GovernanceWorkflowAppItem> SaveWorkflowAppAsync(string? apiKey, string appId, string name, string workflowId, string publishedVersionId, JsonObject paramsSchema, JsonObject templatePolicy, CancellationToken cancellationToken = default);
    Task<GovernanceQualityRuleSetItem> SaveQualityRuleSetAsync(string? apiKey, string id, string name, string version, string scope, JsonObject rules, CancellationToken cancellationToken = default);
    Task DeleteQualityRuleSetAsync(string? apiKey, string id, CancellationToken cancellationToken = default);
    Task<JsonObject> GetWorkflowSandboxRulesAsync(string? apiKey, CancellationToken cancellationToken = default);
    Task<string> SaveWorkflowSandboxRulesAsync(string? apiKey, JsonObject rules, string reason = "winui_governance_edit", CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceSandboxRuleVersionItem>> ListWorkflowSandboxRuleVersionsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default);
    Task<string> RollbackWorkflowSandboxRuleVersionAsync(string? apiKey, string versionId, CancellationToken cancellationToken = default);
    Task<GovernanceSandboxAutoFixState> GetWorkflowSandboxAutoFixStateAsync(string? apiKey, CancellationToken cancellationToken = default);
    Task<GovernanceSandboxAutoFixState> SaveWorkflowSandboxAutoFixStateAsync(string? apiKey, GovernanceSandboxAutoFixState state, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<GovernanceSandboxAutoFixActionItem>> ListWorkflowSandboxAutoFixActionsAsync(string? apiKey, int limit = 80, CancellationToken cancellationToken = default);
}

public sealed class DesktopRuntimeFacade : IDesktopRuntimeFacade
{
    private readonly HttpClient _http;
    private readonly RuntimeSupervisor? _supervisor;
    private readonly RuntimeEndpointSet _endpoints;
    private readonly GovernanceBridgeClient _governance;
    private readonly WorkflowRunnerAdapter _workflow;
    private readonly BaseJavaApiClient _base;

    private DesktopRuntimeFacade(HttpClient http, RuntimeEndpointSet endpoints, RuntimeSupervisor supervisor)
    {
        _http = http;
        _endpoints = endpoints;
        _supervisor = supervisor;
        _governance = new GovernanceBridgeClient(_http);
        _workflow = new WorkflowRunnerAdapter(_http);
        _base = new BaseJavaApiClient(_http);
    }

#if AIWF_RUNTIME_TESTS
    internal static DesktopRuntimeFacade CreateForTests(HttpClient http, RuntimeEndpointSet endpoints)
    {
        var facade = new DesktopRuntimeFacade(http, endpoints, supervisor: null!);
        return facade;
    }
#endif

    public static DesktopRuntimeFacade CreateDefault(
        string? manifestPath = null,
        HttpClient? httpClient = null,
        IRuntimeProcessLauncher? processLauncher = null)
    {
        var locatedPath = RuntimeManifestLocator.Find(manifestPath)
            ?? throw new InvalidOperationException(
                "AIWF runtime manifest was not found. Prepare the bundled runtime before starting the desktop app.");
        var http = httpClient ?? new HttpClient();
        var manifest = RuntimeBundleManifest.Load(locatedPath);
        var supervisor = new RuntimeSupervisor(manifest, locatedPath, http, processLauncher);
        return new DesktopRuntimeFacade(http, supervisor.Endpoints, supervisor);
    }

    public async Task<RuntimeReadiness> EnsureReadyAsync(CancellationToken cancellationToken = default)
    {
        var supervisor = _supervisor
            ?? throw new InvalidOperationException("The test runtime facade cannot supervise processes.");
        var readiness = await supervisor.EnsureReadyAsync(cancellationToken);
        if (readiness.IsReady)
        {
            await ElectronDataMigrationService.ImportPendingVersionSnapshotsAsync(
                this,
                Environment.GetEnvironmentVariable("AIWF_API_KEY"),
                cancellationToken: cancellationToken);
        }
        return readiness;
    }

    public Task<WorkflowHttpResult> CheckHealthAsync(string? apiKey, CancellationToken cancellationToken = default) =>
        _workflow.CheckHealthAsync(_endpoints.GovernanceBaseUrl, apiKey, cancellationToken);

    public Task<JsonObject> PrecheckCleaningAsync(string? apiKey, JsonObject payload, CancellationToken cancellationToken = default) =>
        _workflow.PrecheckCleaningAsync(_endpoints.GovernanceBaseUrl, apiKey, payload, cancellationToken);

    public async Task<string> EnsureLifecycleJobAsync(
        string? apiKey,
        string owner,
        string requestedJobId,
        CancellationToken cancellationToken = default)
    {
        var normalizedJobId = (requestedJobId ?? string.Empty).Trim();
        if (!string.IsNullOrWhiteSpace(normalizedJobId))
        {
            var existing = await _base.GetLifecycleJobAsync(
                _endpoints.LifecycleBaseUrl,
                apiKey,
                pathParameters: new Dictionary<string, string> { ["jobId"] = normalizedJobId },
                cancellationToken: cancellationToken);
            if (existing.IsSuccessStatusCode)
            {
                return normalizedJobId;
            }
            if (existing.StatusCode != HttpStatusCode.NotFound)
            {
                throw new InvalidOperationException(
                    $"Lifecycle job lookup failed with HTTP {(int)existing.StatusCode}; job creation was not attempted.");
            }
        }

        var response = await _base.CreateLifecycleJobAsync(
            _endpoints.LifecycleBaseUrl,
            apiKey,
            new JsonObject(),
            queryParameters: new Dictionary<string, string>
            {
                ["owner"] = string.IsNullOrWhiteSpace(owner) ? "native" : owner.Trim(),
            },
            cancellationToken: cancellationToken);
        if (!response.IsSuccessStatusCode)
        {
            return string.Empty;
        }

        try
        {
            var root = JsonNode.Parse(response.Body) as JsonObject;
            return ReadIdentifier(root?["job_id"])
                ?? ReadIdentifier((root?["data"] as JsonObject)?["job_id"])
                ?? string.Empty;
        }
        catch
        {
            return string.Empty;
        }
    }

    public Task<WorkflowHttpResult> RunLifecycleReferenceAsync(string? apiKey, string jobId, JsonObject payload, CancellationToken cancellationToken = default) =>
        _workflow.RunWorkflowReferenceAsync(_endpoints.LifecycleBaseUrl, apiKey, jobId, payload, cancellationToken);

    public Task<WorkflowHttpResult> ValidateWorkflowAsync(JsonObject workflowDefinition, string? apiKey, CancellationToken cancellationToken = default) =>
        _workflow.ValidateWorkflowContractV1RawAsync(
            _endpoints.OperatorsBaseUrl,
            apiKey,
            new JsonObject { ["workflow_definition"] = workflowDefinition.DeepClone() },
            cancellationToken);

    public Task<JsonObject> ValidateWorkflowPayloadAsync(JsonNode payload, string? apiKey, CancellationToken cancellationToken = default) =>
        _workflow.ValidateWorkflowContractV1Async(_endpoints.OperatorsBaseUrl, apiKey, payload, cancellationToken);

    public Task<WorkflowHttpResult> RunDraftAsync(JsonObject request, string? apiKey, CancellationToken cancellationToken = default) =>
        _workflow.RunWorkflowDraftV1Async(_endpoints.OperatorsBaseUrl, apiKey, request, cancellationToken);

    public Task<WorkflowHttpResult> RunReferenceAsync(JsonObject request, string? apiKey, CancellationToken cancellationToken = default) =>
        _workflow.RunWorkflowReferenceV1Async(_endpoints.OperatorsBaseUrl, apiKey, request, cancellationToken);

    public Task<JsonObject> BrowseDataSourceAsync(JsonNode payload, string? apiKey, CancellationToken cancellationToken = default) =>
        _workflow.DataSourceBrowserV1Async(_endpoints.OperatorsBaseUrl, apiKey, payload, cancellationToken);

    public Task<JsonObject> LoadRowsAsync(JsonNode payload, string? apiKey, CancellationToken cancellationToken = default) =>
        _workflow.LoadRowsV3Async(_endpoints.OperatorsBaseUrl, apiKey, payload, cancellationToken);

    public Task<JsonObject> GetRuntimeStatsAsync(JsonNode payload, string? apiKey, CancellationToken cancellationToken = default) =>
        _workflow.RuntimeStatsV1Async(_endpoints.OperatorsBaseUrl, apiKey, payload, cancellationToken);

    public Task<GovernanceControlPlaneBoundary> GetGovernanceControlPlaneBoundaryAsync(string? apiKey, CancellationToken cancellationToken = default) => _governance.GetGovernanceControlPlaneBoundaryAsync(_endpoints.GovernanceBaseUrl, apiKey, cancellationToken);
    public Task<IReadOnlyList<GovernanceManualReviewItem>> ListManualReviewsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default) => _governance.ListManualReviewsAsync(_endpoints.GovernanceBaseUrl, apiKey, limit, cancellationToken);
    public Task<IReadOnlyList<GovernanceManualReviewItem>> ListManualReviewHistoryAsync(string? apiKey, int limit = 120, string? runId = null, string? reviewer = null, string? status = null, string? dateFrom = null, string? dateTo = null, CancellationToken cancellationToken = default) => _governance.ListManualReviewHistoryAsync(_endpoints.GovernanceBaseUrl, apiKey, limit, runId, reviewer, status, dateFrom, dateTo, cancellationToken);
    public Task<GovernanceManualReviewItem> SubmitManualReviewAsync(string? apiKey, string runId, string reviewKey, bool approved, string reviewer, string comment, CancellationToken cancellationToken = default) => _governance.SubmitManualReviewAsync(_endpoints.GovernanceBaseUrl, apiKey, runId, reviewKey, approved, reviewer, comment, cancellationToken);
    public Task<IReadOnlyList<GovernanceWorkflowRunItem>> ListWorkflowRunsAsync(string? apiKey, int limit = 80, CancellationToken cancellationToken = default) => _governance.ListWorkflowRunsAsync(_endpoints.LifecycleBaseUrl, apiKey, limit, cancellationToken);
    public Task<IReadOnlyList<GovernanceWorkflowRunRecordItem>> ListWorkflowRunRecordsAsync(string? apiKey, int limit = 80, CancellationToken cancellationToken = default) => _governance.ListWorkflowRunRecordsAsync(_endpoints.LifecycleBaseUrl, apiKey, limit, cancellationToken);
    public Task<GovernanceWorkflowRunRecordDetail> GetWorkflowRunRecordAsync(string? apiKey, string runId, CancellationToken cancellationToken = default) => _governance.GetWorkflowRunRecordAsync(_endpoints.LifecycleBaseUrl, apiKey, runId, cancellationToken);
    public Task<IReadOnlyList<GovernanceTimelineEntry>> GetWorkflowRunTimelineAsync(string? apiKey, string runId, CancellationToken cancellationToken = default) => _governance.GetWorkflowRunTimelineAsync(_endpoints.LifecycleBaseUrl, apiKey, runId, cancellationToken);
    public Task<IReadOnlyList<GovernanceFailureSummaryEntry>> GetWorkflowFailureSummaryAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default) => _governance.GetWorkflowFailureSummaryAsync(_endpoints.LifecycleBaseUrl, apiKey, limit, cancellationToken);
    public Task<IReadOnlyList<GovernanceAuditEventItem>> ListWorkflowAuditEventsAsync(string? apiKey, int limit = 80, string? action = null, CancellationToken cancellationToken = default) => _governance.ListWorkflowAuditEventsAsync(_endpoints.LifecycleBaseUrl, apiKey, limit, action, cancellationToken);
    public Task<IReadOnlyList<GovernanceQualityRuleSetItem>> ListQualityRuleSetsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default) => _governance.ListQualityRuleSetsAsync(_endpoints.GovernanceBaseUrl, apiKey, limit, cancellationToken);
    public Task<IReadOnlyList<GovernanceRunBaselineItem>> ListRunBaselinesAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default) => _governance.ListRunBaselinesAsync(_endpoints.GovernanceBaseUrl, apiKey, limit, cancellationToken);
    public Task<GovernanceRunBaselineItem> SaveRunBaselineAsync(string? apiKey, string baselineId, string name, string runId, string workflowId, string createdAt, string notes, CancellationToken cancellationToken = default) => _governance.SaveRunBaselineAsync(_endpoints.GovernanceBaseUrl, apiKey, baselineId, name, runId, workflowId, createdAt, notes, cancellationToken);
    public Task<IReadOnlyList<GovernanceWorkflowVersionItem>> ListWorkflowVersionsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default) => _governance.ListWorkflowVersionsAsync(_endpoints.GovernanceBaseUrl, apiKey, limit, cancellationToken);
    public Task<GovernanceWorkflowVersionCompareResult> CompareWorkflowVersionsAsync(string? apiKey, string versionA, string versionB, CancellationToken cancellationToken = default) => _governance.CompareWorkflowVersionsAsync(_endpoints.GovernanceBaseUrl, apiKey, versionA, versionB, cancellationToken);
    public Task<IReadOnlyList<GovernanceWorkflowAppItem>> ListWorkflowAppsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default) => _governance.ListWorkflowAppsAsync(_endpoints.GovernanceBaseUrl, apiKey, limit, cancellationToken);
    public Task<GovernanceSavedWorkflowVersionItem> SaveWorkflowVersionAsync(string? apiKey, string versionId, string workflowId, string workflowName, JsonObject workflowDefinition, CancellationToken cancellationToken = default) => _governance.SaveWorkflowVersionAsync(_endpoints.GovernanceBaseUrl, apiKey, versionId, workflowId, workflowName, workflowDefinition, cancellationToken);
    public Task<GovernanceWorkflowAppItem> SaveWorkflowAppAsync(string? apiKey, string appId, string name, string workflowId, string publishedVersionId, JsonObject paramsSchema, JsonObject templatePolicy, CancellationToken cancellationToken = default) => _governance.SaveWorkflowAppAsync(_endpoints.GovernanceBaseUrl, apiKey, appId, name, workflowId, publishedVersionId, paramsSchema, templatePolicy, cancellationToken);
    public Task<GovernanceQualityRuleSetItem> SaveQualityRuleSetAsync(string? apiKey, string id, string name, string version, string scope, JsonObject rules, CancellationToken cancellationToken = default) => _governance.SaveQualityRuleSetAsync(_endpoints.GovernanceBaseUrl, apiKey, id, name, version, scope, rules, cancellationToken);
    public Task DeleteQualityRuleSetAsync(string? apiKey, string id, CancellationToken cancellationToken = default) => _governance.DeleteQualityRuleSetAsync(_endpoints.GovernanceBaseUrl, apiKey, id, cancellationToken);
    public Task<JsonObject> GetWorkflowSandboxRulesAsync(string? apiKey, CancellationToken cancellationToken = default) => _governance.GetWorkflowSandboxRulesAsync(_endpoints.GovernanceBaseUrl, apiKey, cancellationToken);
    public Task<string> SaveWorkflowSandboxRulesAsync(string? apiKey, JsonObject rules, string reason = "winui_governance_edit", CancellationToken cancellationToken = default) => _governance.SaveWorkflowSandboxRulesAsync(_endpoints.GovernanceBaseUrl, apiKey, rules, reason, cancellationToken);
    public Task<IReadOnlyList<GovernanceSandboxRuleVersionItem>> ListWorkflowSandboxRuleVersionsAsync(string? apiKey, int limit = 120, CancellationToken cancellationToken = default) => _governance.ListWorkflowSandboxRuleVersionsAsync(_endpoints.GovernanceBaseUrl, apiKey, limit, cancellationToken);
    public Task<string> RollbackWorkflowSandboxRuleVersionAsync(string? apiKey, string versionId, CancellationToken cancellationToken = default) => _governance.RollbackWorkflowSandboxRuleVersionAsync(_endpoints.GovernanceBaseUrl, apiKey, versionId, cancellationToken);
    public Task<GovernanceSandboxAutoFixState> GetWorkflowSandboxAutoFixStateAsync(string? apiKey, CancellationToken cancellationToken = default) => _governance.GetWorkflowSandboxAutoFixStateAsync(_endpoints.GovernanceBaseUrl, apiKey, cancellationToken);
    public Task<GovernanceSandboxAutoFixState> SaveWorkflowSandboxAutoFixStateAsync(string? apiKey, GovernanceSandboxAutoFixState state, CancellationToken cancellationToken = default) => _governance.SaveWorkflowSandboxAutoFixStateAsync(_endpoints.GovernanceBaseUrl, apiKey, state, cancellationToken);
    public Task<IReadOnlyList<GovernanceSandboxAutoFixActionItem>> ListWorkflowSandboxAutoFixActionsAsync(string? apiKey, int limit = 80, CancellationToken cancellationToken = default) => _governance.ListWorkflowSandboxAutoFixActionsAsync(_endpoints.GovernanceBaseUrl, apiKey, limit, cancellationToken);

    public async ValueTask DisposeAsync()
    {
        if (_supervisor is not null)
        {
            await _supervisor.DisposeAsync().ConfigureAwait(false);
        }
        _http.Dispose();
    }

    private static string? ReadIdentifier(JsonNode? node)
    {
        if (node is not JsonValue value)
        {
            return null;
        }
        if (value.TryGetValue<string>(out var text) && !string.IsNullOrWhiteSpace(text))
        {
            return text.Trim();
        }
        if (value.TryGetValue<long>(out var number))
        {
            return number.ToString(CultureInfo.InvariantCulture);
        }
        return null;
    }
}

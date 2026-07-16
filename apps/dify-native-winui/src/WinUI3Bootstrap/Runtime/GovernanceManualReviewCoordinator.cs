using System.Text.Json.Nodes;

namespace AIWF.Native.Runtime;

public sealed record GovernancePendingReviewRefreshResult(
    IReadOnlyList<GovernanceManualReviewItem> Items,
    string HintText);

public sealed record GovernanceManualReviewResumeResult(
    bool ReviewSaved,
    GovernanceManualReviewItem Item,
    WorkflowHttpResult? ResumedResponse,
    string StatusText,
    bool ResumeAttempted,
    bool ResumeSucceeded);

public sealed class GovernanceManualReviewCoordinator
{
    private readonly Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceManualReviewItem>>> _listPendingReviews;
    private readonly Func<string?, int, string?, string?, string?, string?, string?, CancellationToken, Task<IReadOnlyList<GovernanceManualReviewItem>>> _listReviewHistory;
    private readonly Func<string?, string, string, bool, string, string, CancellationToken, Task<GovernanceManualReviewItem>> _submitReviewDecision;
    private readonly Func<string?, string, CancellationToken, Task<GovernanceWorkflowRunRecordDetail>> _getRunRecord;
    private readonly Func<string?, string, JsonObject, CancellationToken, Task<WorkflowHttpResult>> _runReference;
    private readonly Func<JsonObject, string?, CancellationToken, Task<WorkflowHttpResult>> _runDraft;

    public GovernanceManualReviewCoordinator(IDesktopRuntimeFacade runtime)
        : this(
            runtime.ListManualReviewsAsync,
            runtime.ListManualReviewHistoryAsync,
            runtime.SubmitManualReviewAsync,
            runtime.GetWorkflowRunRecordAsync,
            runtime.RunLifecycleReferenceAsync,
            runtime.RunDraftAsync)
    {
    }

    public GovernanceManualReviewCoordinator(
        Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceManualReviewItem>>> listPendingReviews,
        Func<string?, int, string?, string?, string?, string?, string?, CancellationToken, Task<IReadOnlyList<GovernanceManualReviewItem>>> listReviewHistory,
        Func<string?, string, string, bool, string, string, CancellationToken, Task<GovernanceManualReviewItem>> submitReviewDecision,
        Func<string?, string, CancellationToken, Task<GovernanceWorkflowRunRecordDetail>> getRunRecord,
        Func<string?, string, JsonObject, CancellationToken, Task<WorkflowHttpResult>> runReference,
        Func<JsonObject, string?, CancellationToken, Task<WorkflowHttpResult>> runDraft)
    {
        _listPendingReviews = listPendingReviews;
        _listReviewHistory = listReviewHistory;
        _submitReviewDecision = submitReviewDecision;
        _getRunRecord = getRunRecord;
        _runReference = runReference;
        _runDraft = runDraft;
    }

    public async Task<GovernancePendingReviewRefreshResult> RefreshPendingAsync(
        string? apiKey,
        int limit = 120,
        CancellationToken cancellationToken = default)
    {
        var items = await _listPendingReviews(apiKey, limit, cancellationToken);
        var hintText = items.Count == 0
            ? "No pending review items."
            : $"Pending review items: {items.Count}";
        return new GovernancePendingReviewRefreshResult(items, hintText);
    }

    public Task<IReadOnlyList<GovernanceManualReviewItem>> RefreshHistoryAsync(
        string? apiKey,
        string? runId,
        string? reviewer,
        string? status,
        string? dateFrom,
        string? dateTo,
        int limit = 120,
        CancellationToken cancellationToken = default)
    {
        var normalizedRunId = NormalizeOptional(runId);
        var normalizedReviewer = NormalizeOptional(reviewer);
        var normalizedStatus = NormalizeOptional(status);
        var normalizedDateFrom = NormalizeOptional(dateFrom);
        var normalizedDateTo = NormalizeOptional(dateTo);
        return _listReviewHistory(
            apiKey,
            limit,
            normalizedRunId,
            normalizedReviewer,
            normalizedStatus,
            normalizedDateFrom,
            normalizedDateTo,
            cancellationToken);
    }

    public Task<GovernanceManualReviewItem> SubmitDecisionAsync(
        string? apiKey,
        GovernanceManualReviewItem selectedItem,
        bool approved,
        string? reviewer,
        string? comment,
        CancellationToken cancellationToken = default)
    {
        var runId = NormalizeRequired(selectedItem.RunId, "review run id is required");
        var reviewKey = NormalizeRequired(selectedItem.ReviewKey, "review key is required");
        return _submitReviewDecision(
            apiKey,
            runId,
            reviewKey,
            approved,
            NormalizeOptional(reviewer) ?? string.Empty,
            NormalizeOptional(comment) ?? string.Empty,
            cancellationToken);
    }

    public async Task<GovernanceManualReviewResumeResult> SubmitDecisionAndResumeAsync(
        string? apiKey,
        GovernanceManualReviewItem selectedItem,
        bool approved,
        string? reviewer,
        string? comment,
        CancellationToken cancellationToken = default)
    {
        var item = await SubmitDecisionAsync(
            apiKey,
            selectedItem,
            approved,
            reviewer,
            comment,
            cancellationToken);

        var runId = NormalizeRequired(selectedItem.RunId, "review run id is required");
        GovernanceWorkflowRunRecordDetail record;
        try
        {
            record = await _getRunRecord(apiKey, runId, cancellationToken);
        }
        catch (Exception ex)
        {
            return new GovernanceManualReviewResumeResult(
                true,
                item,
                null,
                approved
                    ? $"Review approved, but automatic resume failed: {ex.Message}"
                    : $"Review rejected, but automatic resume failed: {ex.Message}",
                ResumeAttempted: true,
                ResumeSucceeded: false);
        }

        var replayPayload = BuildResumePayload(record, item, reviewer, comment);
        if (replayPayload is null)
        {
            return new GovernanceManualReviewResumeResult(
                true,
                item,
                null,
                approved
                    ? $"Review approved: {item.RunId} / {item.ReviewKey}"
                    : $"Review rejected: {item.RunId} / {item.ReviewKey}",
                ResumeAttempted: false,
                ResumeSucceeded: false);
        }

        WorkflowHttpResult resumed;
        if (string.Equals(record.RunRequestKind, "reference", StringComparison.OrdinalIgnoreCase))
        {
            resumed = await _runReference(
                apiKey,
                runId,
                replayPayload,
                cancellationToken);
        }
        else if (string.Equals(record.RunRequestKind, "draft", StringComparison.OrdinalIgnoreCase))
        {
            resumed = await _runDraft(replayPayload, apiKey, cancellationToken);
        }
        else
        {
            return new GovernanceManualReviewResumeResult(
                true,
                item,
                null,
                $"Review saved, but request kind '{record.RunRequestKind}' cannot be resumed.",
                ResumeAttempted: false,
                ResumeSucceeded: false);
        }

        return new GovernanceManualReviewResumeResult(
            true,
            item,
            resumed,
            resumed.IsSuccessStatusCode
                ? (approved ? "Review approved and run resumed." : "Review rejected and run resumed.")
                : (approved
                    ? $"Review approved, but automatic resume failed: {(int)resumed.StatusCode}"
                    : $"Review rejected, but automatic resume failed: {(int)resumed.StatusCode}"),
            ResumeAttempted: true,
            ResumeSucceeded: resumed.IsSuccessStatusCode);
    }

    private static JsonObject? BuildResumePayload(
        GovernanceWorkflowRunRecordDetail record,
        GovernanceManualReviewItem item,
        string? reviewer,
        string? comment)
    {
        var payload = CloneJsonObject(record.Payload);
        if (payload.Count == 0)
        {
            return null;
        }

        var paramsObject = payload["params"] as JsonObject is JsonObject existingParams
            ? CloneJsonObject(existingParams)
            : new JsonObject();
        var reviewBag = paramsObject["manual_review"] as JsonObject is JsonObject existingBag
            ? CloneJsonObject(existingBag)
            : new JsonObject();
        reviewBag[item.ReviewKey] = new JsonObject
        {
            ["approved"] = item.Approved,
            ["reviewer"] = string.IsNullOrWhiteSpace(reviewer) ? item.Reviewer : reviewer.Trim(),
            ["comment"] = string.IsNullOrWhiteSpace(comment) ? item.Comment : comment.Trim(),
        };
        paramsObject["manual_review"] = reviewBag;

        var actor = (payload["actor"]?.GetValue<string>() ?? string.Empty).Trim();
        var rulesetVersion = (payload["ruleset_version"]?.GetValue<string>() ?? string.Empty).Trim();
        if (string.Equals(record.RunRequestKind, "reference", StringComparison.OrdinalIgnoreCase))
        {
            var publishedVersionId = (record.PublishedVersionId ?? string.Empty).Trim();
            if (string.IsNullOrWhiteSpace(publishedVersionId))
            {
                return null;
            }

            return new JsonObject
            {
                ["published_version_id"] = publishedVersionId,
                ["actor"] = string.IsNullOrWhiteSpace(actor) ? "reviewer" : actor,
                ["ruleset_version"] = string.IsNullOrWhiteSpace(rulesetVersion) ? "v1" : rulesetVersion,
                ["params"] = paramsObject,
            };
        }

        if (!string.Equals(record.RunRequestKind, "draft", StringComparison.OrdinalIgnoreCase)
            || payload["workflow_definition"] is not JsonObject)
        {
            return null;
        }
        payload["params"] = paramsObject;
        payload["run_id"] = Guid.NewGuid().ToString("N");
        return payload;
    }

    private static string? NormalizeOptional(string? value)
    {
        var text = (value ?? string.Empty).Trim();
        return string.IsNullOrWhiteSpace(text) ? null : text;
    }

    private static string NormalizeRequired(string? value, string errorMessage)
    {
        var text = (value ?? string.Empty).Trim();
        if (string.IsNullOrWhiteSpace(text))
        {
            throw new InvalidOperationException(errorMessage);
        }

        return text;
    }

    private static JsonObject CloneJsonObject(JsonObject? source)
    {
        return source is null
            ? new JsonObject()
            : JsonNode.Parse(source.ToJsonString()) as JsonObject ?? new JsonObject();
    }
}

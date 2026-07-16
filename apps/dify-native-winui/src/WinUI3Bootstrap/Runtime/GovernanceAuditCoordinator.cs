namespace AIWF.Native.Runtime;

public sealed record GovernanceAuditRefreshResult(
    IReadOnlyList<GovernanceWorkflowRunItem> Runs,
    IReadOnlyList<GovernanceTimelineEntry> Timeline,
    IReadOnlyList<GovernanceFailureSummaryEntry> Failures,
    IReadOnlyList<GovernanceAuditEventItem> AuditEvents,
    string SummaryText);

public sealed class GovernanceAuditCoordinator
{
    private readonly Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceWorkflowRunItem>>> _listRuns;
    private readonly Func<string?, string, CancellationToken, Task<IReadOnlyList<GovernanceTimelineEntry>>> _getTimeline;
    private readonly Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceFailureSummaryEntry>>> _getFailureSummary;
    private readonly Func<string?, int, string?, CancellationToken, Task<IReadOnlyList<GovernanceAuditEventItem>>> _listAuditEvents;

    public GovernanceAuditCoordinator(IDesktopRuntimeFacade runtime)
        : this(
            runtime.ListWorkflowRunsAsync,
            runtime.GetWorkflowRunTimelineAsync,
            runtime.GetWorkflowFailureSummaryAsync,
            runtime.ListWorkflowAuditEventsAsync)
    {
    }

    public GovernanceAuditCoordinator(
        Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceWorkflowRunItem>>> listRuns,
        Func<string?, string, CancellationToken, Task<IReadOnlyList<GovernanceTimelineEntry>>> getTimeline,
        Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceFailureSummaryEntry>>> getFailureSummary,
        Func<string?, int, string?, CancellationToken, Task<IReadOnlyList<GovernanceAuditEventItem>>> listAuditEvents)
    {
        _listRuns = listRuns;
        _getTimeline = getTimeline;
        _getFailureSummary = getFailureSummary;
        _listAuditEvents = listAuditEvents;
    }

    public async Task<GovernanceAuditRefreshResult> RefreshAsync(
        string? apiKey,
        string? runId,
        string? action,
        CancellationToken cancellationToken = default)
    {
        var normalizedRunId = (runId ?? string.Empty).Trim();
        var normalizedAction = (action ?? string.Empty).Trim();

        var runsTask = _listRuns(apiKey, 40, cancellationToken);
        var failuresTask = _getFailureSummary(apiKey, 80, cancellationToken);
        var auditsTask = _listAuditEvents(
            apiKey,
            60,
            string.IsNullOrWhiteSpace(normalizedAction) ? null : normalizedAction,
            cancellationToken);

        Task<IReadOnlyList<GovernanceTimelineEntry>> timelineTask =
            string.IsNullOrWhiteSpace(normalizedRunId)
                ? Task.FromResult<IReadOnlyList<GovernanceTimelineEntry>>(Array.Empty<GovernanceTimelineEntry>())
                : _getTimeline(apiKey, normalizedRunId, cancellationToken);

        await Task.WhenAll(runsTask, timelineTask, failuresTask, auditsTask);

        var runs = await runsTask;
        var timeline = await timelineTask;
        var failures = await failuresTask;
        var audits = await auditsTask;

        return new GovernanceAuditRefreshResult(
            Runs: runs,
            Timeline: timeline,
            Failures: failures,
            AuditEvents: audits,
            SummaryText: $"runs={runs.Count}, failure_types={failures.Count}, audit_events={audits.Count}");
    }
}

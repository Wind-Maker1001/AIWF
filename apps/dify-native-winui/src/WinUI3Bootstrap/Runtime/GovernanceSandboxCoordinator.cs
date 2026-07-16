using System.Text.Json.Nodes;

namespace AIWF.Native.Runtime;

public sealed record GovernanceSandboxRefreshResult(
    JsonObject Rules,
    IReadOnlyList<GovernanceSandboxRuleVersionItem> Versions,
    GovernanceSandboxAutoFixState AutoFixState,
    IReadOnlyList<GovernanceSandboxAutoFixActionItem> AutoFixActions);

public sealed class GovernanceSandboxCoordinator
{
    private readonly Func<string?, CancellationToken, Task<JsonObject>> _getRules;
    private readonly Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceSandboxRuleVersionItem>>> _listVersions;
    private readonly Func<string?, CancellationToken, Task<GovernanceSandboxAutoFixState>> _getAutoFixState;
    private readonly Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceSandboxAutoFixActionItem>>> _listAutoFixActions;

    public GovernanceSandboxCoordinator(IDesktopRuntimeFacade runtime)
        : this(
            runtime.GetWorkflowSandboxRulesAsync,
            runtime.ListWorkflowSandboxRuleVersionsAsync,
            runtime.GetWorkflowSandboxAutoFixStateAsync,
            runtime.ListWorkflowSandboxAutoFixActionsAsync)
    {
    }

    public GovernanceSandboxCoordinator(
        Func<string?, CancellationToken, Task<JsonObject>> getRules,
        Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceSandboxRuleVersionItem>>> listVersions,
        Func<string?, CancellationToken, Task<GovernanceSandboxAutoFixState>> getAutoFixState,
        Func<string?, int, CancellationToken, Task<IReadOnlyList<GovernanceSandboxAutoFixActionItem>>> listAutoFixActions)
    {
        _getRules = getRules;
        _listVersions = listVersions;
        _getAutoFixState = getAutoFixState;
        _listAutoFixActions = listAutoFixActions;
    }

    public async Task<GovernanceSandboxRefreshResult> RefreshAsync(
        string? apiKey,
        CancellationToken cancellationToken = default)
    {
        var rulesTask = _getRules(apiKey, cancellationToken);
        var versionsTask = _listVersions(apiKey, 80, cancellationToken);
        var autoFixStateTask = _getAutoFixState(apiKey, cancellationToken);
        var autoFixActionsTask = _listAutoFixActions(apiKey, 60, cancellationToken);

        await Task.WhenAll(rulesTask, versionsTask, autoFixStateTask, autoFixActionsTask);

        return new GovernanceSandboxRefreshResult(
            Rules: await rulesTask,
            Versions: await versionsTask,
            AutoFixState: await autoFixStateTask,
            AutoFixActions: await autoFixActionsTask);
    }
}

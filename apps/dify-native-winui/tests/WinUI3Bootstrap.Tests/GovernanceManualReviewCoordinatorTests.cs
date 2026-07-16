using System.Text.Json.Nodes;
using AIWF.Native.Runtime;
using Xunit;

namespace AIWF.Native.Tests;

public sealed class GovernanceManualReviewCoordinatorTests
{
    [Fact]
    public async Task RefreshPendingAsync_UsesExpectedLimitAndBuildsHint()
    {
        string? seenApiKey = null;
        int seenLimit = 0;

        var coordinator = new GovernanceManualReviewCoordinator(
            listPendingReviews: (apiKey, limit, _) =>
            {
                seenApiKey = apiKey;
                seenLimit = limit;
                return Task.FromResult<IReadOnlyList<GovernanceManualReviewItem>>(
                [
                    new GovernanceManualReviewItem("run_1", "gate_a", "wf_1", "n1", "", "", "", "", "pending", false),
                    new GovernanceManualReviewItem("run_2", "gate_b", "wf_1", "n2", "", "", "", "", "pending", false),
                ]);
            },
            listReviewHistory: (_, _, _, _, _, _, _, _) => throw new NotImplementedException(),
            submitReviewDecision: (_, _, _, _, _, _, _) => throw new NotImplementedException(),
            getRunRecord: (_, _, _) => throw new NotImplementedException(),
            runReference: (_, _, _, _) => throw new NotImplementedException(),
            runDraft: (_, _, _) => throw new NotImplementedException());

        var result = await coordinator.RefreshPendingAsync("token");

        Assert.Equal("token", seenApiKey);
        Assert.Equal(120, seenLimit);
        Assert.Equal(2, result.Items.Count);
        Assert.Equal("Pending review items: 2", result.HintText);
    }

    [Fact]
    public async Task RefreshPendingAsync_UsesEmptyHintWhenNoItems()
    {
        var coordinator = new GovernanceManualReviewCoordinator(
            listPendingReviews: (_, _, _) => Task.FromResult<IReadOnlyList<GovernanceManualReviewItem>>(Array.Empty<GovernanceManualReviewItem>()),
            listReviewHistory: (_, _, _, _, _, _, _, _) => throw new NotImplementedException(),
            submitReviewDecision: (_, _, _, _, _, _, _) => throw new NotImplementedException(),
            getRunRecord: (_, _, _) => throw new NotImplementedException(),
            runReference: (_, _, _, _) => throw new NotImplementedException(),
            runDraft: (_, _, _) => throw new NotImplementedException());

        var result = await coordinator.RefreshPendingAsync("");

        Assert.Empty(result.Items);
        Assert.Equal("No pending review items.", result.HintText);
    }

    [Fact]
    public async Task RefreshHistoryAsync_TrimsBlankFiltersToNull()
    {
        string? seenRunId = "unset";
        string? seenReviewer = "unset";
        string? seenStatus = "unset";
        string? seenDateFrom = "unset";
        string? seenDateTo = "unset";
        int seenLimit = 0;

        var coordinator = new GovernanceManualReviewCoordinator(
            listPendingReviews: (_, _, _) => throw new NotImplementedException(),
            listReviewHistory: (_, limit, runId, reviewer, status, dateFrom, dateTo, _) =>
            {
                seenLimit = limit;
                seenRunId = runId;
                seenReviewer = reviewer;
                seenStatus = status;
                seenDateFrom = dateFrom;
                seenDateTo = dateTo;
                return Task.FromResult<IReadOnlyList<GovernanceManualReviewItem>>(Array.Empty<GovernanceManualReviewItem>());
            },
            submitReviewDecision: (_, _, _, _, _, _, _) => throw new NotImplementedException(),
            getRunRecord: (_, _, _) => throw new NotImplementedException(),
            runReference: (_, _, _, _) => throw new NotImplementedException(),
            runDraft: (_, _, _) => throw new NotImplementedException());

        await coordinator.RefreshHistoryAsync(
            "",
            "   ",
            " alice ",
            "",
            " 2026-05-01T00:00:00Z ",
            "   ");

        Assert.Equal(120, seenLimit);
        Assert.Null(seenRunId);
        Assert.Equal("alice", seenReviewer);
        Assert.Null(seenStatus);
        Assert.Equal("2026-05-01T00:00:00Z", seenDateFrom);
        Assert.Null(seenDateTo);
    }

    [Fact]
    public async Task SubmitDecisionAsync_NormalizesInputsAndValidatesSelectedItem()
    {
        string? seenRunId = null;
        string? seenReviewKey = null;
        string? seenReviewer = null;
        string? seenComment = null;
        bool? seenApproved = null;

        var coordinator = new GovernanceManualReviewCoordinator(
            listPendingReviews: (_, _, _) => throw new NotImplementedException(),
            listReviewHistory: (_, _, _, _, _, _, _, _) => throw new NotImplementedException(),
            submitReviewDecision: (_, runId, reviewKey, approved, reviewer, comment, _) =>
            {
                seenRunId = runId;
                seenReviewKey = reviewKey;
                seenApproved = approved;
                seenReviewer = reviewer;
                seenComment = comment;
                return Task.FromResult(new GovernanceManualReviewItem(runId, reviewKey, "wf_1", "n1", reviewer, comment, "", "", approved ? "approved" : "rejected", approved));
            },
            getRunRecord: (_, _, _) => throw new NotImplementedException(),
            runReference: (_, _, _, _) => throw new NotImplementedException(),
            runDraft: (_, _, _) => throw new NotImplementedException());

        var item = await coordinator.SubmitDecisionAsync(
            "",
            new GovernanceManualReviewItem(" run_1 ", " gate_a ", "wf_1", "n1", "", "", "", "", "pending", false),
            true,
            " alice ",
            " looks good ");

        Assert.Equal("run_1", seenRunId);
        Assert.Equal("gate_a", seenReviewKey);
        Assert.True(seenApproved);
        Assert.Equal("alice", seenReviewer);
        Assert.Equal("looks good", seenComment);
        Assert.Equal("approved", item.Status);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            coordinator.SubmitDecisionAsync(
                "",
                new GovernanceManualReviewItem("", "", "", "", "", "", "", "", "pending", false),
                false,
                "",
                ""));
    }

    [Fact]
    public async Task SubmitDecisionAndResumeAsync_RerunsReferenceWorkflowWithManualReviewBag()
    {
        JsonObject? seenPayload = null;

        var coordinator = new GovernanceManualReviewCoordinator(
            listPendingReviews: (_, _, _) => throw new NotImplementedException(),
            listReviewHistory: (_, _, _, _, _, _, _, _) => throw new NotImplementedException(),
            submitReviewDecision: (_, runId, reviewKey, approved, reviewer, comment, _) =>
                Task.FromResult(new GovernanceManualReviewItem(runId, reviewKey, "wf_1", "n1", reviewer, comment, "", "", approved ? "approved" : "rejected", approved)),
            getRunRecord: (_, runId, _) => Task.FromResult(new GovernanceWorkflowRunRecordDetail(
                RunId: runId,
                WorkflowId: "wf_1",
                Status: "pending_review",
                Ok: false,
                Timestamp: "2026-05-30T00:00:00Z",
                RunRequestKind: "reference",
                VersionId: "ver_1",
                PublishedVersionId: "ver_1",
                WorkflowDefinitionSource: "version_reference",
                Payload: new JsonObject
                {
                    ["published_version_id"] = "ver_1",
                    ["actor"] = "alice",
                    ["ruleset_version"] = "v1",
                    ["params"] = new JsonObject
                    {
                        ["region"] = "cn"
                    }
                },
                Steps: Array.Empty<GovernanceWorkflowRunStepItem>(),
                ResultPayload: new JsonObject())),
            runReference: (_, _, payload, _) =>
            {
                seenPayload = payload;
                return Task.FromResult(new WorkflowHttpResult(System.Net.HttpStatusCode.OK, true, """{"ok":true}"""));
            },
            runDraft: (_, _, _) => throw new NotImplementedException());

        var result = await coordinator.SubmitDecisionAndResumeAsync(
            "",
            new GovernanceManualReviewItem("run_1", "gate_a", "wf_1", "n1", "", "", "", "", "pending", false),
            true,
            "alice",
            "looks good");

        Assert.True(result.ReviewSaved);
        Assert.True(result.ResumeAttempted);
        Assert.True(result.ResumeSucceeded);
        Assert.NotNull(seenPayload);
        Assert.Equal("ver_1", seenPayload!["published_version_id"]?.GetValue<string>());
        Assert.False(seenPayload.ContainsKey("version_id"));
        Assert.Equal(true, seenPayload!["params"]?["manual_review"]?["gate_a"]?["approved"]?.GetValue<bool>());
        Assert.Equal("alice", seenPayload!["params"]?["manual_review"]?["gate_a"]?["reviewer"]?.GetValue<string>());
    }

    [Fact]
    public async Task SubmitDecisionAndResumeAsync_RerunsDraftWorkflow()
    {
        JsonObject? seenPayload = null;

        var coordinator = new GovernanceManualReviewCoordinator(
            listPendingReviews: (_, _, _) => throw new NotImplementedException(),
            listReviewHistory: (_, _, _, _, _, _, _, _) => throw new NotImplementedException(),
            submitReviewDecision: (_, runId, reviewKey, approved, reviewer, comment, _) =>
                Task.FromResult(new GovernanceManualReviewItem(runId, reviewKey, "wf_1", "n1", reviewer, comment, "", "", approved ? "approved" : "rejected", approved)),
            getRunRecord: (_, runId, _) => Task.FromResult(new GovernanceWorkflowRunRecordDetail(
                RunId: runId,
                WorkflowId: "wf_1",
                Status: "pending_review",
                Ok: false,
                Timestamp: "2026-05-30T00:00:00Z",
                RunRequestKind: "draft",
                VersionId: "",
                PublishedVersionId: "",
                WorkflowDefinitionSource: "draft_inline",
                Payload: new JsonObject
                {
                    ["workflow_definition"] = new JsonObject
                    {
                        ["workflow_id"] = "wf_1",
                        ["nodes"] = new JsonArray(),
                        ["edges"] = new JsonArray(),
                    },
                    ["params"] = new JsonObject()
                },
                Steps: Array.Empty<GovernanceWorkflowRunStepItem>(),
                ResultPayload: new JsonObject())),
            runReference: (_, _, _, _) => throw new NotImplementedException(),
            runDraft: (payload, _, _) =>
            {
                seenPayload = payload;
                return Task.FromResult(new WorkflowHttpResult(System.Net.HttpStatusCode.OK, true, """{"ok":true}"""));
            });

        var result = await coordinator.SubmitDecisionAndResumeAsync(
            "",
            new GovernanceManualReviewItem("run_1", "gate_a", "wf_1", "n1", "", "", "", "", "pending", false),
            false,
            "alice",
            "reject");

        Assert.True(result.ResumeAttempted);
        Assert.True(result.ResumeSucceeded);
        Assert.NotNull(seenPayload?["workflow_definition"]);
        Assert.False(string.IsNullOrWhiteSpace(seenPayload?["run_id"]?.GetValue<string>()));
        Assert.False(seenPayload!["params"]!["manual_review"]!["gate_a"]!["approved"]!.GetValue<bool>());
    }
}

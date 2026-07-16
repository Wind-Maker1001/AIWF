using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using AIWF.Native.CanvasRuntime;

namespace AIWF.Native.Runtime;

internal sealed record CanvasSnapshotPersistenceLoadResult(bool Exists, string? Json, CanvasSnapshot? Snapshot);

internal sealed class CanvasAuthoringPersistenceService
{
    public const string WorkflowAuthoringSchemaVersion = "desktop.workflow_authoring.v1";

    public CanvasAuthoringPersistenceService(string canvasSnapshotPath, string workflowDefinitionPath)
    {
        CanvasSnapshotPath = canvasSnapshotPath;
        WorkflowDefinitionPath = workflowDefinitionPath;
    }

    public string CanvasSnapshotPath { get; }

    public string WorkflowDefinitionPath { get; }

    public bool SaveSnapshot(CanvasSnapshot snapshot, JsonSerializerOptions options, string? previousJson)
    {
        var json = JsonSerializer.Serialize(snapshot, options);
        var dir = Path.GetDirectoryName(CanvasSnapshotPath) ?? ".";
        Directory.CreateDirectory(dir);
        var shouldWrite = CanvasSnapshotWriteDecider.ShouldWrite(
            previousJson,
            json,
            File.Exists(CanvasSnapshotPath));
        if (shouldWrite)
        {
            File.WriteAllText(CanvasSnapshotPath, json, Encoding.UTF8);
        }

        return shouldWrite;
    }

    public CanvasSnapshotPersistenceLoadResult LoadSnapshot(JsonSerializerOptions options)
    {
        if (!File.Exists(CanvasSnapshotPath))
        {
            return new CanvasSnapshotPersistenceLoadResult(false, null, null);
        }

        var json = File.ReadAllText(CanvasSnapshotPath, Encoding.UTF8);
        var snapshot = JsonSerializer.Deserialize<CanvasSnapshot>(json, options);
        return new CanvasSnapshotPersistenceLoadResult(true, json, snapshot);
    }

    public void SaveWorkflowDefinition(WorkflowGraphDocument? document, JsonSerializerOptions options)
    {
        var dir = Path.GetDirectoryName(WorkflowDefinitionPath) ?? ".";
        Directory.CreateDirectory(dir);
        if (document is null)
        {
            if (File.Exists(WorkflowDefinitionPath))
            {
                File.Delete(WorkflowDefinitionPath);
            }
            return;
        }

        var envelope = new JsonObject
        {
            ["schema_version"] = WorkflowAuthoringSchemaVersion,
            ["workflow_definition"] = WorkflowCanvasDocumentBuilder.SerializeWorkflowDefinition(document),
        };
        File.WriteAllText(
            WorkflowDefinitionPath,
            envelope.ToJsonString(options),
            Encoding.UTF8);
    }

    public WorkflowGraphDocument? LoadWorkflowDefinition(JsonSerializerOptions options)
    {
        _ = options;
        if (!File.Exists(WorkflowDefinitionPath))
        {
            return null;
        }

        var envelope = JsonNode.Parse(File.ReadAllText(WorkflowDefinitionPath, Encoding.UTF8)) as JsonObject
            ?? throw new InvalidDataException("workflow authoring state must be a JSON object");
        if (envelope.ContainsKey("graph") || envelope.ContainsKey("workflow"))
        {
            throw new InvalidDataException("legacy graph/workflow aliases are not accepted; use workflow_definition");
        }

        var schemaVersion = envelope["schema_version"]?.GetValue<string>() ?? string.Empty;
        if (!string.Equals(schemaVersion, WorkflowAuthoringSchemaVersion, StringComparison.Ordinal))
        {
            throw new InvalidDataException(
                $"unsupported workflow authoring schema_version: {schemaVersion}");
        }

        var workflowDefinition = envelope["workflow_definition"] as JsonObject
            ?? throw new InvalidDataException("workflow_definition is required");
        return WorkflowCanvasDocumentBuilder.ImportWorkflowDefinition(workflowDefinition);
    }
}

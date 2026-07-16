using System.Text.Json.Nodes;
using AIWF.Native.Runtime;
using Xunit;

namespace AIWF.Native.Tests;

public sealed class ElectronDataMigrationServiceTests
{
    [Fact]
    public void Migration_imports_only_canonical_templates_and_is_idempotent()
    {
        var root = Path.Combine(Path.GetTempPath(), $"aiwf-electron-migration-{Guid.NewGuid():N}");
        var legacyRoot = Path.Combine(root, "legacy");
        var legacyStore = Path.Combine(legacyRoot, "workflow_store");
        var targetPath = Path.Combine(root, "target", "local_templates.json");
        try
        {
            Directory.CreateDirectory(legacyStore);
            var payload = new JsonObject
            {
                ["items"] = new JsonArray
                {
                    new JsonObject
                    {
                        ["id"] = "canonical",
                        ["name"] = "Canonical",
                        ["workflow_definition"] = new JsonObject
                        {
                            ["workflow_id"] = "canonical",
                            ["version"] = "1.0.0",
                            ["nodes"] = new JsonArray(),
                            ["edges"] = new JsonArray(),
                        },
                    },
                    new JsonObject
                    {
                        ["id"] = "legacy_graph",
                        ["graph"] = new JsonObject { ["version"] = "1.0.0" },
                    },
                },
            };
            File.WriteAllText(Path.Combine(legacyStore, "local_templates.json"), payload.ToJsonString());
            File.WriteAllText(Path.Combine(legacyStore, "workflow_versions.json"), new JsonObject
            {
                ["items"] = new JsonArray
                {
                    new JsonObject
                    {
                        ["version_id"] = "version-1",
                        ["workflow_id"] = "canonical",
                        ["workflow_name"] = "Canonical",
                        ["workflow_definition"] = payload["items"]?[0]?["workflow_definition"]?.DeepClone(),
                    },
                    new JsonObject
                    {
                        ["version_id"] = "legacy-version",
                        ["graph"] = new JsonObject { ["version"] = "1.0.0" },
                    },
                },
            }.ToJsonString());
            File.WriteAllText(Path.Combine(legacyStore, "run_history.jsonl"),
                new JsonObject
                {
                    ["run_id"] = "run-1",
                    ["payload"] = new JsonObject
                    {
                        ["workflow_definition"] = payload["items"]?[0]?["workflow_definition"]?.DeepClone(),
                    },
                }.ToJsonString() + Environment.NewLine +
                new JsonObject
                {
                    ["run_id"] = "legacy-run",
                    ["payload"] = new JsonObject { ["graph"] = new JsonObject { ["version"] = "1.0.0" } },
                }.ToJsonString());
            var destination = new WorkflowTemplateLocalStoreService(targetPath);
            var migration = new ElectronDataMigrationService(Path.Combine(root, "migrations"), [legacyRoot]);

            var first = migration.MigrateIfNeeded(destination);
            var second = migration.MigrateIfNeeded(destination);

            Assert.Equal(1, first.ImportedTemplates);
            Assert.Equal(1, first.ImportedVersionSnapshots);
            Assert.Equal(1, first.ImportedRunRecords);
            Assert.Equal(3, first.SkippedLegacyGraphRecords);
            Assert.True(second.AlreadyMigrated);
            Assert.Single(destination.LoadAll());
            Assert.True(File.Exists(Path.Combine(first.ArchivedRoots.Single(), "local_templates.json")));
            var pendingVersions = JsonNode.Parse(File.ReadAllText(Path.Combine(root, "target", "electron-workflow-versions.pending.v1.json"))) as JsonObject;
            Assert.Equal("version-1", pendingVersions?["items"]?[0]?["version_id"]?.GetValue<string>());
            var migratedRun = JsonNode.Parse(File.ReadLines(Path.Combine(root, "target", "run_history.jsonl")).Single()) as JsonObject;
            Assert.Equal("run-1", migratedRun?["run_id"]?.GetValue<string>());
            Assert.Equal("canonical", migratedRun?["workflow_id"]?.GetValue<string>());
            Assert.False(string.IsNullOrWhiteSpace(migratedRun?["ts"]?.GetValue<string>()));
            Assert.Equal("electron_to_winui.v1", migratedRun?["migration_source"]?.GetValue<string>());
            Assert.Equal("canonical", migratedRun?["payload"]?["workflow_definition"]?["workflow_id"]?.GetValue<string>());
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }
}

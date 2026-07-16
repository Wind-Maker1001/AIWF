using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace AIWF.Native.Runtime;

public sealed record ElectronMigrationResult(
    bool AlreadyMigrated,
    int ImportedTemplates,
    int ImportedVersionSnapshots,
    int ImportedRunRecords,
    int SkippedLegacyGraphRecords,
    IReadOnlyList<string> ArchivedRoots);

/// <summary>
/// One-way migration from the retired Electron user-data store. Only payloads
/// carrying workflow_definition are accepted. Graph aliases are archived, but
/// never revived into the WinUI product's local state.
/// </summary>
public sealed class ElectronDataMigrationService
{
    private const string MigrationVersion = "electron-compat-v1";
    private const string RunMigrationSource = "electron_to_winui.v1";
    private const string PendingVersionsFileName = "electron-workflow-versions.pending.v1.json";
    private readonly string _migrationRoot;
    private readonly IReadOnlyList<string> _legacyRoots;

    public ElectronDataMigrationService(string? migrationRoot = null, IEnumerable<string>? legacyRoots = null)
    {
        _migrationRoot = migrationRoot ?? Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
            "AIWF",
            "migrations");
        _legacyRoots = legacyRoots?.ToArray() ?? GetDefaultLegacyRoots();
    }

    public ElectronMigrationResult MigrateIfNeeded(WorkflowTemplateLocalStoreService destination)
    {
        var markerPath = Path.Combine(_migrationRoot, $"{MigrationVersion}.json");
        if (File.Exists(markerPath))
        {
            return new ElectronMigrationResult(true, 0, 0, 0, 0, Array.Empty<string>());
        }

        var archivedRoots = new List<string>();
        var importedTemplates = new List<WorkflowTemplateCatalogItem>();
        var importedVersions = new List<JsonObject>();
        var importedRuns = new List<JsonObject>();
        var skippedLegacyGraphRecords = 0;

        foreach (var root in _legacyRoots.Where(Directory.Exists).Distinct(StringComparer.OrdinalIgnoreCase))
        {
            var workflowStore = Path.Combine(root, "workflow_store");
            if (!Directory.Exists(workflowStore))
            {
                continue;
            }

            var archive = Path.Combine(_migrationRoot, "electron-backup", BuildArchiveName(root));
            CopyDirectory(workflowStore, archive);
            archivedRoots.Add(archive);

            foreach (var template in ReadObjects(Path.Combine(workflowStore, "local_templates.json")))
            {
                if (!HasCanonicalWorkflowDefinition(template))
                {
                    skippedLegacyGraphRecords += 1;
                    continue;
                }

                try
                {
                    importedTemplates.Add(WorkflowTemplateContractSupport.NormalizeTemplateItem(
                        template,
                        "electron_migration",
                        $"electron_{importedTemplates.Count + 1}",
                        $"Electron migration {importedTemplates.Count + 1}"));
                }
                catch
                {
                    skippedLegacyGraphRecords += 1;
                }
            }

            foreach (var version in ReadObjectsFromCandidates(workflowStore, "workflow_versions.json", "workflow_version_history.json", "workflow_versions_cache.json"))
            {
                if (TryNormalizeVersionSnapshot(version, out var normalized))
                {
                    importedVersions.Add(normalized);
                }
                else
                {
                    skippedLegacyGraphRecords += 1;
                }
            }

            foreach (var run in ReadJsonLinesFromCandidates(workflowStore, "run_history.jsonl", "workflow_run_history.jsonl"))
            {
                if (HasCanonicalWorkflowDefinition(run))
                {
                    importedRuns.Add(run);
                }
                else
                {
                    skippedLegacyGraphRecords += 1;
                }
            }
        }

        var existing = destination.LoadAll().ToDictionary(item => item.Id, StringComparer.Ordinal);
        var importedTemplateCount = 0;
        foreach (var item in importedTemplates)
        {
            if (existing.ContainsKey(item.Id))
            {
                continue;
            }

            existing[item.Id] = item;
            importedTemplateCount += 1;
        }
        if (importedTemplateCount > 0)
        {
            destination.SaveAll(existing.Values.OrderBy(item => item.Name, StringComparer.OrdinalIgnoreCase).ToArray());
        }

        var destinationRoot = Path.GetDirectoryName(destination.FilePath) ?? _migrationRoot;
        var importedVersionCount = SavePendingVersionSnapshots(destinationRoot, importedVersions);
        var importedRunCount = AppendCanonicalRunRecords(destinationRoot, importedRuns);

        Directory.CreateDirectory(_migrationRoot);
        var marker = new JsonObject
        {
            ["schema_version"] = MigrationVersion,
            ["migrated_at"] = DateTimeOffset.UtcNow.ToString("O"),
            ["imported_templates"] = importedTemplateCount,
            ["imported_version_snapshots"] = importedVersionCount,
            ["imported_run_records"] = importedRunCount,
            ["skipped_legacy_graph_records"] = skippedLegacyGraphRecords,
            ["archived_roots"] = new JsonArray(archivedRoots.Select(static path => (JsonNode?)JsonValue.Create(path)).ToArray()),
        };
        File.WriteAllText(markerPath, marker.ToJsonString(new JsonSerializerOptions { WriteIndented = true }), Encoding.UTF8);
        return new ElectronMigrationResult(false, importedTemplateCount, importedVersionCount, importedRunCount, skippedLegacyGraphRecords, archivedRoots);
    }

    /// <summary>
    /// Versions remain owned by the Glue governance service. The first managed
    /// runtime startup drains the local durable queue; failures stay queued and
    /// are retried on a later startup without replaying workflow runs.
    /// </summary>
    public static async Task<int> ImportPendingVersionSnapshotsAsync(
        IDesktopRuntimeFacade runtime,
        string? apiKey,
        string? destinationRoot = null,
        CancellationToken cancellationToken = default)
    {
        var root = destinationRoot ?? Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
            "AIWF",
            "workflow_store");
        var pendingPath = Path.Combine(root, PendingVersionsFileName);
        var pending = ReadObjects(pendingPath).ToList();
        if (pending.Count == 0)
        {
            return 0;
        }

        var remaining = new List<JsonObject>();
        var imported = 0;
        foreach (var item in pending)
        {
            if (!TryNormalizeVersionSnapshot(item, out var version))
            {
                continue;
            }

            try
            {
                await runtime.SaveWorkflowVersionAsync(
                    apiKey,
                    ReadString(version["version_id"]),
                    ReadString(version["workflow_id"]),
                    ReadString(version["workflow_name"]),
                    CloneObject(version["workflow_definition"] as JsonObject),
                    cancellationToken);
                imported += 1;
            }
            catch
            {
                remaining.Add(version);
            }
        }

        if (remaining.Count == 0)
        {
            File.Delete(pendingPath);
        }
        else
        {
            WriteObjects(pendingPath, remaining);
        }
        return imported;
    }

    private static IReadOnlyList<string> GetDefaultLegacyRoots()
    {
        var roaming = Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData);
        var local = Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData);
        var explicitRoot = Environment.GetEnvironmentVariable("AIWF_ELECTRON_USER_DATA");
        return new[]
        {
            explicitRoot ?? string.Empty,
            Path.Combine(roaming, "aiwf-dify-desktop"),
            Path.Combine(local, "aiwf-dify-desktop"),
            Path.Combine(roaming, "AIWF Dify Desktop"),
            Path.Combine(local, "AIWF Dify Desktop"),
        }.Where(static path => !string.IsNullOrWhiteSpace(path)).ToArray();
    }

    private static IEnumerable<JsonObject> ReadObjectsFromCandidates(string directory, params string[] names) =>
        names.SelectMany(name => ReadObjects(Path.Combine(directory, name)));

    private static IEnumerable<JsonObject> ReadObjects(string path)
    {
        if (!File.Exists(path))
        {
            return Array.Empty<JsonObject>();
        }

        try
        {
            var root = JsonNode.Parse(File.ReadAllText(path, Encoding.UTF8));
            var items = root switch
            {
                JsonArray array => array,
                JsonObject container when container["items"] is JsonArray array => array,
                JsonObject container when container["versions"] is JsonArray array => array,
                JsonObject container when container["versionList"] is JsonArray array => array,
                JsonObject item => new JsonArray(item),
                _ => null,
            };
            return items?.OfType<JsonObject>()
                .Select(static item => item.DeepClone() as JsonObject ?? new JsonObject())
                .ToArray() ?? Array.Empty<JsonObject>();
        }
        catch
        {
            return Array.Empty<JsonObject>();
        }
    }

    private static IEnumerable<JsonObject> ReadJsonLinesFromCandidates(string directory, params string[] names)
    {
        foreach (var name in names)
        {
            var path = Path.Combine(directory, name);
            if (!File.Exists(path))
            {
                continue;
            }

            foreach (var line in File.ReadLines(path, Encoding.UTF8).Where(static line => !string.IsNullOrWhiteSpace(line)))
            {
                JsonObject? item = null;
                try
                {
                    item = JsonNode.Parse(line) as JsonObject;
                }
                catch
                {
                }
                if (item is not null)
                {
                    yield return item;
                }
            }
        }
    }

    private static bool TryNormalizeVersionSnapshot(JsonObject source, out JsonObject normalized)
    {
        normalized = new JsonObject();
        if (!HasCanonicalWorkflowDefinition(source))
        {
            return false;
        }

        var versionId = ReadString(source["version_id"]);
        var definition = source["workflow_definition"] as JsonObject;
        var workflowId = ReadString(source["workflow_id"]);
        if (string.IsNullOrWhiteSpace(workflowId))
        {
            workflowId = ReadString(definition?["workflow_id"]);
        }
        if (string.IsNullOrWhiteSpace(versionId) || string.IsNullOrWhiteSpace(workflowId) || definition is null)
        {
            return false;
        }

        normalized = new JsonObject
        {
            ["version_id"] = versionId,
            ["workflow_id"] = workflowId,
            ["workflow_name"] = ReadString(source["workflow_name"]),
            ["workflow_definition"] = definition.DeepClone(),
        };
        return true;
    }

    private static bool HasCanonicalWorkflowDefinition(JsonObject source)
    {
        if (ContainsLegacyGraph(source))
        {
            return false;
        }

        return FindWorkflowDefinition(source) is not null;
    }

    private static JsonObject? FindWorkflowDefinition(JsonObject source)
    {
        if (source["workflow_definition"] is JsonObject definition)
        {
            return definition;
        }

        foreach (var key in new[] { "payload", "result", "config" })
        {
            if (source[key] is JsonObject nested && FindWorkflowDefinition(nested) is JsonObject nestedDefinition)
            {
                return nestedDefinition;
            }
        }
        return null;
    }

    private static bool ContainsLegacyGraph(JsonNode? node)
    {
        return node switch
        {
            JsonObject obj => obj.Any(property => string.Equals(property.Key, "graph", StringComparison.Ordinal)
                || ContainsLegacyGraph(property.Value)),
            JsonArray array => array.Any(ContainsLegacyGraph),
            _ => false,
        };
    }

    private static int SavePendingVersionSnapshots(string destinationRoot, IEnumerable<JsonObject> source)
    {
        var path = Path.Combine(destinationRoot, PendingVersionsFileName);
        var existing = ReadObjects(path)
            .Where(item => TryNormalizeVersionSnapshot(item, out _))
            .ToDictionary(item => ReadString(item["version_id"]), StringComparer.Ordinal);
        var imported = 0;
        foreach (var item in source)
        {
            if (!TryNormalizeVersionSnapshot(item, out var normalized))
            {
                continue;
            }
            var versionId = ReadString(normalized["version_id"]);
            if (existing.ContainsKey(versionId))
            {
                continue;
            }
            existing[versionId] = normalized;
            imported += 1;
        }
        if (imported > 0)
        {
            WriteObjects(path, existing.Values.OrderBy(item => ReadString(item["version_id"]), StringComparer.Ordinal).ToList());
        }
        return imported;
    }

    private static int AppendCanonicalRunRecords(string destinationRoot, IEnumerable<JsonObject> source)
    {
        var path = Path.Combine(destinationRoot, "run_history.jsonl");
        var existingRunIds = new HashSet<string>(StringComparer.Ordinal);
        if (File.Exists(path))
        {
            foreach (var line in File.ReadLines(path, Encoding.UTF8))
            {
                try
                {
                    if (JsonNode.Parse(line) is JsonObject root)
                    {
                        existingRunIds.Add(ReadString(root["run_id"]));
                    }
                }
                catch
                {
                }
            }
        }

        var additions = new List<string>();
        foreach (var record in source)
        {
            var runId = ReadString(record["run_id"]);
            if (string.IsNullOrWhiteSpace(runId) || !existingRunIds.Add(runId))
            {
                continue;
            }
            var workflowDefinition = FindWorkflowDefinition(record);
            var payload = record["payload"]?.DeepClone() as JsonObject ?? new JsonObject();
            if (workflowDefinition is not null && payload["workflow_definition"] is not JsonObject)
            {
                payload["workflow_definition"] = workflowDefinition.DeepClone();
            }
            var workflowId = FirstNonBlank(
                ReadString(record["workflow_id"]),
                ReadString(workflowDefinition?["workflow_id"]));
            var timestamp = FirstNonBlank(
                ReadString(record["ts"]),
                DateTimeOffset.UtcNow.ToString("O"));
            var canonical = new JsonObject
            {
                ["schema_version"] = "desktop.workflow_run_envelope.v1",
                ["run_id"] = runId,
                ["workflow_id"] = workflowId,
                ["status"] = ReadString(record["status"]),
                ["ok"] = record["ok"]?.GetValue<bool?>() ?? false,
                ["ts"] = timestamp,
                ["run_request_kind"] = "draft",
                ["version_id"] = ReadString(record["version_id"]),
                ["published_version_id"] = ReadString(record["published_version_id"]),
                ["workflow_definition_source"] = "draft_inline",
                ["payload"] = payload.DeepClone(),
                ["result"] = (record["result"] as JsonObject)?.DeepClone() ?? record.DeepClone(),
                ["migration_source"] = RunMigrationSource,
            };
            additions.Add(canonical.ToJsonString());
        }
        if (additions.Count > 0)
        {
            Directory.CreateDirectory(destinationRoot);
            File.AppendAllLines(path, additions, Encoding.UTF8);
        }
        return additions.Count;
    }

    private static void WriteObjects(string path, IReadOnlyList<JsonObject> items)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path) ?? ".");
        var root = new JsonObject
        {
            ["schema_version"] = "electron_version_import_queue.v1",
            ["items"] = new JsonArray(items.Select(static item => item.DeepClone()).ToArray()),
        };
        File.WriteAllText(path, root.ToJsonString(new JsonSerializerOptions { WriteIndented = true }), Encoding.UTF8);
    }

    private static JsonObject CloneObject(JsonObject? source) =>
        source?.DeepClone() as JsonObject ?? new JsonObject();

    private static string ReadString(JsonNode? node) =>
        node is JsonValue value && value.TryGetValue<string>(out var text) ? (text ?? string.Empty).Trim() : string.Empty;

    private static string FirstNonBlank(params string[] values) =>
        values.FirstOrDefault(static value => !string.IsNullOrWhiteSpace(value))?.Trim() ?? string.Empty;

    private static string BuildArchiveName(string sourceRoot)
    {
        var normalized = sourceRoot.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        var leaf = Path.GetFileName(normalized);
        return $"{DateTimeOffset.UtcNow:yyyyMMddHHmmss}_{(string.IsNullOrWhiteSpace(leaf) ? "electron" : leaf)}";
    }

    private static void CopyDirectory(string source, string destination)
    {
        foreach (var directory in Directory.GetDirectories(source, "*", SearchOption.AllDirectories))
        {
            Directory.CreateDirectory(directory.Replace(source, destination, StringComparison.OrdinalIgnoreCase));
        }
        Directory.CreateDirectory(destination);
        foreach (var file in Directory.GetFiles(source, "*", SearchOption.AllDirectories))
        {
            var target = file.Replace(source, destination, StringComparison.OrdinalIgnoreCase);
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target, overwrite: true);
        }
    }
}

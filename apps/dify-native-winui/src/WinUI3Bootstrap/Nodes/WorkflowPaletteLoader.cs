using System.Text.Json;
using Microsoft.UI.Xaml.Controls;

namespace AIWF.Native.Nodes;

internal sealed record WorkflowPaletteNodeMetadata(
    string Type,
    string KeyPrefix,
    string Title,
    string Subtitle,
    string Group,
    Symbol Icon);

internal static class WorkflowPaletteLoader
{
    private const string ExpectedSchemaVersion = "desktop.workflow_palette.v1";

    public static IReadOnlyList<WorkflowPaletteNodeMetadata> Load()
    {
        var palettePath = ResolveContractPath("desktop", "workflow_palette.v1.json");
        var manifestPath = ResolveContractPath("rust", "operators_manifest.v1.json");
        if (palettePath is null || manifestPath is null)
        {
            throw new InvalidDataException(
                "workflow palette requires contracts/desktop/workflow_palette.v1.json "
                + "and contracts/rust/operators_manifest.v1.json");
        }

        using var paletteDocument = JsonDocument.Parse(File.ReadAllText(palettePath));
        var paletteRoot = paletteDocument.RootElement;
        var schemaVersion = paletteRoot.GetProperty("schema_version").GetString() ?? string.Empty;
        if (!string.Equals(schemaVersion, ExpectedSchemaVersion, StringComparison.Ordinal))
        {
            throw new InvalidDataException($"unsupported workflow palette schema_version: {schemaVersion}");
        }

        var items = new List<WorkflowPaletteNodeMetadata>();
        var seenTypes = new HashSet<string>(StringComparer.Ordinal);
        foreach (var node in paletteRoot.GetProperty("nodes").EnumerateArray())
        {
            var type = RequiredString(node, "type");
            var keyPrefix = RequiredString(node, "key_prefix");
            var title = RequiredString(node, "title");
            var subtitle = node.GetProperty("subtitle").GetString() ?? string.Empty;
            var group = RequiredString(node, "group");
            var iconName = RequiredString(node, "icon");
            if (!seenTypes.Add(type))
            {
                throw new InvalidDataException($"duplicate workflow palette type: {type}");
            }
            if (!Enum.TryParse<Symbol>(iconName, true, out var icon))
            {
                throw new InvalidDataException($"unsupported workflow palette icon: {iconName}");
            }

            items.Add(new WorkflowPaletteNodeMetadata(type, keyPrefix, title, subtitle, group, icon));
        }

        using var manifestDocument = JsonDocument.Parse(File.ReadAllText(manifestPath));
        var productTypes = manifestDocument.RootElement.GetProperty("operators")
            .EnumerateArray()
            .Where(static item =>
                item.GetProperty("published").GetBoolean()
                && item.GetProperty("workflow_exposable").GetBoolean()
                && item.GetProperty("desktop_exposable").GetBoolean()
                && !item.GetProperty("internal_only").GetBoolean())
            .Select(static item => item.GetProperty("operator").GetString() ?? string.Empty)
            .Where(static type => !string.IsNullOrWhiteSpace(type))
            .ToHashSet(StringComparer.Ordinal);

        var missingFromPalette = productTypes.Except(seenTypes, StringComparer.Ordinal).Order().ToArray();
        var unpublishedPaletteTypes = seenTypes.Except(productTypes, StringComparer.Ordinal).Order().ToArray();
        if (missingFromPalette.Length > 0 || unpublishedPaletteTypes.Length > 0)
        {
            throw new InvalidDataException(
                "workflow palette and Rust product manifest differ; "
                + $"missing=[{string.Join(",", missingFromPalette)}], "
                + $"unpublished=[{string.Join(",", unpublishedPaletteTypes)}]");
        }

        var evidence = paletteRoot.GetProperty("product_evidence");
        var evidenceTypes = evidence.EnumerateObject()
            .Select(static item => item.Name)
            .ToHashSet(StringComparer.Ordinal);
        var missingEvidence = seenTypes.Except(evidenceTypes, StringComparer.Ordinal).Order().ToArray();
        var orphanEvidence = evidenceTypes.Except(seenTypes, StringComparer.Ordinal).Order().ToArray();
        if (missingEvidence.Length > 0 || orphanEvidence.Length > 0)
        {
            throw new InvalidDataException(
                "workflow palette product evidence must exactly match product nodes; "
                + $"missing=[{string.Join(",", missingEvidence)}], "
                + $"orphan=[{string.Join(",", orphanEvidence)}]");
        }
        foreach (var item in evidence.EnumerateObject())
        {
            _ = RequiredString(item.Value, "product_scenario");
            _ = RequiredString(item.Value, "acceptance_case");
        }

        return items;
    }

    private static string RequiredString(JsonElement source, string property)
    {
        var value = source.GetProperty(property).GetString()?.Trim() ?? string.Empty;
        return !string.IsNullOrWhiteSpace(value)
            ? value
            : throw new InvalidDataException($"workflow palette {property} is required");
    }

    private static string? ResolveContractPath(string domain, string fileName)
    {
        var current = new DirectoryInfo(AppContext.BaseDirectory);
        while (current is not null)
        {
            var candidate = Path.Combine(current.FullName, "contracts", domain, fileName);
            if (File.Exists(candidate))
            {
                return candidate;
            }
            current = current.Parent;
        }

        return null;
    }
}

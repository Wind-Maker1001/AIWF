using Microsoft.UI.Xaml.Controls;

namespace AIWF.Native.Nodes;

public sealed record NodeCatalogItem(
    string KeyPrefix,
    string Title,
    string Subtitle,
    Symbol Icon,
    string Group,
    string? WorkflowNodeType = null);

public sealed class NodeCatalogService
{
    public IReadOnlyList<NodeCatalogItem> GetQuickTemplates()
    {
        return WorkflowPaletteLoader.Load()
            .Select(static node => new NodeCatalogItem(
                node.KeyPrefix,
                node.Title,
                node.Subtitle,
                node.Icon,
                node.Group,
                node.Type))
            .ToArray();
    }
}

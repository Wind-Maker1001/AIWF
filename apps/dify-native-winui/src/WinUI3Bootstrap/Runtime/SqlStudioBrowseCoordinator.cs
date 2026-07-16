using System.Text.Json.Nodes;

namespace AIWF.Native.Runtime;

public sealed class SqlStudioBrowseCoordinator
{
    private readonly IDesktopRuntimeFacade _runtime;

    public SqlStudioBrowseCoordinator(IDesktopRuntimeFacade runtime)
    {
        _runtime = runtime;
    }

    public async Task<SchemaBrowserState> ValidateAndLoadSchemasAsync(
        SqlConnectionProfile profile,
        string apiKey,
        CancellationToken cancellationToken = default)
    {
        await _runtime.BrowseDataSourceAsync(
            BuildPayload(profile, "validate_connection"),
            apiKey,
            cancellationToken);

        var schemasPayload = await _runtime.BrowseDataSourceAsync(
            BuildPayload(profile, "list_schemas"),
            apiKey,
            cancellationToken);

        return SqlStudioResultMapper.MergeBrowseResponse(
            SchemaBrowserState.Empty,
            schemasPayload,
            "list_schemas");
    }

    public async Task<SchemaBrowserState> LoadTablesAsync(
        SqlConnectionProfile profile,
        string apiKey,
        SchemaBrowserState current,
        string schema,
        CancellationToken cancellationToken = default)
    {
        var payload = await _runtime.BrowseDataSourceAsync(
            BuildPayload(profile, "list_tables", schema: schema),
            apiKey,
            cancellationToken);

        return SqlStudioResultMapper.MergeBrowseResponse(current, payload, "list_tables");
    }

    public async Task<SchemaBrowserState> DescribeTableAsync(
        SqlConnectionProfile profile,
        string apiKey,
        SchemaBrowserState current,
        string schema,
        string table,
        CancellationToken cancellationToken = default)
    {
        var payload = await _runtime.BrowseDataSourceAsync(
            BuildPayload(profile, "describe_table", schema: schema, table: table),
            apiKey,
            cancellationToken);

        return SqlStudioResultMapper.MergeBrowseResponse(current, payload, "describe_table");
    }

    private static JsonObject BuildPayload(
        SqlConnectionProfile profile,
        string op,
        string? schema = null,
        string? table = null)
    {
        var payload = new JsonObject
        {
            ["source_type"] = profile.NormalizedSourceType,
            ["source"] = profile.BuildRuntimeSource(),
            ["op"] = op,
        };
        if (!string.IsNullOrWhiteSpace(schema))
        {
            payload["schema"] = schema.Trim();
        }
        if (!string.IsNullOrWhiteSpace(table))
        {
            payload["table"] = table.Trim();
        }
        return payload;
    }
}

using System.Text.Json;
using System.Text.Json.Serialization;

namespace AIWF.Native.Runtime;

/// <summary>
/// The installed desktop runtime is a single release unit.  Individual
/// loopback processes are an implementation detail and are described only
/// by this manifest.
/// </summary>
public sealed class RuntimeBundleManifest
{
    public const string CurrentSchemaVersion = "aiwf.runtime-bundle.v1";

    [JsonPropertyName("schema_version")]
    public string SchemaVersion { get; init; } = CurrentSchemaVersion;

    [JsonPropertyName("release_version")]
    public string ReleaseVersion { get; init; } = string.Empty;

    [JsonPropertyName("contract_version")]
    public string ContractVersion { get; init; } = string.Empty;

    [JsonPropertyName("components")]
    public List<RuntimeComponentManifest> Components { get; init; } = [];

    [JsonPropertyName("environment_file")]
    public string EnvironmentFile { get; init; } = string.Empty;

    public void Validate()
    {
        if (!string.Equals(SchemaVersion, CurrentSchemaVersion, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Unsupported runtime manifest schema: {SchemaVersion}");
        }

        if (string.IsNullOrWhiteSpace(ReleaseVersion))
        {
            throw new InvalidOperationException("Runtime manifest release_version is required.");
        }
        if (string.IsNullOrWhiteSpace(ContractVersion))
        {
            throw new InvalidOperationException("Runtime manifest contract_version is required.");
        }

        var expectedIds = new[] { RuntimeComponentIds.Accel, RuntimeComponentIds.Glue, RuntimeComponentIds.Base };
        var byId = Components
            .Where(static component => !string.IsNullOrWhiteSpace(component.Id))
            .ToDictionary(component => component.Id, StringComparer.Ordinal);
        if (byId.Count != Components.Count)
        {
            throw new InvalidOperationException("Runtime manifest component ids must be unique and non-empty.");
        }
        if (byId.Count != expectedIds.Length)
        {
            throw new InvalidOperationException("Runtime manifest must contain exactly accel-rust, glue-python, and base-java.");
        }

        foreach (var id in expectedIds)
        {
            if (!byId.TryGetValue(id, out var component))
            {
                throw new InvalidOperationException($"Runtime manifest is missing required component: {id}");
            }

            component.Validate(ReleaseVersion);
        }

        var actualOrder = Components
            .Select(static component => component.Id)
            .Where(expectedIds.Contains)
            .ToArray();
        if (!actualOrder.SequenceEqual(expectedIds, StringComparer.Ordinal))
        {
            throw new InvalidOperationException("Runtime components must start in accel-rust, glue-python, base-java order.");
        }
    }

    public RuntimeComponentManifest GetRequiredComponent(string id) => Components.First(component =>
        string.Equals(component.Id, id, StringComparison.Ordinal));

    public RuntimeEndpointSet GetEndpoints() => new(
        GetRequiredComponent(RuntimeComponentIds.Base).EndpointUri,
        GetRequiredComponent(RuntimeComponentIds.Glue).EndpointUri,
        GetRequiredComponent(RuntimeComponentIds.Accel).EndpointUri);

    public static RuntimeBundleManifest Load(string path)
    {
        var manifestPath = Path.GetFullPath(path);
        var payload = File.ReadAllText(manifestPath);
        var manifest = JsonSerializer.Deserialize<RuntimeBundleManifest>(payload, JsonOptions)
            ?? throw new InvalidOperationException("Runtime manifest is empty.");
        manifest.Validate();
        return manifest;
    }

    internal static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
    };
}

public static class RuntimeComponentIds
{
    public const string Accel = "accel-rust";
    public const string Glue = "glue-python";
    public const string Base = "base-java";
}

public sealed class RuntimeComponentManifest
{
    [JsonPropertyName("id")]
    public string Id { get; init; } = string.Empty;

    [JsonPropertyName("version")]
    public string Version { get; init; } = string.Empty;

    [JsonPropertyName("executable")]
    public string Executable { get; init; } = string.Empty;

    [JsonPropertyName("arguments")]
    public List<string> Arguments { get; init; } = [];

    [JsonPropertyName("working_directory")]
    public string WorkingDirectory { get; init; } = string.Empty;

    [JsonPropertyName("endpoint")]
    public string Endpoint { get; init; } = string.Empty;

    [JsonPropertyName("health_path")]
    public string HealthPath { get; init; } = "/health";

    [JsonPropertyName("health_property")]
    public string HealthProperty { get; init; } = "ok";

    [JsonPropertyName("health_value")]
    public string HealthValue { get; init; } = "true";

    [JsonPropertyName("release_property")]
    public string ReleaseProperty { get; init; } = "release_version";

    [JsonPropertyName("contract_property")]
    public string ContractProperty { get; init; } = "contract_version";

    [JsonPropertyName("environment")]
    public Dictionary<string, string> Environment { get; init; } = new(StringComparer.Ordinal);

    [JsonPropertyName("startup_timeout_seconds")]
    public int StartupTimeoutSeconds { get; init; } = 60;

    public Uri EndpointUri => new(Endpoint, UriKind.Absolute);

    public void Validate(string releaseVersion)
    {
        if (string.IsNullOrWhiteSpace(Id)
            || string.IsNullOrWhiteSpace(Version)
            || string.IsNullOrWhiteSpace(Executable)
            || string.IsNullOrWhiteSpace(Endpoint)
            || string.IsNullOrWhiteSpace(ReleaseProperty)
            || string.IsNullOrWhiteSpace(ContractProperty))
        {
            throw new InvalidOperationException($"Runtime component {Id} has incomplete launch metadata.");
        }

        if (!string.Equals(Version, releaseVersion, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Runtime component {Id} version {Version} does not match release version {releaseVersion}.");
        }

        if (!Uri.TryCreate(Endpoint, UriKind.Absolute, out var endpoint)
            || !string.Equals(endpoint.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase)
            || !string.Equals(endpoint.Host, "127.0.0.1", StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Runtime component {Id} endpoint must be a loopback HTTP URI.");
        }

        if (StartupTimeoutSeconds is < 1 or > 300)
        {
            throw new InvalidOperationException($"Runtime component {Id} startup_timeout_seconds must be between 1 and 300.");
        }
    }
}

public sealed record RuntimeEndpointSet(Uri Lifecycle, Uri Governance, Uri Operators)
{
    public string LifecycleBaseUrl => Lifecycle.ToString().TrimEnd('/');
    public string GovernanceBaseUrl => Governance.ToString().TrimEnd('/');
    public string OperatorsBaseUrl => Operators.ToString().TrimEnd('/');
}

public static class RuntimeManifestLocator
{
    public static string? Find(string? explicitPath = null, string? appBaseDirectory = null)
    {
        var overrideAllowed = string.Equals(
            Environment.GetEnvironmentVariable("AIWF_ALLOW_RUNTIME_MANIFEST_OVERRIDE"),
            "1",
            StringComparison.Ordinal);
        var candidates = new[]
        {
            explicitPath,
            overrideAllowed ? Environment.GetEnvironmentVariable("AIWF_RUNTIME_MANIFEST") : null,
            Path.Combine(appBaseDirectory ?? AppContext.BaseDirectory, "runtime", "runtime-manifest.json"),
            Path.Combine(appBaseDirectory ?? AppContext.BaseDirectory, "..", "runtime", "runtime-manifest.json"),
            Path.Combine(appBaseDirectory ?? AppContext.BaseDirectory, "runtime-manifest.json"),
        };

        return candidates
            .Where(static candidate => !string.IsNullOrWhiteSpace(candidate))
            .Select(static candidate => Path.GetFullPath(candidate!))
            .FirstOrDefault(File.Exists);
    }
}

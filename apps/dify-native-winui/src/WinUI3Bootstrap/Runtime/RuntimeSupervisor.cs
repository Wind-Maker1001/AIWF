using System.Diagnostics;
using System.Text.Json;

namespace AIWF.Native.Runtime;

public sealed record RuntimeComponentStatus(
    string Id,
    bool Ready,
    bool StartedBySupervisor,
    string Detail,
    bool TerminalFailure = false,
    bool EndpointResponded = false);

public sealed record RuntimeReadiness(
    bool IsReady,
    string ReleaseVersion,
    IReadOnlyList<RuntimeComponentStatus> Components)
{
    public string FailureDetail => Components.FirstOrDefault(static component => !component.Ready)?.Detail ?? string.Empty;
}

public interface IRuntimeProcess : IDisposable
{
    bool HasExited { get; }
    void Stop();
}

public interface IRuntimeProcessLauncher
{
    IRuntimeProcess Start(ProcessStartInfo startInfo);
}

internal sealed class DefaultRuntimeProcessLauncher : IRuntimeProcessLauncher
{
    public IRuntimeProcess Start(ProcessStartInfo startInfo) => new ProcessHandle(
        Process.Start(startInfo) ?? throw new InvalidOperationException($"Unable to start runtime component: {startInfo.FileName}"));
}

internal sealed class ProcessHandle(Process process) : IRuntimeProcess
{
    public bool HasExited => process.HasExited;

    public void Stop()
    {
        if (!process.HasExited)
        {
            process.Kill(entireProcessTree: true);
            process.WaitForExit(5000);
        }
    }

    public void Dispose() => process.Dispose();
}

/// <summary>
/// Starts the packaged local runtime in dependency order.  It deliberately
/// never retries a caller's request: a restarted component only serves new
/// work after it becomes healthy again.
/// </summary>
public sealed class RuntimeSupervisor : IAsyncDisposable
{
    private readonly RuntimeBundleManifest _manifest;
    private readonly string _manifestDirectory;
    private readonly HttpClient _http;
    private readonly IRuntimeProcessLauncher _processLauncher;
    private readonly IReadOnlyDictionary<string, string> _runtimeEnvironment;
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);
    private readonly Dictionary<string, IRuntimeProcess> _started = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _monitorCancellation = new();
    private readonly TimeSpan _monitorInterval;
    private Task? _monitorTask;
    private bool _stopped;

    public RuntimeSupervisor(
        RuntimeBundleManifest manifest,
        string manifestPath,
        HttpClient? httpClient = null,
        IRuntimeProcessLauncher? processLauncher = null,
        TimeSpan? monitorInterval = null)
    {
        _manifest = manifest ?? throw new ArgumentNullException(nameof(manifest));
        _manifest.Validate();
        _manifestDirectory = Path.GetDirectoryName(Path.GetFullPath(manifestPath))
            ?? throw new InvalidOperationException("Runtime manifest directory could not be resolved.");
        _http = httpClient ?? new HttpClient();
        _processLauncher = processLauncher ?? new DefaultRuntimeProcessLauncher();
        _monitorInterval = monitorInterval ?? TimeSpan.FromSeconds(1);
        if (_monitorInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(monitorInterval), "Runtime monitor interval must be positive.");
        }
        _runtimeEnvironment = LoadRuntimeEnvironment();
    }

    public RuntimeEndpointSet Endpoints => _manifest.GetEndpoints();
    public bool OwnsRuntime => true;

    public async Task<RuntimeReadiness> EnsureReadyAsync(CancellationToken cancellationToken = default)
    {
        using var linkedCancellation = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            _monitorCancellation.Token);
        var runtimeCancellation = linkedCancellation.Token;
        await _lifecycleLock.WaitAsync(runtimeCancellation).ConfigureAwait(false);
        try
        {
            if (_stopped)
            {
                throw new ObjectDisposedException(nameof(RuntimeSupervisor));
            }

            var statuses = new List<RuntimeComponentStatus>();
            foreach (var component in _manifest.Components)
            {
                RuntimeComponentStatus health;
                try
                {
                    health = await TryCheckHealthAsync(component, runtimeCancellation).ConfigureAwait(false);
                    if (!_started.ContainsKey(component.Id) && health.EndpointResponded)
                    {
                        statuses.Add(health with
                        {
                            Ready = false,
                            StartedBySupervisor = false,
                            TerminalFailure = true,
                            Detail = $"{component.Id} endpoint is already served by an unmanaged process; stop it before starting AIWF. Probe detail: {health.Detail}",
                        });
                        StopStartedComponents();
                        return new RuntimeReadiness(false, _manifest.ReleaseVersion, statuses);
                    }
                    if (!health.Ready)
                    {
                        StartComponent(component);
                        health = await WaitForHealthAsync(component, runtimeCancellation).ConfigureAwait(false);
                    }
                }
                catch (Exception exception) when (!runtimeCancellation.IsCancellationRequested)
                {
                    statuses.Add(new RuntimeComponentStatus(
                        component.Id,
                        false,
                        false,
                        $"{component.Id} failed to start: {exception.Message}"));
                    StopStartedComponents();
                    return new RuntimeReadiness(false, _manifest.ReleaseVersion, statuses);
                }

                statuses.Add(health with
                {
                    StartedBySupervisor = _started.ContainsKey(component.Id),
                });

                if (!health.Ready)
                {
                    StopStartedComponents();
                    return new RuntimeReadiness(false, _manifest.ReleaseVersion, statuses);
                }
            }

            StartMonitor();
            return new RuntimeReadiness(true, _manifest.ReleaseVersion, statuses);
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    public async Task StopAsync()
    {
        _monitorCancellation.Cancel();
        await _lifecycleLock.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_stopped)
            {
                return;
            }

            _stopped = true;
            StopStartedComponents();
        }
        finally
        {
            _lifecycleLock.Release();
        }

        if (_monitorTask is not null)
        {
            try
            {
                await _monitorTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }
    }

    private void StartMonitor()
    {
        _monitorTask ??= Task.Run(
            () => MonitorStartedComponentsAsync(_monitorCancellation.Token),
            _monitorCancellation.Token);
    }

    private async Task MonitorStartedComponentsAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            await Task.Delay(_monitorInterval, cancellationToken).ConfigureAwait(false);
            await _lifecycleLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (_stopped)
                {
                    return;
                }

                foreach (var component in _manifest.Components)
                {
                    if (_started.TryGetValue(component.Id, out var process) && !process.HasExited)
                    {
                        continue;
                    }

                    // Recovery is intentionally limited to the failed component. No
                    // caller request is captured or replayed by the supervisor.
                    try
                    {
                        StartComponent(component);
                        var recovery = await WaitForHealthAsync(component, cancellationToken).ConfigureAwait(false);
                        if (!recovery.Ready)
                        {
                            StopComponent(component.Id);
                        }
                    }
                    catch (Exception) when (!cancellationToken.IsCancellationRequested)
                    {
                        // Leave the component absent so the next monitor pass retries
                        // only that component. Requests are never retained or replayed.
                        StopComponent(component.Id);
                    }
                }
            }
            finally
            {
                _lifecycleLock.Release();
            }
        }
    }

    private void StartComponent(RuntimeComponentManifest component)
    {
        if (_started.TryGetValue(component.Id, out var existing) && !existing.HasExited)
        {
            return;
        }

        if (existing is not null)
        {
            existing.Dispose();
            _started.Remove(component.Id);
        }

        var startInfo = new ProcessStartInfo
        {
            FileName = ResolvePath(component.Executable),
            WorkingDirectory = string.IsNullOrWhiteSpace(component.WorkingDirectory)
                ? _manifestDirectory
                : ResolvePath(component.WorkingDirectory),
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        foreach (var argument in component.Arguments)
        {
            startInfo.ArgumentList.Add(argument);
        }
        foreach (var (key, value) in _runtimeEnvironment)
        {
            startInfo.Environment[key] = Environment.ExpandEnvironmentVariables(value);
        }
        foreach (var (key, value) in component.Environment)
        {
            startInfo.Environment[key] = Environment.ExpandEnvironmentVariables(value);
        }

        _started[component.Id] = _processLauncher.Start(startInfo);
    }

    private void StopStartedComponents()
    {
        foreach (var component in _manifest.Components.AsEnumerable().Reverse())
        {
            if (_started.Remove(component.Id, out var process))
            {
                try
                {
                    process.Stop();
                }
                finally
                {
                    process.Dispose();
                }
            }
        }
    }

    private void StopComponent(string componentId)
    {
        if (!_started.Remove(componentId, out var process))
        {
            return;
        }

        try
        {
            process.Stop();
        }
        finally
        {
            process.Dispose();
        }
    }

    private async Task<RuntimeComponentStatus> WaitForHealthAsync(
        RuntimeComponentManifest component,
        CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(component.StartupTimeoutSeconds);
        RuntimeComponentStatus latest = new(component.Id, false, false, "Component did not become healthy.");
        while (DateTimeOffset.UtcNow < deadline)
        {
            cancellationToken.ThrowIfCancellationRequested();
            latest = await TryCheckHealthAsync(component, cancellationToken).ConfigureAwait(false);
            if (latest.Ready)
            {
                return latest;
            }
            if (latest.TerminalFailure)
            {
                return latest;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(400), cancellationToken).ConfigureAwait(false);
        }

        return latest with { Detail = $"{component.Id} startup timed out: {latest.Detail}" };
    }

    private async Task<RuntimeComponentStatus> TryCheckHealthAsync(
        RuntimeComponentManifest component,
        CancellationToken cancellationToken)
    {
        try
        {
            var healthUri = new Uri(component.EndpointUri, component.HealthPath);
            using var response = await _http.GetAsync(healthUri, cancellationToken).ConfigureAwait(false);
            var body = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
            if (!response.IsSuccessStatusCode)
            {
                return new RuntimeComponentStatus(
                    component.Id,
                    false,
                    false,
                    $"HTTP {(int)response.StatusCode}",
                    EndpointResponded: true);
            }

            using var document = JsonDocument.Parse(body);
            if (!document.RootElement.TryGetProperty(component.HealthProperty, out var value))
            {
                return new RuntimeComponentStatus(
                    component.Id,
                    false,
                    false,
                    $"Health response lacks {component.HealthProperty}.",
                    EndpointResponded: true);
            }

            var actual = value.ValueKind switch
            {
                JsonValueKind.True => "true",
                JsonValueKind.False => "false",
                JsonValueKind.String => value.GetString() ?? string.Empty,
                _ => value.GetRawText(),
            };
            var ready = string.Equals(actual, component.HealthValue, StringComparison.OrdinalIgnoreCase);
            if (!ready)
            {
                return new RuntimeComponentStatus(
                    component.Id,
                    false,
                    false,
                    $"Expected {component.HealthProperty}={component.HealthValue}, got {actual}.",
                    EndpointResponded: true);
            }

            var actualRelease = ReadJsonProperty(document.RootElement, component.ReleaseProperty);
            if (!string.Equals(actualRelease, _manifest.ReleaseVersion, StringComparison.Ordinal))
            {
                return new RuntimeComponentStatus(
                    component.Id,
                    false,
                    false,
                    $"{component.Id} release mismatch: expected {_manifest.ReleaseVersion}, got {actualRelease ?? "<missing>"}.",
                    TerminalFailure: true,
                    EndpointResponded: true);
            }

            var actualContract = ReadJsonProperty(document.RootElement, component.ContractProperty);
            if (!string.Equals(actualContract, _manifest.ContractVersion, StringComparison.Ordinal))
            {
                return new RuntimeComponentStatus(
                    component.Id,
                    false,
                    false,
                    $"{component.Id} contract mismatch: expected {_manifest.ContractVersion}, got {actualContract ?? "<missing>"}.",
                    TerminalFailure: true,
                    EndpointResponded: true);
            }
            return new RuntimeComponentStatus(
                component.Id,
                true,
                false,
                "healthy and version-compatible",
                EndpointResponded: true);
        }
        catch (Exception exception) when (!cancellationToken.IsCancellationRequested
            && exception is HttpRequestException or TaskCanceledException or JsonException)
        {
            return new RuntimeComponentStatus(component.Id, false, false, exception.Message);
        }
    }

    private static string? ReadJsonProperty(JsonElement root, string propertyPath)
    {
        var current = root;
        foreach (var segment in propertyPath.Split('.', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (current.ValueKind != JsonValueKind.Object || !current.TryGetProperty(segment, out current))
            {
                return null;
            }
        }

        return current.ValueKind == JsonValueKind.String ? current.GetString() : current.GetRawText();
    }

    private string ResolvePath(string path)
    {
        var resolved = Path.GetFullPath(
            Path.IsPathRooted(path) ? path : Path.Combine(_manifestDirectory, path));
        var relative = Path.GetRelativePath(_manifestDirectory, resolved);
        if (Path.IsPathRooted(relative)
            || string.Equals(relative, "..", StringComparison.Ordinal)
            || relative.StartsWith($"..{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
            || relative.StartsWith($"..{Path.AltDirectorySeparatorChar}", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("Runtime manifest paths must remain inside the runtime bundle.");
        }

        return resolved;
    }

    private IReadOnlyDictionary<string, string> LoadRuntimeEnvironment()
    {
        if (string.IsNullOrWhiteSpace(_manifest.EnvironmentFile))
        {
            return new Dictionary<string, string>(StringComparer.Ordinal);
        }

        var environment = new Dictionary<string, string>(StringComparer.Ordinal);
        var path = ResolvePath(_manifest.EnvironmentFile);
        if (!File.Exists(path))
        {
            return environment;
        }

        foreach (var rawLine in File.ReadLines(path))
        {
            var line = rawLine.Trim();
            if (line.Length == 0 || line.StartsWith('#'))
            {
                continue;
            }

            var separator = line.IndexOf('=');
            if (separator <= 0)
            {
                throw new InvalidOperationException($"Invalid runtime environment entry: {rawLine}");
            }

            var key = line[..separator].Trim();
            var value = line[(separator + 1)..].Trim().Trim('"');
            if (string.IsNullOrWhiteSpace(key))
            {
                throw new InvalidOperationException("Runtime environment keys must not be empty.");
            }

            environment[key] = value;
        }

        return environment;
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync().ConfigureAwait(false);
        _monitorCancellation.Dispose();
        _lifecycleLock.Dispose();
        _http.Dispose();
    }
}

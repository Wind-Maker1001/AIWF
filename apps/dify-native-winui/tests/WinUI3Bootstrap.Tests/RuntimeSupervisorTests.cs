using System.Diagnostics;
using System.Net;
using System.Text;
using AIWF.Native.Runtime;
using Xunit;

namespace AIWF.Native.Tests;

public sealed class RuntimeSupervisorTests
{
    [Fact]
    public void Manifest_requires_the_three_components_in_dependency_order()
    {
        var manifest = CreateManifest();

        manifest.Validate();
        Assert.Equal("http://127.0.0.1:18080/", manifest.GetEndpoints().Lifecycle.ToString());

        var invalid = new RuntimeBundleManifest
        {
            ReleaseVersion = "1.2.0",
            Components = [
                CreateComponent(RuntimeComponentIds.Glue, "18081", "ok", "true"),
                CreateComponent(RuntimeComponentIds.Accel, "18082", "ok", "true"),
                CreateComponent(RuntimeComponentIds.Base, "18080", "status", "UP"),
            ],
        };
        Assert.Throws<InvalidOperationException>(invalid.Validate);
    }

    [Fact]
    public async Task Supervisor_starts_components_in_order_and_stops_them_in_reverse_order()
    {
        var launcher = new RecordingLauncher();
        var handler = new StartsAfterFirstHealthProbeHandler();
        var manifestPath = Path.Combine(Path.GetTempPath(), $"aiwf-runtime-{Guid.NewGuid():N}", "runtime-manifest.json");
        Directory.CreateDirectory(Path.GetDirectoryName(manifestPath)!);
        try
        {
            await using var supervisor = new RuntimeSupervisor(
                CreateManifest(),
                manifestPath,
                new HttpClient(handler),
                launcher);

            var readiness = await supervisor.EnsureReadyAsync();

            Assert.True(readiness.IsReady);
            Assert.Equal(["accel-rust.exe", "glue-python.exe", "base-java.exe"], launcher.Started.Select(info => Path.GetFileName(info.FileName)));

            await supervisor.StopAsync();
            Assert.Equal(["base-java.exe", "glue-python.exe", "accel-rust.exe"], launcher.Stopped);
        }
        finally
        {
            Directory.Delete(Path.GetDirectoryName(manifestPath)!, recursive: true);
        }
    }

    [Fact]
    public async Task Supervisor_restarts_only_a_crashed_component_without_replaying_work()
    {
        var launcher = new RecordingLauncher();
        var handler = new StartsAfterFirstHealthProbeHandler();
        var manifestPath = Path.Combine(Path.GetTempPath(), $"aiwf-runtime-{Guid.NewGuid():N}", "runtime-manifest.json");
        Directory.CreateDirectory(Path.GetDirectoryName(manifestPath)!);
        try
        {
            await using var supervisor = new RuntimeSupervisor(
                CreateManifest(),
                manifestPath,
                new HttpClient(handler),
                launcher,
                TimeSpan.FromMilliseconds(10));

            Assert.True((await supervisor.EnsureReadyAsync()).IsReady);
            launcher.Processes[RuntimeComponentIds.Glue][0].Crash();

            var deadline = DateTimeOffset.UtcNow.AddSeconds(2);
            while (launcher.Processes[RuntimeComponentIds.Glue].Count < 2 && DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(20);
            }

            Assert.Single(launcher.Processes[RuntimeComponentIds.Accel]);
            Assert.Equal(2, launcher.Processes[RuntimeComponentIds.Glue].Count);
            Assert.Single(launcher.Processes[RuntimeComponentIds.Base]);
        }
        finally
        {
            Directory.Delete(Path.GetDirectoryName(manifestPath)!, recursive: true);
        }
    }

    [Fact]
    public async Task Supervisor_fails_closed_when_a_running_component_version_mismatches()
    {
        var manifestPath = Path.Combine(Path.GetTempPath(), $"aiwf-runtime-{Guid.NewGuid():N}", "runtime-manifest.json");
        Directory.CreateDirectory(Path.GetDirectoryName(manifestPath)!);
        try
        {
            var launcher = new RecordingLauncher();
            await using var supervisor = new RuntimeSupervisor(
                CreateManifest(),
                manifestPath,
                new HttpClient(new VersionMismatchHandler()),
                launcher);

            var stopwatch = Stopwatch.StartNew();
            var readiness = await supervisor.EnsureReadyAsync();
            stopwatch.Stop();

            Assert.False(readiness.IsReady);
            Assert.Contains("release mismatch", readiness.FailureDetail, StringComparison.OrdinalIgnoreCase);
            Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(1), $"version mismatch took {stopwatch.Elapsed}");
            Assert.Equal(["accel-rust.exe"], launcher.Started.Select(info => Path.GetFileName(info.FileName)));
        }
        finally
        {
            Directory.Delete(Path.GetDirectoryName(manifestPath)!, recursive: true);
        }
    }

    [Fact]
    public async Task Supervisor_stops_started_dependencies_when_a_component_cannot_launch()
    {
        var launcher = new FailingGlueLauncher();
        var manifestPath = Path.Combine(Path.GetTempPath(), $"aiwf-runtime-{Guid.NewGuid():N}", "runtime-manifest.json");
        Directory.CreateDirectory(Path.GetDirectoryName(manifestPath)!);
        try
        {
            await using var supervisor = new RuntimeSupervisor(
                CreateManifest(),
                manifestPath,
                new HttpClient(new StartsAfterFirstHealthProbeHandler()),
                launcher);

            var readiness = await supervisor.EnsureReadyAsync();

            Assert.False(readiness.IsReady);
            Assert.Contains("failed to start", readiness.FailureDetail, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(["accel-rust.exe"], launcher.Started.Select(info => Path.GetFileName(info.FileName)));
            Assert.Equal(["accel-rust.exe"], launcher.Stopped);
        }
        finally
        {
            Directory.Delete(Path.GetDirectoryName(manifestPath)!, recursive: true);
        }
    }

    private static RuntimeBundleManifest CreateManifest() => new()
    {
        ReleaseVersion = "1.2.0",
        ContractVersion = "workflow.v1",
        Components = [
            CreateComponent(RuntimeComponentIds.Accel, "18082", "ok", "true"),
            CreateComponent(RuntimeComponentIds.Glue, "18081", "ok", "true"),
            CreateComponent(RuntimeComponentIds.Base, "18080", "status", "UP"),
        ],
    };

    private static RuntimeComponentManifest CreateComponent(string id, string port, string healthProperty, string healthValue) => new()
    {
        Id = id,
        Version = "1.2.0",
        Executable = $"{id}.exe",
        Endpoint = $"http://127.0.0.1:{port}",
        HealthProperty = healthProperty,
        HealthValue = healthValue,
        StartupTimeoutSeconds = 2,
    };

    private sealed class RecordingLauncher : IRuntimeProcessLauncher
    {
        public List<ProcessStartInfo> Started { get; } = [];
        public List<string> Stopped { get; } = [];
        public Dictionary<string, List<RecordingProcess>> Processes { get; } = new(StringComparer.Ordinal);

        public IRuntimeProcess Start(ProcessStartInfo startInfo)
        {
            Started.Add(startInfo);
            var id = Path.GetFileNameWithoutExtension(startInfo.FileName);
            var process = new RecordingProcess(Path.GetFileName(startInfo.FileName), Stopped);
            if (!Processes.TryGetValue(id, out var processes))
            {
                processes = [];
                Processes[id] = processes;
            }
            processes.Add(process);
            return process;
        }
    }

    private sealed class FailingGlueLauncher : IRuntimeProcessLauncher
    {
        public List<ProcessStartInfo> Started { get; } = [];
        public List<string> Stopped { get; } = [];

        public IRuntimeProcess Start(ProcessStartInfo startInfo)
        {
            if (Path.GetFileNameWithoutExtension(startInfo.FileName) == RuntimeComponentIds.Glue)
            {
                throw new InvalidOperationException("simulated launch failure");
            }

            Started.Add(startInfo);
            return new RecordingProcess(Path.GetFileName(startInfo.FileName), Stopped);
        }
    }

    private sealed class RecordingProcess(string name, List<string> stopped) : IRuntimeProcess
    {
        public bool HasExited { get; private set; }

        public void Stop()
        {
            HasExited = true;
            stopped.Add(name);
        }

        public void Crash() => HasExited = true;

        public void Dispose()
        {
        }
    }

    private sealed class StartsAfterFirstHealthProbeHandler : HttpMessageHandler
    {
        private readonly HashSet<string> _seen = new(StringComparer.Ordinal);

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var key = request.RequestUri!.Authority;
            var isFirstProbe = _seen.Add(key);
            var body = request.RequestUri.Port == 18080
                ? "{\"status\":\"UP\",\"release_version\":\"1.2.0\",\"contract_version\":\"workflow.v1\"}"
                : "{\"ok\":true,\"release_version\":\"1.2.0\",\"contract_version\":\"workflow.v1\"}";
            return Task.FromResult(new HttpResponseMessage(isFirstProbe ? HttpStatusCode.ServiceUnavailable : HttpStatusCode.OK)
            {
                Content = new StringContent(body, Encoding.UTF8, "application/json"),
            });
        }
    }

    private sealed class VersionMismatchHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent(
                    "{\"ok\":true,\"release_version\":\"0.9.0\",\"contract_version\":\"workflow.v1\"}",
                    Encoding.UTF8,
                    "application/json"),
            });
    }
}

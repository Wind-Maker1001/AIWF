using AIWF.Native.Runtime;

namespace AIWF.Native.Tests;

internal static class RuntimeTestFacade
{
    public static IDesktopRuntimeFacade Create(
        HttpClient http,
        string lifecycle = "http://127.0.0.1:18080",
        string governance = "http://127.0.0.1:18081",
        string operators = "http://127.0.0.1:18082") =>
        DesktopRuntimeFacade.CreateForTests(
            http,
            new RuntimeEndpointSet(new Uri(lifecycle), new Uri(governance), new Uri(operators)));
}

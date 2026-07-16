# AIWF WinUI Quickstart

WinUI is the sole desktop entry. In development and in the installed product it uses the same runtime supervisor; do not start Java, Glue, or Rust manually for normal desktop use.

```powershell
powershell -ExecutionPolicy Bypass -File .\ops\scripts\run_aiwf_frontend.ps1
```

The first development launch builds and stages the same complete managed runtime used by the installer. Later launches may reuse it with `-SkipRuntimeBuild`; the command refuses to run while manually started sidecars occupy the product ports.

To build the app:

```powershell
dotnet build .\apps\dify-native-winui\src\WinUI3Bootstrap\WinUI3Bootstrap.csproj -c Release -p:Platform=x64
```

To create the user distribution:

```powershell
powershell -ExecutionPolicy Bypass -File .\ops\scripts\release_frontend_productize.ps1 -Version "<version>" -CreateZip
```

The output contains `Install_AIWF_Native_WinUI.cmd`. On first start, the app backs up retired Electron data, imports canonical templates and local run records, and queues canonical version snapshots for the Glue governance owner. Records using a `graph` alias remain only in the backup.

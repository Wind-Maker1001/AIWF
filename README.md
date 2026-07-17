# AIWF

AIWF is one local-first Windows desktop product. Its only user entry is the WinUI application in `apps/dify-native-winui`; Java, Python, and Rust ship as its private managed runtime.

## Product shape

- `apps/dify-native-winui` — the only user interface and installer entry.
- `apps/accel-rust` — executable workflow and operator authority.
- `apps/glue-python` — governance state and flow coordination authority.
- `apps/base-java` — lifecycle, jobs, steps, and artifacts authority.

WinUI starts and stops the three sidecars from `runtime/` through `IDesktopRuntimeFacade`. UI code does not own ports, routes, `HttpClient`, or a fallback execution engine.

## Run and deliver

```powershell
powershell -ExecutionPolicy Bypass -File .\ops\scripts\run_aiwf_frontend.ps1
powershell -ExecutionPolicy Bypass -File .\ops\scripts\release_frontend_productize.ps1 -Version "<version>" -CreateZip
```

The release command creates one WinUI bundle containing the app, `runtime/`, a manifest, migration support, and checksums. Stable packaging requires a clean Git worktree, records the full source revision in `manifest.json`, and writes an external `.zip.sha256` file next to the ZIP. See [the product architecture](docs/desktop_product_architecture.md), [the native runtime delivery guide](docs/native_runtime_delivery.md), and [verification](docs/verification.md).

## Verification

```powershell
powershell -ExecutionPolicy Bypass -File .\ops\scripts\ci_check.ps1
```

The verification evidence is limited to generated/compiled contracts, a complete installer payload, and migration regression samples. `workflow_definition` is the only accepted workflow payload; `graph` is not restored after migration.

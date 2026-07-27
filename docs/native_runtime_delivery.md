# Native WinUI managed runtime

The WinUI distribution is one desktop product, not four separately operated applications. The installer carries `runtime/` alongside `app/`; WinUI reads `runtime/runtime-manifest.json` and starts the local processes in this order:

1. `accel-rust`
2. `glue-python`
3. `base-java`

Every component must declare the same release version in the manifest and pass its own loopback health endpoint before the app reports the runtime ready. A failed startup or version mismatch fails closed. Restarting a component restores only later requests; it never replays a workflow run.

The packaged Rust and Java services explicitly bind to `127.0.0.1`; changing their host environment variables is an intentional operator override. When request or plugin signing is enabled, signatures are lowercase hexadecimal HMAC-SHA256 values. Signatures produced by the former raw SHA-256 prefix scheme are intentionally rejected and must be regenerated.

## Build a distribution

`package_native_winui_bundle.ps1` now creates the embedded runtime by default. It builds the Rust executable and Java jar, creates an isolated Python environment for Glue, copies a Java runtime, and writes `runtime/runtime-manifest.json` plus `SHA256SUMS.txt`. The product manifest records the full Git source revision and dirty state. A `stable` build fails unless the Git worktree is clean; `-CreateZip` also writes and verifies `AIWF_Native_WinUI_Bundle.zip.sha256` beside the archive. Full Integration always builds this archive, verifies its complete hash against the sidecar, and performs distribution acceptance from the ZIP.

```powershell
powershell -ExecutionPolicy Bypass -File .\ops\scripts\package_native_winui_bundle.ps1 -Version "<version>"
```

`runtime/runtime.env` contains the release identity and local data locations generated for that bundle. An in-place upgrade replaces it so an older release/contract identity cannot leak into the new runtime. User data lives outside the immutable runtime payload. No development `dev.env` is copied into a release bundle.

The installer validates every file against `SHA256SUMS.txt` before replacing an existing installation. The packaged verifier launches WinUI with no pre-started services, checks all three component identities, validates both valid and invalid workflows, executes the real import/clean/compute/review/output path, persists and reads a governed version, runs that reference through Java → Glue → Rust, kills Glue to prove component-only recovery without request replay, then closes WinUI and proves that no managed runtime process remains.

## Compatibility migration

On its first launch, WinUI searches the legacy Electron user-data locations, backs up each discovered `workflow_store` under `%LOCALAPPDATA%\AIWF\migrations\electron-backup`, and imports only templates that already contain a canonical `workflow_definition`. Graph-only templates remain in that backup and are not reintroduced as executable inputs. The migration marker makes the operation idempotent.

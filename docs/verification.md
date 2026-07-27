# AIWF Verification

AIWF retains three product-level verification classes.

1. Contract generation and compiled boundary: `verify_generated_contracts.ps1`, the WinUI facade boundary, and the complete Python, Rust, Java, and WinUI component test suites.
2. Complete installer payload: `verify_native_winui_bundle.ps1` verifies one entry point, source provenance, the embedded runtime manifest, component versions/commands, internal checksums, and—when supplied—the complete ZIP against its external checksum sidecar. Stable packaging rejects a dirty Git worktree. Full CI requires `-CreateZip` and runs installation, fault, business, and shutdown acceptance from the ZIP rather than the assembly directory.
3. Migration and regression samples: runtime supervisor and one-way Electron migration tests cover idempotency, canonical templates, version snapshots, local run records, and graph-alias rejection.

Run the normal local check:

```powershell
python -m pip install -r .\apps\glue-python\requirements-lock.txt -r .\apps\glue-python\requirements-test.txt
powershell -ExecutionPolicy Bypass -File .\ops\scripts\ci_check.ps1
```

The `Default` and `Quick` profiles run contract/compile, complete component tests, and migration regression checks without inspecting ignored local release artifacts. The `Full` profile requires a freshly built ZIP distribution and performs the complete installer, fault, business, and shutdown acceptance path.

Run product verification directly:

```powershell
powershell -ExecutionPolicy Bypass -File .\ops\scripts\verify_product_runtime.ps1
```

Run installer verification after packaging:

```powershell
powershell -ExecutionPolicy Bypass -File .\ops\scripts\verify_native_winui_bundle.ps1 -BundleRoot .\release\native_winui_bundle_<version>\AIWF_Native_WinUI_Bundle
```

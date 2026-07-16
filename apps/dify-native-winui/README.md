# AIWF WinUI Desktop

This project is the only AIWF user-facing desktop application. It starts the packaged Rust, Glue, and Java runtime through `IDesktopRuntimeFacade` and `RuntimeSupervisor`.

Use `ops/scripts/run_aiwf_frontend.ps1` for development and `ops/scripts/package_native_winui_bundle.ps1` for the complete distribution. Runtime sidecars are private to this product and must not be started manually in the normal desktop workflow.

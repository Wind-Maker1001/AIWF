param([string]$Root = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $Root) { $Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot) }

powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "check_rust_generated_contracts.ps1") -Root $Root
if ($LASTEXITCODE -ne 0) { throw "Rust server-generated contracts are stale or incomplete" }
python (Join-Path $PSScriptRoot "export_glue_openapi.py") --root $Root --check
if ($LASTEXITCODE -ne 0) { throw "Glue server-generated OpenAPI is stale or incomplete" }
python (Join-Path $PSScriptRoot "export_base_java_openapi.py") --root $Root --check
if ($LASTEXITCODE -ne 0) { throw "Base Java server-generated OpenAPI is stale or incomplete" }
python (Join-Path $PSScriptRoot "generate_openapi_clients.py") --root $Root --check
if ($LASTEXITCODE -ne 0) { throw "OpenAPI generated clients are stale or incomplete" }
Write-Host "[ OK ] OpenAPI 3.1 generated clients are current" -ForegroundColor Green

param(
  [string]$Root = "",
  [switch]$SkipWinUiTests
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $Root) { $Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot) }

# Category 1: generated HTTP/RPC contracts and the compiled facade boundary.
powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "verify_generated_contracts.ps1")
if ($LASTEXITCODE -ne 0) { throw "OpenAPI/client contract verification failed" }
powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "check_winui_runtime_boundary.ps1") -Root $Root
if ($LASTEXITCODE -ne 0) { throw "WinUI facade boundary verification failed" }

# Category 3: one-way Electron data migration and runtime-supervisor regression.
if (-not $SkipWinUiTests) {
  dotnet test (Join-Path $Root "apps\dify-native-winui\tests\WinUI3Bootstrap.Tests\WinUI3Bootstrap.Tests.csproj") --filter "FullyQualifiedName~RuntimeSupervisorTests|FullyQualifiedName~ElectronDataMigrationServiceTests"
  if ($LASTEXITCODE -ne 0) { throw "desktop runtime and migration tests failed" }
}

[ordered]@{
  ok = $true
  checks = @("contract_generation_and_compile_boundary", "migration_and_runtime_regression")
} | ConvertTo-Json -Compress

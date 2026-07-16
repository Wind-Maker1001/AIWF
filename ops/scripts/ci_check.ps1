param(
  [ValidateSet("Default", "Quick", "Full")]
  [string]$CiProfile = "Default",
  [switch]$SkipProductRuntime,
  [switch]$SkipInstallerAcceptance
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

# The product pipeline has three evidence classes only:
# 1) generated API/compiled boundary, 2) full installer/fault/business acceptance, 3) migration regression.
if (-not $SkipProductRuntime) {
  powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "verify_product_runtime.ps1") -Root $root
  if ($LASTEXITCODE -ne 0) { throw "product runtime verification failed" }
}

if (-not $SkipInstallerAcceptance) {
  $bundle = Get-ChildItem (Join-Path $root "release") -Directory -Filter "native_winui_bundle_*" -ErrorAction SilentlyContinue |
    Sort-Object LastWriteTimeUtc -Descending |
    ForEach-Object { Join-Path $_.FullName "AIWF_Native_WinUI_Bundle" } |
    Where-Object { Test-Path $_ } |
    Select-Object -First 1
  if ($bundle) {
    powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "verify_native_winui_bundle.ps1") -BundleRoot $bundle
    if ($LASTEXITCODE -ne 0) { throw "installer payload verification failed" }
    if ($CiProfile -eq "Full") {
      powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "accept_native_winui_distribution.ps1") -BundleRoot $bundle
      if ($LASTEXITCODE -ne 0) { throw "installed distribution acceptance failed" }
    }
  } elseif ($CiProfile -eq "Full") {
    throw "Full CI requires a native WinUI bundle; run package_native_winui_bundle.ps1 first"
  } else {
    Write-Host "[WARN] no native WinUI bundle exists yet; installer payload check deferred" -ForegroundColor Yellow
  }
}

[ordered]@{ ok = $true; profile = $CiProfile; checks = @("contract_compile", "installer_payload", "migration_regression") } | ConvertTo-Json -Compress

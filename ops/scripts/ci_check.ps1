param(
  [ValidateSet("Default", "Quick", "Full")]
  [string]$CiProfile = "Default",
  [switch]$SkipProductRuntime
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

# The product pipeline has three evidence classes only:
# 1) generated API/compiled boundary, 2) full installer/fault/business acceptance, 3) migration regression.
$checks = [System.Collections.Generic.List[string]]::new()
if (-not $SkipProductRuntime) {
  powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "verify_product_runtime.ps1") -Root $root
  if ($LASTEXITCODE -ne 0) { throw "product runtime verification failed" }
  $checks.Add("contract_compile")
  $checks.Add("component_tests")
  $checks.Add("migration_regression")
}

if ($CiProfile -eq "Full") {
  $releaseDirectory = Get-ChildItem (Join-Path $root "release") -Directory -Filter "native_winui_bundle_*" -ErrorAction SilentlyContinue |
    Sort-Object LastWriteTimeUtc -Descending |
    Where-Object { Test-Path (Join-Path $_.FullName "AIWF_Native_WinUI_Bundle") } |
    Select-Object -First 1
  if ($releaseDirectory) {
    $bundle = Join-Path $releaseDirectory.FullName "AIWF_Native_WinUI_Bundle"
    $zip = Join-Path $releaseDirectory.FullName "AIWF_Native_WinUI_Bundle.zip"
    $verifyArguments = @(
      "-ExecutionPolicy", "Bypass",
      "-File", (Join-Path $PSScriptRoot "verify_native_winui_bundle.ps1"),
      "-BundleRoot", $bundle
    )
    if (Test-Path -LiteralPath $zip -PathType Leaf) {
      $verifyArguments += @("-ZipPath", $zip)
    } else {
      throw "Full CI requires a native WinUI ZIP distribution; build with -CreateZip"
    }
    & powershell @verifyArguments
    if ($LASTEXITCODE -ne 0) { throw "installer payload verification failed" }
    powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "accept_native_winui_distribution.ps1") -ZipPath $zip
    if ($LASTEXITCODE -ne 0) { throw "installed distribution acceptance failed" }
    $checks.Add("installer_payload")
  } else {
    throw "Full CI requires a native WinUI ZIP distribution; run package_native_winui_bundle.ps1 -CreateZip first"
  }
}

[ordered]@{ ok = $true; profile = $CiProfile; checks = $checks.ToArray() } | ConvertTo-Json -Compress

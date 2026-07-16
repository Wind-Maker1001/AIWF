param(
  [string]$ZipPath = "",
  [string]$BundleRoot = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if ([string]::IsNullOrWhiteSpace($ZipPath) -eq [string]::IsNullOrWhiteSpace($BundleRoot)) {
  throw "provide exactly one of ZipPath or BundleRoot"
}

$tempBase = [System.IO.Path]::GetFullPath([System.IO.Path]::GetTempPath()).TrimEnd('\')
$testRoot = [System.IO.Path]::GetFullPath((Join-Path $tempBase ("aiwf-distribution-acceptance-" + [guid]::NewGuid().ToString("N"))))
if (-not $testRoot.StartsWith($tempBase + '\', [System.StringComparison]::OrdinalIgnoreCase)) {
  throw "distribution acceptance root must stay inside the system temporary directory"
}
$sourceRoot = Join-Path $testRoot "source"
$installRoot = Join-Path $testRoot "installed\AIWF_Native_WinUI_Bundle"
$isolatedLocalAppData = Join-Path $testRoot "profile\LocalAppData"
$isolatedAppData = Join-Path $testRoot "profile\AppData"
$previousLocalAppData = $env:LOCALAPPDATA
$previousAppData = $env:APPDATA

try {
  New-Item -ItemType Directory -Path $testRoot, $sourceRoot, $isolatedLocalAppData, $isolatedAppData -Force | Out-Null
  if ($ZipPath) {
    $resolvedZip = (Resolve-Path -LiteralPath $ZipPath).Path
    Expand-Archive -LiteralPath $resolvedZip -DestinationPath $sourceRoot -Force
  }
  else {
    $resolvedBundle = (Resolve-Path -LiteralPath $BundleRoot).Path
    Copy-Item (Join-Path $resolvedBundle "*") $sourceRoot -Recurse -Force
  }
  if (-not (Test-Path -LiteralPath (Join-Path $sourceRoot "manifest.json") -PathType Leaf)) {
    throw "isolated distribution source is incomplete: $sourceRoot"
  }

  $env:LOCALAPPDATA = $isolatedLocalAppData
  $env:APPDATA = $isolatedAppData
  powershell -NoProfile -ExecutionPolicy Bypass `
    -File (Join-Path $sourceRoot "Install_AIWF_Native_WinUI.ps1") `
    -BundleRoot $sourceRoot `
    -InstallRoot $installRoot `
    -NoStartMenuShortcut `
    -SkipUninstallRegistration
  if ($LASTEXITCODE -ne 0) { throw "isolated AIWF installation failed" }

  powershell -NoProfile -ExecutionPolicy Bypass `
    -File (Join-Path $PSScriptRoot "accept_native_winui_faults.ps1") `
    -ProductRoot $installRoot
  if ($LASTEXITCODE -ne 0) { throw "installed AIWF fault acceptance failed" }

  powershell -NoProfile -ExecutionPolicy Bypass `
    -File (Join-Path $installRoot "Verify_AIWF_Installed_Product.ps1") `
    -ProductRoot $installRoot
  if ($LASTEXITCODE -ne 0) { throw "installed AIWF business acceptance failed" }

  powershell -NoProfile -ExecutionPolicy Bypass `
    -File (Join-Path $installRoot "Uninstall_AIWF_Native_WinUI.ps1") `
    -InstallRoot $installRoot `
    -Quiet
  if ($LASTEXITCODE -ne 0 -or (Test-Path -LiteralPath $installRoot)) {
    throw "isolated AIWF uninstall did not remove the installed product"
  }

  $runtimeOwners = @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $_.LocalPort -in 18080,18081,18082 })
  if ($runtimeOwners.Count -ne 0) {
    throw "managed runtime listeners remained after isolated uninstall"
  }

  [ordered]@{
    ok = $true
    source_kind = if ($ZipPath) { "zip" } else { "bundle" }
    outside_development_repository = $true
    installer_hash_validation = "passed"
    installed_fault_acceptance = "passed"
    installed_business_acceptance = "passed"
    synchronous_uninstall = "passed"
    runtime_processes_after_uninstall = 0
  } | ConvertTo-Json -Compress
}
finally {
  $env:LOCALAPPDATA = $previousLocalAppData
  $env:APPDATA = $previousAppData
  foreach ($desktopProcess in @(Get-CimInstance Win32_Process -Filter "Name='WinUI3Bootstrap.exe'" -ErrorAction SilentlyContinue |
    Where-Object { ([string]$_.ExecutablePath).StartsWith($testRoot + '\\', [System.StringComparison]::OrdinalIgnoreCase) })) {
    Stop-Process -Id $desktopProcess.ProcessId -Force -ErrorAction SilentlyContinue
  }
  foreach ($owner in @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $_.LocalPort -in 18080,18081,18082 } |
    Select-Object -ExpandProperty OwningProcess -Unique)) {
    Stop-Process -Id $owner -Force -ErrorAction SilentlyContinue
  }
  if (Test-Path -LiteralPath $testRoot) {
    Remove-Item -LiteralPath $testRoot -Recurse -Force -ErrorAction SilentlyContinue
  }
}

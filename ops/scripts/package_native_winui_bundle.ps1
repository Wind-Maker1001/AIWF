param(
  [Parameter(Mandatory = $true)][string]$Version,
  [string]$Root = "",
  [ValidateSet("Debug", "Release")]
  [string]$Configuration = "Release",
  [string]$ReleaseChannel = "stable",
  [string]$OutDir = "",
  [string]$PublishedDir = "",
  [string]$RuntimeDir = "",
  [switch]$SkipPublish,
  [switch]$SkipRuntimeBuild,
  [switch]$SkipVerification,
  [switch]$SkipLaunchAcceptance,
  [switch]$CreateZip,
  [switch]$CleanOldReleases
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Info($m){ Write-Host "[INFO] $m" -ForegroundColor Cyan }
function Ok($m){ Write-Host "[ OK ] $m" -ForegroundColor Green }
function Extract-LastPathLine([object]$Output) {
  $matches = ([string]::Join("`n", @($Output))) -split "`r?`n" | Where-Object { $_ -match '^[A-Za-z]:\\' }
  return [string]($matches | Select-Object -Last 1)
}
function Copy-IfPresent([string]$Source, [string]$Destination) {
  if (Test-Path -LiteralPath $Source) {
    New-Item -ItemType Directory -Path (Split-Path -Parent $Destination) -Force | Out-Null
    Copy-Item -LiteralPath $Source -Destination $Destination -Force
  }
}

if (-not $Root) { $Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot) }
$verifyProduct = Join-Path $PSScriptRoot "verify_product_runtime.ps1"
$verifyBundle = Join-Path $PSScriptRoot "verify_native_winui_bundle.ps1"
$acceptDistribution = Join-Path $PSScriptRoot "accept_native_winui_distribution.ps1"
$publishScript = Join-Path $PSScriptRoot "publish_native_winui.ps1"
$prepareRuntime = Join-Path $PSScriptRoot "prepare_native_runtime.ps1"

if (-not $SkipVerification) {
  Info "verifying contract generation, compile completeness, and data migration"
  powershell -ExecutionPolicy Bypass -File $verifyProduct -Root $Root
  if ($LASTEXITCODE -ne 0) { throw "product verification failed" }
}

if (-not $OutDir) { $OutDir = Join-Path $Root ("release\\native_winui_bundle_{0}" -f $Version) }
if (-not $PublishedDir) {
  if ($SkipPublish) { throw "PublishedDir is required when SkipPublish is set" }
  $publishOutput = powershell -ExecutionPolicy Bypass -File $publishScript -Root $Root -Configuration $Configuration -Version $Version
  if ($LASTEXITCODE -ne 0) { throw "native WinUI publish failed" }
  $PublishedDir = (Extract-LastPathLine $publishOutput).Trim()
}
if (-not (Test-Path (Join-Path $PublishedDir "WinUI3Bootstrap.exe"))) {
  throw "published WinUI entry not found: $PublishedDir"
}

if (-not $RuntimeDir) {
  $stage = Join-Path $OutDir ".runtime_stage"
  $runtimeOutput = powershell -ExecutionPolicy Bypass -File $prepareRuntime -Root $Root -Version $Version -OutDir $stage $(if ($SkipRuntimeBuild) { "-SkipBuild" })
  if ($LASTEXITCODE -ne 0) { throw "managed runtime preparation failed" }
  $RuntimeDir = (Extract-LastPathLine $runtimeOutput).Trim()
}
if (-not (Test-Path (Join-Path $RuntimeDir "runtime-manifest.json"))) {
  throw "runtime manifest not found: $RuntimeDir"
}

if ($CleanOldReleases) {
  $releaseRoot = Join-Path $Root "release"
  Get-ChildItem -Path $releaseRoot -Directory -Filter "native_winui_bundle_*" -ErrorAction SilentlyContinue |
    Where-Object { $_.FullName -ne $OutDir } |
    ForEach-Object { Remove-Item -LiteralPath $_.FullName -Recurse -Force }
}

$bundleRoot = Join-Path $OutDir "AIWF_Native_WinUI_Bundle"
if (Test-Path $bundleRoot) { Remove-Item -LiteralPath $bundleRoot -Recurse -Force }
$appRoot = Join-Path $bundleRoot "app"
$runtimeRoot = Join-Path $bundleRoot "runtime"
New-Item -ItemType Directory -Path $appRoot, $runtimeRoot, (Join-Path $bundleRoot "docs"), (Join-Path $bundleRoot "contracts") -Force | Out-Null

Info "assembling the single desktop product"
Copy-Item (Join-Path $PublishedDir "*") $appRoot -Recurse -Force
Copy-Item (Join-Path $RuntimeDir "*") $runtimeRoot -Recurse -Force
foreach ($directory in @("rules", "templates")) {
  $source = Join-Path $Root $directory
  if (Test-Path $source) { Copy-Item $source (Join-Path $bundleRoot $directory) -Recurse -Force }
}
$contractsSource = Join-Path $Root "contracts"
if (-not (Test-Path -LiteralPath $contractsSource)) { throw "product contracts directory missing: $contractsSource" }
Copy-Item (Join-Path $contractsSource "*") (Join-Path $bundleRoot "contracts") -Recurse -Force
foreach ($relative in @(
  "docs\\quickstart_native_winui.md",
  "docs\\native_runtime_delivery.md",
  "apps\\dify-native-winui\\README.md"
)) {
  $source = Join-Path $Root $relative
  $target = Join-Path $bundleRoot $relative
  Copy-IfPresent $source $target
}
Copy-Item (Join-Path $PSScriptRoot "install_native_winui_bundle.ps1") (Join-Path $bundleRoot "Install_AIWF_Native_WinUI.ps1") -Force
Copy-Item (Join-Path $PSScriptRoot "uninstall_native_winui_bundle.ps1") (Join-Path $bundleRoot "Uninstall_AIWF_Native_WinUI.ps1") -Force
Copy-Item (Join-Path $PSScriptRoot "accept_native_winui_install.ps1") (Join-Path $bundleRoot "Verify_AIWF_Installed_Product.ps1") -Force
@("@echo off", "powershell -ExecutionPolicy Bypass -File `"%~dp0Install_AIWF_Native_WinUI.ps1`" %*") |
  Set-Content (Join-Path $bundleRoot "Install_AIWF_Native_WinUI.cmd") -Encoding ASCII

$runtimeManifest = Get-Content (Join-Path $runtimeRoot "runtime-manifest.json") -Raw -Encoding UTF8 | ConvertFrom-Json
$manifest = [ordered]@{
  product = "AIWF"
  version = $Version
  contract_version = "workflow.v1"
  release_channel = $ReleaseChannel
  generated_at = (Get-Date).ToString("O")
  entry = "app/WinUI3Bootstrap.exe"
  runtime_manifest = "runtime/runtime-manifest.json"
  runtime_release_version = [string]$runtimeManifest.release_version
  data_directory = "%LOCALAPPDATA%/AIWF/NativeWinUI/data"
  first_start_migration = "embedded"
  user_entry_count = 1
  installer = "Install_AIWF_Native_WinUI.ps1"
}
($manifest | ConvertTo-Json -Depth 6) | Set-Content (Join-Path $bundleRoot "manifest.json") -Encoding UTF8
@{
  product = "AIWF"
  version = $Version
  entry = "app/WinUI3Bootstrap.exe"
  runtime_manifest = "runtime/runtime-manifest.json"
} | ConvertTo-Json | Set-Content (Join-Path $bundleRoot "install_manifest.json") -Encoding UTF8

@(
  "AIWF WinUI desktop bundle",
  "",
  "Install_AIWF_Native_WinUI.cmd installs the single user-facing product.",
  "The embedded runtime is managed by the application; do not start sidecars manually."
) | Set-Content (Join-Path $bundleRoot "README.txt") -Encoding UTF8

$bundleHashList = [System.IO.Path]::GetFullPath((Join-Path $bundleRoot "SHA256SUMS.txt"))
$hashes = Get-ChildItem -Path $bundleRoot -Recurse -File |
  Where-Object { [System.IO.Path]::GetFullPath($_.FullName) -ne $bundleHashList } |
  Sort-Object FullName |
  ForEach-Object {
    $relative = $_.FullName.Substring($bundleRoot.Length).TrimStart('\\')
    "{0}  {1}" -f (Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256 -ErrorAction Stop).Hash, $relative
  }
$hashes | Set-Content (Join-Path $bundleRoot "SHA256SUMS.txt") -Encoding ASCII

if (-not $SkipVerification) {
  Info "verifying the complete installer payload"
  powershell -ExecutionPolicy Bypass -File $verifyBundle -BundleRoot $bundleRoot
  if ($LASTEXITCODE -ne 0) { throw "bundle verification failed" }
}
$zip = $null
if ($CreateZip) {
  $zip = Join-Path $OutDir "AIWF_Native_WinUI_Bundle.zip"
  if (Test-Path $zip) { Remove-Item -LiteralPath $zip -Force }
  Compress-Archive -Path (Join-Path $bundleRoot "*") -DestinationPath $zip
  Ok "bundle zip created: $zip"
}
if (-not $SkipVerification -and -not $SkipLaunchAcceptance) {
  Info "installing and accepting the desktop distribution outside the development repository"
  if ($zip) {
    powershell -ExecutionPolicy Bypass -File $acceptDistribution -ZipPath $zip
  } else {
    powershell -ExecutionPolicy Bypass -File $acceptDistribution -BundleRoot $bundleRoot
  }
  if ($LASTEXITCODE -ne 0) { throw "installed product distribution acceptance failed" }
}

Ok "single WinUI desktop bundle ready: $bundleRoot"
Write-Output $bundleRoot

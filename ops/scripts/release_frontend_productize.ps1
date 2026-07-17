param(
  [Parameter(Mandatory = $true)][string]$Version,
  [ValidateSet("Debug", "Release")][string]$Configuration = "Release",
  [ValidateSet("candidate", "stable")]
  [string]$Channel = "stable",
  [switch]$CreateZip,
  [switch]$SkipVerification
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$package = Join-Path $PSScriptRoot "package_native_winui_bundle.ps1"

Write-Host "[INFO] releasing the single AIWF WinUI desktop product" -ForegroundColor Cyan
& $package -Root $root -Version $Version -Configuration $Configuration -ReleaseChannel $Channel -CreateZip:$CreateZip -SkipVerification:$SkipVerification
if ($LASTEXITCODE -ne 0) { throw "WinUI product release failed" }

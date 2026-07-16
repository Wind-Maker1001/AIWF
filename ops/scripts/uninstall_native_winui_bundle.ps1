param(
  [string]$InstallRoot = "",
  [switch]$RemoveDesktopShortcut,
  [switch]$Quiet
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Info($m){ if (-not $Quiet) { Write-Host "[INFO] $m" -ForegroundColor Cyan } }
function Ok($m){ if (-not $Quiet) { Write-Host "[ OK ] $m" -ForegroundColor Green } }

function Remove-ShortcutIfOwned([string]$ShortcutPath, [string]$InstallRoot) {
  if (-not (Test-Path $ShortcutPath)) { return }
  try {
    $shell = New-Object -ComObject WScript.Shell
    $shortcut = $shell.CreateShortcut($ShortcutPath)
    $target = [string]$shortcut.TargetPath
    if ($target.StartsWith($InstallRoot, [System.StringComparison]::OrdinalIgnoreCase)) {
      Remove-Item $ShortcutPath -Force -ErrorAction SilentlyContinue
    }
  } catch {
    Remove-Item $ShortcutPath -Force -ErrorAction SilentlyContinue
  }
}

if (-not $InstallRoot) {
  $InstallRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
}

$InstallRoot = [System.IO.Path]::GetFullPath($InstallRoot).TrimEnd('\')
if (-not (Test-Path -LiteralPath $InstallRoot -PathType Container)) {
  throw "install root not found: $InstallRoot"
}
$installStatePath = Join-Path $InstallRoot "install_state.json"
$manifestPath = Join-Path $InstallRoot "manifest.json"
if (-not (Test-Path -LiteralPath $installStatePath -PathType Leaf) -or
    -not (Test-Path -LiteralPath $manifestPath -PathType Leaf)) {
  throw "refusing to remove a directory that is not an AIWF installation: $InstallRoot"
}
$installState = Get-Content -LiteralPath $installStatePath -Raw -Encoding UTF8 | ConvertFrom-Json
$manifest = Get-Content -LiteralPath $manifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
$recordedInstallRoot = [System.IO.Path]::GetFullPath([string]$installState.install_root).TrimEnd('\')
if (-not $recordedInstallRoot.Equals($InstallRoot, [System.StringComparison]::OrdinalIgnoreCase) -or
    -not ([string]$manifest.product).Equals("AIWF", [System.StringComparison]::Ordinal)) {
  throw "refusing to remove an installation whose ownership metadata does not match: $InstallRoot"
}

$startMenuLink = Join-Path (Join-Path $env:APPDATA "Microsoft\Windows\Start Menu\Programs\AIWF") "AIWF Native WinUI.lnk"
$desktopLink = Join-Path ([Environment]::GetFolderPath("Desktop")) "AIWF Native WinUI.lnk"

Remove-ShortcutIfOwned -ShortcutPath $startMenuLink -InstallRoot $InstallRoot
if ($RemoveDesktopShortcut) {
  Remove-ShortcutIfOwned -ShortcutPath $desktopLink -InstallRoot $InstallRoot
}

$uninstallKeyPath = "HKCU:\Software\Microsoft\Windows\CurrentVersion\Uninstall\AIWF.Native.WinUI"
if (Test-Path $uninstallKeyPath) {
  Remove-Item $uninstallKeyPath -Recurse -Force -ErrorAction SilentlyContinue
}

$currentLocation = [System.IO.Path]::GetFullPath((Get-Location).Path).TrimEnd('\')
if ($currentLocation.Equals($InstallRoot, [System.StringComparison]::OrdinalIgnoreCase) -or
    $currentLocation.StartsWith($InstallRoot + '\', [System.StringComparison]::OrdinalIgnoreCase)) {
  Set-Location ([System.IO.Path]::GetTempPath())
}
Remove-Item -LiteralPath $InstallRoot -Recurse -Force -ErrorAction Stop
Ok ("native winui uninstalled: " + $InstallRoot)

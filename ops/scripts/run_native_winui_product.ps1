param(
  [string]$Root = "",
  [ValidateSet("Debug", "Release")][string]$Configuration = "Debug",
  [switch]$SkipBuild,
  [switch]$SkipRuntimeBuild,
  [int]$AutoExitMs = 0,
  [string]$OutputDir = "",
  [string]$RuntimeDir = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Info($m){ Write-Host "[INFO] $m" -ForegroundColor Cyan }
function Ok($m){ Write-Host "[ OK ] $m" -ForegroundColor Green }
function Resolve-NativeWinUiExePath([string]$RepoRoot, [string]$BuildConfiguration) {
  @(
    (Join-Path $RepoRoot ("apps\dify-native-winui\src\WinUI3Bootstrap\bin\x64\" + $BuildConfiguration + "\net8.0-windows10.0.19041.0\win-x64\WinUI3Bootstrap.exe")),
    (Join-Path $RepoRoot ("apps\dify-native-winui\src\WinUI3Bootstrap\bin\" + $BuildConfiguration + "\net8.0-windows10.0.19041.0\win-x64\WinUI3Bootstrap.exe"))
  ) | Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
}

if (-not $Root) { $Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot) }
$Root = (Resolve-Path -LiteralPath $Root).Path
$projectPath = Join-Path $Root "apps\dify-native-winui\src\WinUI3Bootstrap\WinUI3Bootstrap.csproj"
if (-not (Test-Path -LiteralPath $projectPath -PathType Leaf)) {
  throw "native WinUI project not found: $projectPath"
}

if (-not $SkipBuild) {
  Info "building the WinUI desktop entry"
  dotnet build $projectPath -c $Configuration -p:Platform=x64
  if ($LASTEXITCODE -ne 0) { throw "native WinUI build failed" }
}
$exePath = Resolve-NativeWinUiExePath -RepoRoot $Root -BuildConfiguration $Configuration
if (-not $exePath) { throw "native WinUI executable not found after build" }

if (-not $RuntimeDir) {
  $runtimeStage = Join-Path $Root "release\native_winui_dev_runtime"
  $RuntimeDir = Join-Path $runtimeStage "runtime"
  if (-not $SkipRuntimeBuild) {
    Info "preparing the complete managed development runtime"
    & (Join-Path $PSScriptRoot "prepare_native_runtime.ps1") `
      -Root $Root `
      -Version "dev" `
      -OutDir $runtimeStage
    if ($LASTEXITCODE -ne 0) { throw "managed development runtime preparation failed" }
  }
}
$runtimeManifestPath = Join-Path $RuntimeDir "runtime-manifest.json"
if (-not (Test-Path -LiteralPath $runtimeManifestPath -PathType Leaf)) {
  throw "development runtime manifest not found: $runtimeManifestPath; omit -SkipRuntimeBuild to create it"
}

$occupied = @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue |
  Where-Object { $_.LocalPort -in 18080,18081,18082 })
if ($occupied.Count -gt 0) {
  $detail = $occupied | ForEach-Object { "$($_.LocalPort):$($_.OwningProcess)" }
  throw "managed runtime ports are already occupied; stop manually launched sidecars first: $($detail -join ',')"
}

$previousManifest = $env:AIWF_RUNTIME_MANIFEST
$previousManifestOverride = $env:AIWF_ALLOW_RUNTIME_MANIFEST_OVERRIDE
$previousPerf = $env:AIWF_NATIVE_PERF
$previousAutoExit = $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS
$previousPerfLog = $env:AIWF_NATIVE_PERF_LOG_PATH
$startupLogPath = $null
try {
  $env:AIWF_RUNTIME_MANIFEST = $runtimeManifestPath
  $env:AIWF_ALLOW_RUNTIME_MANIFEST_OVERRIDE = "1"
  if ($AutoExitMs -gt 0) {
    if (-not $OutputDir) {
      $OutputDir = Join-Path $Root ("ops\logs\run\native-winui\" + (Get-Date -Format "yyyyMMdd-HHmmss"))
    }
    New-Item -ItemType Directory -Path $OutputDir -Force | Out-Null
    $startupLogPath = Join-Path $OutputDir "startup.json"
    $env:AIWF_NATIVE_PERF = "1"
    $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS = [string]$AutoExitMs
    $env:AIWF_NATIVE_PERF_LOG_PATH = $startupLogPath
  }

  Info ("launching the single managed desktop product: " + $exePath)
  $process = Start-Process `
    -FilePath $exePath `
    -WorkingDirectory (Split-Path -Parent $exePath) `
    -PassThru
  Ok ("native WinUI launched, pid=" + $process.Id)
  if ($AutoExitMs -le 0) { return }

  $waitMs = [Math]::Max($AutoExitMs + 120000, 180000)
  if (-not $process.WaitForExit($waitMs)) {
    Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue
    throw "native WinUI did not exit within ${waitMs}ms"
  }
  $shutdownDeadline = (Get-Date).AddSeconds(30)
  do {
    $remaining = @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue |
      Where-Object { $_.LocalPort -in 18080,18081,18082 })
    if ($remaining.Count -eq 0) { break }
    Start-Sleep -Milliseconds 250
  } while ((Get-Date) -lt $shutdownDeadline)
  if ($remaining.Count -ne 0) { throw "managed runtime processes remained after the desktop closed" }
  Ok "desktop and complete managed runtime exited cleanly"
  if ($startupLogPath -and (Test-Path -LiteralPath $startupLogPath -PathType Leaf)) {
    Ok ("startup log captured: " + $startupLogPath)
  }
}
finally {
  $env:AIWF_RUNTIME_MANIFEST = $previousManifest
  $env:AIWF_ALLOW_RUNTIME_MANIFEST_OVERRIDE = $previousManifestOverride
  $env:AIWF_NATIVE_PERF = $previousPerf
  $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS = $previousAutoExit
  $env:AIWF_NATIVE_PERF_LOG_PATH = $previousPerfLog
}

param(
  [string]$Root = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if (-not $Root) {
  $Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
}

$project = Join-Path $Root "apps\dify-native-winui\src\WinUI3Bootstrap\WinUI3Bootstrap.csproj"
if (-not (Test-Path $project)) { throw "WinUI project not found: $project" }

# AIWF001 is a compiler error emitted by RuntimeBoundaryAnalyzer. Building the
# real desktop project is the proof; this script intentionally performs no
# source-text or topology-regex inspection.
dotnet build $project -p:Platform=x64 -p:AIWFPackagedRelease=true --verbosity minimal
if ($LASTEXITCODE -ne 0) { throw "WinUI runtime facade boundary compilation failed" }

[ordered]@{
  ok = $true
  project = $project
  compiler_rule = "AIWF001"
} | ConvertTo-Json -Compress

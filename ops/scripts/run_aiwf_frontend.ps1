param(
  [ValidateSet("Debug", "Release")][string]$Configuration = "Debug",
  [switch]$SkipBuild,
  [switch]$SkipRuntimeBuild,
  [int]$AutoExitMs = 0
)

$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
& (Join-Path $PSScriptRoot "run_native_winui_product.ps1") `
  -Root $root `
  -Configuration $Configuration `
  -SkipBuild:$SkipBuild `
  -SkipRuntimeBuild:$SkipRuntimeBuild `
  -AutoExitMs $AutoExitMs
exit $LASTEXITCODE

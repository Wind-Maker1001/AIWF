param([string]$Root = "")

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $Root) { $Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot) }

$cargoManifest = Join-Path $Root "apps\accel-rust\Cargo.toml"
$openApi = Join-Path $Root "contracts\rust\openapi.v2.yaml"
$operatorManifest = Join-Path $Root "contracts\rust\operators_manifest.v1.json"
$desktopPalette = Join-Path $Root "contracts\desktop\workflow_palette.v1.json"
$tempOpenApi = [System.IO.Path]::GetTempFileName()
$tempOperatorManifest = [System.IO.Path]::GetTempFileName()

try {
  cargo run --quiet --manifest-path $cargoManifest -- --export-openapi $tempOpenApi
  if ($LASTEXITCODE -ne 0) { throw "Rust server OpenAPI export failed" }
  cargo run --quiet --manifest-path $cargoManifest -- --export-operator-manifest $tempOperatorManifest
  if ($LASTEXITCODE -ne 0) { throw "Rust operator manifest export failed" }

  $openApiExpected = (Get-FileHash -LiteralPath $openApi -Algorithm SHA256).Hash
  $openApiActual = (Get-FileHash -LiteralPath $tempOpenApi -Algorithm SHA256).Hash
  if ($openApiExpected -ne $openApiActual) {
    throw "Rust server-generated OpenAPI is stale; run accel-rust --export-openapi"
  }

  $manifestExpected = (Get-FileHash -LiteralPath $operatorManifest -Algorithm SHA256).Hash
  $manifestActual = (Get-FileHash -LiteralPath $tempOperatorManifest -Algorithm SHA256).Hash
  if ($manifestExpected -ne $manifestActual) {
    throw "Rust server-generated operator manifest is stale; run accel-rust --export-operator-manifest"
  }

  $manifestJson = Get-Content -LiteralPath $operatorManifest -Raw -Encoding UTF8 | ConvertFrom-Json
  $paletteJson = Get-Content -LiteralPath $desktopPalette -Raw -Encoding UTF8 | ConvertFrom-Json
  if ([string]$paletteJson.schema_version -ne "desktop.workflow_palette.v1") {
    throw "desktop workflow palette schema_version is invalid"
  }
  $manifestProductTypes = @($manifestJson.operators |
    Where-Object { $_.published -eq $true -and $_.workflow_exposable -eq $true -and $_.desktop_exposable -eq $true -and $_.internal_only -eq $false } |
    ForEach-Object { [string]$_.operator } |
    Sort-Object -Unique)
  $paletteTypes = @($paletteJson.nodes | ForEach-Object { [string]$_.type } | Sort-Object -Unique)
  if (($manifestProductTypes -join ',') -ne ($paletteTypes -join ',')) {
    throw "desktop workflow palette must exactly match Rust published desktop operators; manifest=[$($manifestProductTypes -join ',')], palette=[$($paletteTypes -join ',')]"
  }
  $evidenceTypes = @($paletteJson.product_evidence.PSObject.Properties.Name | Sort-Object -Unique)
  if (($paletteTypes -join ',') -ne ($evidenceTypes -join ',')) {
    throw "desktop workflow product evidence must exactly match palette types; palette=[$($paletteTypes -join ',')], evidence=[$($evidenceTypes -join ',')]"
  }
  foreach ($type in $evidenceTypes) {
    $item = $paletteJson.product_evidence.$type
    if (-not [string]$item.product_scenario -or -not [string]$item.acceptance_case) {
      throw "desktop workflow product evidence is incomplete for operator: $type"
    }
  }
}
finally {
  Remove-Item -LiteralPath $tempOpenApi, $tempOperatorManifest -Force -ErrorAction SilentlyContinue
}

[ordered]@{
  ok = $true
  openapi = $openApi
  operator_manifest = $operatorManifest
  desktop_palette = $desktopPalette
} | ConvertTo-Json -Compress

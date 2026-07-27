param(
  [Parameter(Mandatory = $true)][string]$BundleRoot,
  [string]$ZipPath = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$BundleRoot = (Resolve-Path -LiteralPath $BundleRoot).Path
$manifestPath = Join-Path $BundleRoot "manifest.json"
$runtimeManifestPath = Join-Path $BundleRoot "runtime\runtime-manifest.json"
$hashPath = Join-Path $BundleRoot "SHA256SUMS.txt"
foreach ($required in @($manifestPath, $runtimeManifestPath, $hashPath, (Join-Path $BundleRoot "app\WinUI3Bootstrap.exe"), (Join-Path $BundleRoot "Install_AIWF_Native_WinUI.ps1"), (Join-Path $BundleRoot "Verify_AIWF_Installed_Product.ps1"))) {
  if (-not (Test-Path -LiteralPath $required)) { throw "installer payload missing: $required" }
}
$manifest = Get-Content $manifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
if ([int]$manifest.user_entry_count -ne 1 -or [string]$manifest.entry -ne "app/WinUI3Bootstrap.exe") {
  throw "bundle must expose exactly one WinUI user entry"
}
$sourceRevision = [string]$manifest.source_revision
if ($sourceRevision -notmatch '^[0-9a-f]{40}$') {
  throw "bundle source revision must be a full lowercase Git commit SHA"
}
if ($null -eq $manifest.PSObject.Properties["source_dirty"] -or $manifest.source_dirty -isnot [bool]) {
  throw "bundle source dirty state must be recorded as a boolean"
}
$releaseChannel = [string]$manifest.release_channel
if (@("candidate", "stable") -notcontains $releaseChannel) {
  throw "bundle release channel is invalid"
}
if ($releaseChannel -eq "stable" -and [bool]$manifest.source_dirty) {
  throw "stable bundle cannot be built from a dirty Git worktree"
}
$runtime = Get-Content $runtimeManifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
if ([string]::IsNullOrWhiteSpace([string]$runtime.release_version)) { throw "runtime release version missing" }
if ([string]::IsNullOrWhiteSpace([string]$runtime.contract_version)) { throw "runtime contract version missing" }
if ([string]$manifest.version -ne [string]$runtime.release_version -or [string]$manifest.runtime_release_version -ne [string]$runtime.release_version) {
  throw "bundle and runtime release versions must be identical"
}
if ([string]$manifest.contract_version -ne [string]$runtime.contract_version) {
  throw "bundle and runtime contract versions must be identical"
}
$expected = @("accel-rust", "glue-python", "base-java")
$actualOrder = @($runtime.components | ForEach-Object { [string]$_.id })
if (($actualOrder -join ',') -ne ($expected -join ',')) { throw "runtime component startup order is invalid" }
foreach ($id in $expected) {
  $component = @($runtime.components | Where-Object { [string]$_.id -eq $id }) | Select-Object -First 1
  if ($null -eq $component -or [string]$component.version -ne [string]$runtime.release_version) {
    throw "runtime component missing or version-mismatched: $id"
  }
  if (-not (Test-Path -LiteralPath (Join-Path $BundleRoot ("runtime\\" + [string]$component.executable)))) {
    throw "runtime component executable missing: $id"
  }
  $endpoint = $null
  if (-not [Uri]::TryCreate([string]$component.endpoint, [UriKind]::Absolute, [ref]$endpoint) -or
      $endpoint.Scheme -ne "http" -or $endpoint.Host -ne "127.0.0.1") {
    throw "runtime component endpoint must use loopback HTTP: $id"
  }
  $arguments = if ($null -eq $component.PSObject.Properties["arguments"]) {
    @()
  } else {
    @($component.arguments | ForEach-Object { [string]$_ })
  }
  switch ($id) {
    "accel-rust" {
      if ([string]$component.environment.AIWF_ACCEL_RUST_HOST -ne "127.0.0.1") {
        throw "accel-rust manifest must bind to loopback"
      }
    }
    "glue-python" {
      if (($arguments -join "`n") -notmatch "(?m)^--host`n127\.0\.0\.1$") {
        throw "glue-python manifest must bind to loopback"
      }
    }
    "base-java" {
      if ([string]$component.environment.AIWF_BASE_JAVA_HOST -ne "127.0.0.1" -or
          $arguments -notcontains "--server.address=127.0.0.1") {
        throw "base-java manifest must bind to loopback"
      }
    }
  }
}
$runtimeEnv = Get-Content (Join-Path $BundleRoot "runtime\runtime.env") -Raw -Encoding UTF8
if ($runtimeEnv -notmatch 'AIWF_DATA_DIR=' -or $runtimeEnv -match '__SET_LOCAL_SQL_PASSWORD__') {
  throw "runtime must use a self-contained local data directory without setup placeholders"
}
foreach ($requiredLoopbackSetting in @(
  "AIWF_BASE_JAVA_HOST=127.0.0.1",
  "AIWF_ACCEL_RUST_HOST=127.0.0.1"
)) {
  if ($runtimeEnv -notmatch "(?m)^$([Regex]::Escape($requiredLoopbackSetting))\s*$") {
    throw "runtime must explicitly bind private sidecars to loopback: $requiredLoopbackSetting"
  }
}
foreach ($line in Get-Content $hashPath -Encoding ASCII | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }) {
  if ($line -notmatch '^([A-Fa-f0-9]{64})  (.+)$') { throw "invalid checksum entry: $line" }
  $path = Join-Path $BundleRoot $matches[2]
  if (-not (Test-Path -LiteralPath $path)) { throw "checksum file missing: $($matches[2])" }
  if ((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash -ne $matches[1].ToUpperInvariant()) {
    throw "checksum mismatch: $($matches[2])"
  }
}
$checks = @("layout", "runtime", "data", "provenance", "hashes")
$resolvedZip = $null
if (-not [string]::IsNullOrWhiteSpace($ZipPath)) {
  $resolvedZip = (Resolve-Path -LiteralPath $ZipPath).Path
  $zipChecksumPath = "$resolvedZip.sha256"
  if (-not (Test-Path -LiteralPath $zipChecksumPath -PathType Leaf)) {
    throw "ZIP checksum sidecar missing: $zipChecksumPath"
  }
  $zipChecksumLines = @(Get-Content -LiteralPath $zipChecksumPath -Encoding ASCII | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
  if ($zipChecksumLines.Count -ne 1 -or $zipChecksumLines[0] -notmatch '^([A-Fa-f0-9]{64})  (.+)$') {
    throw "ZIP checksum sidecar must contain exactly one SHA-256 entry"
  }
  $expectedZipHash = $matches[1].ToUpperInvariant()
  $expectedZipName = $matches[2]
  if ($expectedZipName -ne (Split-Path -Leaf $resolvedZip)) {
    throw "ZIP checksum sidecar filename does not match the archive"
  }
  if ((Get-FileHash -LiteralPath $resolvedZip -Algorithm SHA256).Hash -ne $expectedZipHash) {
    throw "ZIP checksum mismatch: $resolvedZip"
  }
  $checks += "archive"
}
[ordered]@{ ok = $true; bundle = $BundleRoot; archive = $resolvedZip; release_version = [string]$runtime.release_version; source_revision = $sourceRevision; contract_version = [string]$runtime.contract_version; checks = $checks } | ConvertTo-Json -Compress

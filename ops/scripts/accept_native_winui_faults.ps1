param(
  [Parameter(Mandatory = $true)][string]$ProductRoot,
  [int]$ScenarioTimeoutSeconds = 45
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$ProductRoot = (Resolve-Path -LiteralPath $ProductRoot).Path
$runtimeRoot = Join-Path $ProductRoot "runtime"
$originalManifestPath = Join-Path $runtimeRoot "runtime-manifest.json"
$appPath = Join-Path $ProductRoot "app\WinUI3Bootstrap.exe"
foreach ($required in @($originalManifestPath, $appPath)) {
  if (-not (Test-Path -LiteralPath $required -PathType Leaf)) {
    throw "installed fault acceptance input missing: $required"
  }
}

function Get-RuntimeListeners {
  return @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $_.LocalPort -in 18080,18081,18082 })
}

function Wait-RuntimeStopped([int]$TimeoutSeconds) {
  $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
  do {
    $listeners = @(Get-RuntimeListeners)
    if ($listeners.Count -eq 0) { return }
    Start-Sleep -Milliseconds 100
  } while ((Get-Date) -lt $deadline)
  throw "managed runtime listeners remained after installed fault scenario"
}

$testRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("aiwf-installed-faults-" + [guid]::NewGuid().ToString("N"))
$previousLocalAppData = $env:LOCALAPPDATA
$previousManifest = $env:AIWF_RUNTIME_MANIFEST
$previousPerf = $env:AIWF_NATIVE_PERF
$previousAutoExit = $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS
$scenarioManifestPaths = [System.Collections.Generic.List[string]]::new()
$faultArtifactPaths = [System.Collections.Generic.List[string]]::new()
$scenarioResults = [ordered]@{}

try {
  New-Item -ItemType Directory -Path $testRoot -Force | Out-Null
  foreach ($scenario in @("component-launch-failure", "release-version-mismatch")) {
    if (@(Get-RuntimeListeners).Count -ne 0) {
      throw "installed fault acceptance requires unoccupied runtime ports"
    }

    $manifest = Get-Content -LiteralPath $originalManifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
    if ($scenario -eq "component-launch-failure") {
      $glue = @($manifest.components | Where-Object { [string]$_.id -eq "glue-python" })
      if ($glue.Count -ne 1) { throw "installed runtime manifest must contain one glue-python component" }
      $glue[0].executable = "glue\missing-for-startup-failure\python.exe"
    }
    else {
      $manifest.release_version = "fault-mismatch"
      foreach ($component in @($manifest.components)) {
        $component.version = "fault-mismatch"
      }
      $rust = @($manifest.components | Where-Object { [string]$_.id -eq "accel-rust" })
      if ($rust.Count -ne 1) { throw "installed runtime manifest must contain one accel-rust component" }
      $wrapperPath = Join-Path $runtimeRoot "accel\acceptance-version-mismatch-wrapper.ps1"
      $markerPath = Join-Path $runtimeRoot "accel\acceptance-version-mismatch.started"
      $faultArtifactPaths.Add($wrapperPath)
      $faultArtifactPaths.Add($markerPath)
      @(
        '$marker = Join-Path $PSScriptRoot "acceptance-version-mismatch.started"',
        '[System.IO.File]::WriteAllText($marker, "started")',
        '& (Join-Path $PSScriptRoot "accel-rust.exe")',
        'exit $LASTEXITCODE'
      ) | Set-Content -LiteralPath $wrapperPath -Encoding UTF8
      $rust[0].executable = Join-Path $PSHOME "powershell.exe"
      $rust[0] | Add-Member -MemberType NoteProperty -Name arguments -Value @(
        "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", $wrapperPath
      ) -Force
    }

    $scenarioManifestPath = Join-Path $runtimeRoot ("runtime-manifest.acceptance-" + $scenario + ".json")
    $scenarioManifestPaths.Add($scenarioManifestPath)
    $manifest | ConvertTo-Json -Depth 20 | Set-Content -LiteralPath $scenarioManifestPath -Encoding UTF8

    $scenarioDataRoot = Join-Path $testRoot $scenario
    New-Item -ItemType Directory -Path $scenarioDataRoot -Force | Out-Null
    $env:LOCALAPPDATA = $scenarioDataRoot
    $env:AIWF_RUNTIME_MANIFEST = $scenarioManifestPath
    $env:AIWF_NATIVE_PERF = "1"
    $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS = "12000"

    $app = Start-Process `
      -FilePath $appPath `
      -WorkingDirectory (Split-Path -Parent $appPath) `
      -WindowStyle Hidden `
      -PassThru
    $rustListenerObserved = $false
    $dependencyStartObservedAt = $null
    $failedClosedAfterDependencyStart = $false
    $deadline = (Get-Date).AddSeconds($ScenarioTimeoutSeconds)
    while (-not $app.HasExited -and (Get-Date) -lt $deadline) {
      $listeners = @(Get-RuntimeListeners)
      if (@($listeners | Where-Object { $_.LocalPort -eq 18082 }).Count -gt 0) {
        $rustListenerObserved = $true
      }
      if ($rustListenerObserved -or ($scenario -eq "release-version-mismatch" -and (Test-Path -LiteralPath $markerPath -PathType Leaf))) {
        if ($null -eq $dependencyStartObservedAt) { $dependencyStartObservedAt = Get-Date }
      }
      if ($null -ne $dependencyStartObservedAt `
          -and ((Get-Date) - $dependencyStartObservedAt).TotalSeconds -ge 2 `
          -and $listeners.Count -eq 0) {
        $failedClosedAfterDependencyStart = $true
        break
      }
      Start-Sleep -Milliseconds 25
      $app.Refresh()
    }
    if ($null -eq $dependencyStartObservedAt) {
      throw "installed fault scenario never reached the Rust dependency: $scenario"
    }
    if (-not $failedClosedAfterDependencyStart) {
      throw "installed fault scenario did not stop all dependencies: $scenario"
    }
    if (-not $app.HasExited) {
      [void]$app.CloseMainWindow()
      if (-not $app.WaitForExit(5000)) {
        Stop-Process -Id $app.Id -Force -ErrorAction SilentlyContinue
      }
    }
    Wait-RuntimeStopped -TimeoutSeconds 20
    $scenarioResults[$scenario] = "failed-closed-and-stopped"
  }

  [ordered]@{
    ok = $true
    component_launch_failure = $scenarioResults["component-launch-failure"]
    release_version_mismatch = $scenarioResults["release-version-mismatch"]
    runtime_processes_after_faults = 0
  } | ConvertTo-Json -Compress
}
finally {
  $env:LOCALAPPDATA = $previousLocalAppData
  $env:AIWF_RUNTIME_MANIFEST = $previousManifest
  $env:AIWF_NATIVE_PERF = $previousPerf
  $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS = $previousAutoExit
  foreach ($owner in @(Get-RuntimeListeners | Select-Object -ExpandProperty OwningProcess -Unique)) {
    Stop-Process -Id $owner -Force -ErrorAction SilentlyContinue
  }
  foreach ($path in $scenarioManifestPaths) {
    if (Test-Path -LiteralPath $path -PathType Leaf) {
      Remove-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
    }
  }
  foreach ($path in $faultArtifactPaths) {
    if (Test-Path -LiteralPath $path -PathType Leaf) {
      Remove-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
    }
  }
  if (Test-Path -LiteralPath $testRoot) {
    Remove-Item -LiteralPath $testRoot -Recurse -Force -ErrorAction SilentlyContinue
  }
}

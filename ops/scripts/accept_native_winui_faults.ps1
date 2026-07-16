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
$previousManifestOverride = $env:AIWF_ALLOW_RUNTIME_MANIFEST_OVERRIDE
$previousPerf = $env:AIWF_NATIVE_PERF
$previousAutoExit = $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS
$scenarioManifestPaths = [System.Collections.Generic.List[string]]::new()
$acceptanceRuntimePaths = [System.Collections.Generic.List[string]]::new()
$scenarioResults = [ordered]@{}
$app = $null

try {
  New-Item -ItemType Directory -Path $testRoot -Force | Out-Null
  foreach ($scenario in @("component-launch-failure", "release-version-mismatch")) {
    if (@(Get-RuntimeListeners).Count -ne 0) {
      throw "installed fault acceptance requires unoccupied runtime ports"
    }

    $scenarioDataRoot = Join-Path $testRoot $scenario
    New-Item -ItemType Directory -Path $scenarioDataRoot -Force | Out-Null
    $manifest = Get-Content -LiteralPath $originalManifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
    $rustStartMarker = $null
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
      # A durable marker avoids relying on observing the very short interval
      # between the real Rust listener opening and the supervisor rejecting its
      # release. The acceptance wrapper and the real executable both remain
      # inside the installed runtime boundary.
      $acceptanceRuntimeRoot = Join-Path $runtimeRoot "acceptance"
      New-Item -ItemType Directory -Path $acceptanceRuntimeRoot -Force | Out-Null
      $acceptanceRuntimePaths.Add($acceptanceRuntimeRoot)
      $acceptanceCmd = Join-Path $acceptanceRuntimeRoot "cmd.exe"
      Copy-Item -LiteralPath $env:ComSpec -Destination $acceptanceCmd -Force
      $rustStartMarker = Join-Path $scenarioDataRoot "rust-started.marker"
      $launchScript = Join-Path $acceptanceRuntimeRoot "launch-rust-mismatch.cmd"
      @(
        "@echo off",
        ('> "{0}" echo started' -f $rustStartMarker),
        "accel-rust.exe"
      ) | Set-Content -LiteralPath $launchScript -Encoding Ascii
      $rust[0].executable = "acceptance\cmd.exe"
      $rust[0].working_directory = "accel"
      $rust[0] | Add-Member -MemberType NoteProperty -Name arguments `
        -Value @("/d", "/c", "..\acceptance\launch-rust-mismatch.cmd") -Force
    }

    $scenarioManifestPath = Join-Path $runtimeRoot ("runtime-manifest.acceptance-" + $scenario + ".json")
    $scenarioManifestPaths.Add($scenarioManifestPath)
    $manifest | ConvertTo-Json -Depth 20 | Set-Content -LiteralPath $scenarioManifestPath -Encoding UTF8

    $env:LOCALAPPDATA = $scenarioDataRoot
    $env:AIWF_RUNTIME_MANIFEST = $scenarioManifestPath
    $env:AIWF_ALLOW_RUNTIME_MANIFEST_OVERRIDE = "1"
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
      if ($null -ne $rustStartMarker -and (Test-Path -LiteralPath $rustStartMarker -PathType Leaf)) {
        $rustListenerObserved = $true
      }
      if ($rustListenerObserved) {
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
  $env:AIWF_ALLOW_RUNTIME_MANIFEST_OVERRIDE = $previousManifestOverride
  $env:AIWF_NATIVE_PERF = $previousPerf
  $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS = $previousAutoExit
  if ($null -ne $app) {
    try {
      $app.Refresh()
      if (-not $app.HasExited) {
        [void]$app.CloseMainWindow()
        if (-not $app.WaitForExit(5000)) {
          Stop-Process -Id $app.Id -Force -ErrorAction SilentlyContinue
        }
      }
    } catch {
      Stop-Process -Id $app.Id -Force -ErrorAction SilentlyContinue
    }
  }
  foreach ($owner in @(Get-RuntimeListeners | Select-Object -ExpandProperty OwningProcess -Unique)) {
    Stop-Process -Id $owner -Force -ErrorAction SilentlyContinue
  }
  foreach ($path in $scenarioManifestPaths) {
    if (Test-Path -LiteralPath $path -PathType Leaf) {
      Remove-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
    }
  }
  foreach ($path in @($acceptanceRuntimePaths | Select-Object -Unique)) {
    if (Test-Path -LiteralPath $path -PathType Container) {
      Remove-Item -LiteralPath $path -Recurse -Force -ErrorAction SilentlyContinue
    }
  }
  if (Test-Path -LiteralPath $testRoot) {
    Remove-Item -LiteralPath $testRoot -Recurse -Force -ErrorAction SilentlyContinue
  }
}

param(
  [Parameter(Mandatory = $true)][string]$ProductRoot,
  [int]$StartupTimeoutSeconds = 240,
  [int]$ShutdownTimeoutSeconds = 30
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$ProductRoot = (Resolve-Path -LiteralPath $ProductRoot).Path

function Read-JsonPath([object]$Value, [string]$Path) {
  $current = $Value
  foreach ($segment in $Path.Split('.', [System.StringSplitOptions]::RemoveEmptyEntries)) {
    if ($null -eq $current) { return $null }
    $property = $current.PSObject.Properties[$segment]
    if ($null -eq $property) { return $null }
    $current = $property.Value
  }
  return $current
}

function Get-PortOwners([int[]]$Ports) {
  return @(Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue |
    Where-Object { $Ports -contains [int]$_.LocalPort } |
    Select-Object -ExpandProperty OwningProcess -Unique)
}

function Invoke-JsonRequest(
  [string]$Uri,
  [string]$Method,
  [object]$Payload = $null,
  [int]$TimeoutSeconds = 30
) {
  $arguments = @{
    Uri = $Uri
    Method = $Method
    TimeoutSec = $TimeoutSeconds
  }
  if ($null -ne $Payload) {
    $arguments.ContentType = "application/json"
    $arguments.Body = $Payload | ConvertTo-Json -Depth 40 -Compress
  }
  return Invoke-RestMethod @arguments
}

$manifestPath = Join-Path $ProductRoot "manifest.json"
$runtimeManifestPath = Join-Path $ProductRoot "runtime\runtime-manifest.json"
$appPath = Join-Path $ProductRoot "app\WinUI3Bootstrap.exe"
foreach ($required in @($manifestPath, $runtimeManifestPath, $appPath)) {
  if (-not (Test-Path -LiteralPath $required)) { throw "installed acceptance input missing: $required" }
}

$productManifest = Get-Content -LiteralPath $manifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
$runtimeManifest = Get-Content -LiteralPath $runtimeManifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
$components = @($runtimeManifest.components)
$ports = @($components | ForEach-Object { ([Uri][string]$_.endpoint).Port })
$preexistingOwners = @(Get-PortOwners $ports)
if ($preexistingOwners.Count -gt 0) {
  throw "installed acceptance requires no pre-started runtime; occupied ports=$($ports -join ',') pids=$($preexistingOwners -join ',')"
}

$acceptanceDataRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("aiwf-installed-acceptance-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $acceptanceDataRoot -Force | Out-Null
$previousLocalAppData = $env:LOCALAPPDATA
$previousManifest = $env:AIWF_RUNTIME_MANIFEST
$previousPerf = $env:AIWF_NATIVE_PERF
$previousAutoExit = $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS
$previousDebugErrors = $env:AIWF_DEBUG_ERRORS
$app = $null
$runtimePids = @()

try {
  $env:LOCALAPPDATA = $acceptanceDataRoot
  $env:AIWF_RUNTIME_MANIFEST = $runtimeManifestPath
  $env:AIWF_NATIVE_PERF = "1"
  $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS = [string](($StartupTimeoutSeconds + 30) * 1000)
  $env:AIWF_DEBUG_ERRORS = "1"
  $app = Start-Process -FilePath $appPath -WorkingDirectory (Split-Path -Parent $appPath) -WindowStyle Hidden -PassThru

  $deadline = (Get-Date).AddSeconds($StartupTimeoutSeconds)
  $ready = @{}
  $lastFailure = "desktop runtime did not report health"
  while ((Get-Date) -lt $deadline -and $ready.Count -lt $components.Count) {
    foreach ($component in $components) {
      $id = [string]$component.id
      if ($ready.ContainsKey($id)) { continue }
      try {
        $healthUri = ([string]$component.endpoint).TrimEnd('/') + [string]$component.health_path
        $health = Invoke-RestMethod -Uri $healthUri -Method Get -TimeoutSec 3
        $healthValue = Read-JsonPath $health ([string]$component.health_property)
        if (-not ([string]$healthValue -ieq [string]$component.health_value)) {
          $lastFailure = "$id health value mismatch"
          continue
        }
        $configuredReleasePath = [string](Read-JsonPath $component "release_property")
        $configuredContractPath = [string](Read-JsonPath $component "contract_property")
        $releasePath = if ($configuredReleasePath) { $configuredReleasePath } else { "release_version" }
        $contractPath = if ($configuredContractPath) { $configuredContractPath } else { "contract_version" }
        $actualRelease = [string](Read-JsonPath $health $releasePath)
        $actualContract = [string](Read-JsonPath $health $contractPath)
        if ($actualRelease -ne [string]$runtimeManifest.release_version) {
          throw "$id release mismatch: expected $($runtimeManifest.release_version), got $actualRelease"
        }
        if ($actualContract -ne [string]$runtimeManifest.contract_version) {
          throw "$id contract mismatch: expected $($runtimeManifest.contract_version), got $actualContract"
        }
        $ready[$id] = $true
      } catch {
        $lastFailure = $_.Exception.Message
      }
    }
    if ($ready.Count -lt $components.Count) { Start-Sleep -Milliseconds 500 }
  }
  if ($ready.Count -ne $components.Count) {
    throw "installed desktop failed to start its complete runtime: ready=$($ready.Keys -join ','); last=$lastFailure"
  }
  $runtimePids = @(Get-PortOwners $ports)

  $rustEndpoint = [string](($components | Where-Object { [string]$_.id -eq "accel-rust" } | Select-Object -First 1).endpoint)
  $glueEndpoint = [string](($components | Where-Object { [string]$_.id -eq "glue-python" } | Select-Object -First 1).endpoint)
  $javaEndpoint = [string](($components | Where-Object { [string]$_.id -eq "base-java" } | Select-Object -First 1).endpoint)
  if (-not $rustEndpoint -or -not $glueEndpoint -or -not $javaEndpoint) {
    throw "installed runtime manifest must contain accel-rust, glue-python, and base-java"
  }
  $rustEndpoint = $rustEndpoint.TrimEnd('/')
  $glueEndpoint = $glueEndpoint.TrimEnd('/')
  $javaEndpoint = $javaEndpoint.TrimEnd('/')

  $workflowJobRoot = Join-Path $acceptanceDataRoot "workflow-job"
  New-Item -ItemType Directory -Path $workflowJobRoot -Force | Out-Null
  $inputPath = Join-Path $workflowJobRoot "input.md"
  $expectedContent = "# Installed acceptance`n`n`n- value 42`n"
  [System.IO.File]::WriteAllText(
    $inputPath,
    "`r`n# Installed acceptance  `r`n`r`n`r`n`r`n- value 42  `r`n",
    [System.Text.UTF8Encoding]::new($false)
  )
  $workflowDefinition = [ordered]@{
    workflow_id = "installed_product_acceptance"
    version = "1.0.0"
    nodes = @(
      [ordered]@{ id = "n1"; type = "ingest_files"; config = @{} },
      [ordered]@{ id = "n2"; type = "clean_md"; config = @{} },
      [ordered]@{ id = "n3"; type = "compute_rust"; config = @{} },
      [ordered]@{ id = "n4"; type = "manual_review"; config = @{ review_key = "content_release" } },
      [ordered]@{ id = "n5"; type = "md_output"; config = @{} }
    )
    edges = @(
      @{ from = "n1"; to = "n2" },
      @{ from = "n2"; to = "n3" },
      @{ from = "n3"; to = "n4" },
      @{ from = "n4"; to = "n5" }
    )
  }
  $workflowParams = [ordered]@{
    input_files = @($inputPath)
    manual_review = @{
      content_release = @{
        approved = $true
        reviewer = "installed-acceptance"
        comment = "approved by black-box acceptance"
      }
    }
  }

  $validated = Invoke-JsonRequest `
    -Uri "$rustEndpoint/operators/workflow_contract_v1/validate" `
    -Method Post `
    -Payload @{ workflow_definition = $workflowDefinition; validation_scope = "run" }
  if (-not $validated.ok -or -not $validated.valid) {
    throw "installed Rust workflow validation rejected the product workflow"
  }
  $invalidWorkflow = [ordered]@{
    workflow_id = "installed_invalid"
    version = "1.0.0"
    nodes = @(@{ id = "bad"; type = "not_a_product_operator"; config = @{} })
    edges = @()
  }
  $invalid = Invoke-JsonRequest `
    -Uri "$rustEndpoint/operators/workflow_contract_v1/validate" `
    -Method Post `
    -Payload @{ workflow_definition = $invalidWorkflow; validation_scope = "run" }
  if (-not $invalid.ok -or $invalid.valid -or @($invalid.error_items).Count -eq 0) {
    throw "installed Rust workflow validation did not reject an unknown operator"
  }

  $draft = Invoke-JsonRequest `
    -Uri "$rustEndpoint/operators/workflow_draft_run_v1" `
    -Method Post `
    -TimeoutSeconds 60 `
    -Payload @{
      job_id = "installed-draft"
      run_id = "installed-draft"
      job_context = @{ job_root = $workflowJobRoot }
      params = $workflowParams
      workflow_definition = $workflowDefinition
    }
  if (-not $draft.ok -or [string]$draft.workflow_definition_source -ne "draft_inline") {
    throw "installed draft workflow execution failed"
  }
  $draftArtifactPath = [string]$draft.final_output.path
  if (-not (Test-Path -LiteralPath $draftArtifactPath -PathType Leaf)) {
    throw "installed draft workflow did not create its Markdown artifact"
  }
  if ([System.IO.File]::ReadAllText($draftArtifactPath) -cne $expectedContent) {
    throw "installed draft workflow artifact content mismatch"
  }
  if ([string]$draft.final_output.sha256 -notmatch '^[0-9a-f]{64}$') {
    throw "installed draft workflow artifact hash is invalid"
  }

  $versionId = "installed-product-v1"
  $savedVersion = Invoke-JsonRequest `
    -Uri "$glueEndpoint/governance/workflow-versions/$versionId" `
    -Method Put `
    -Payload @{ version = @{ workflow_name = "Installed product acceptance"; workflow_definition = $workflowDefinition } }
  if (-not $savedVersion.ok -or [string]$savedVersion.item.version_id -ne $versionId) {
    throw "installed governance workflow version write failed"
  }
  $readVersion = Invoke-JsonRequest `
    -Uri "$glueEndpoint/governance/workflow-versions/$versionId" `
    -Method Get
  if (-not $readVersion.ok -or [string]$readVersion.item.workflow_definition.workflow_id -ne "installed_product_acceptance") {
    throw "installed governance workflow version read failed"
  }
  $publishedAppId = "installed-product-app"
  $savedApp = Invoke-JsonRequest `
    -Uri "$glueEndpoint/governance/workflow-apps/$publishedAppId" `
    -Method Put `
    -Payload @{
      app = @{
        name = "Installed product acceptance"
        workflow_id = "installed_product_acceptance"
        published_version_id = $versionId
        params_schema = @{}
        template_policy = @{}
      }
    }
  if (-not $savedApp.ok -or [string]$savedApp.item.published_version_id -ne $versionId) {
    throw "installed governance published workflow write failed"
  }

  $job = Invoke-JsonRequest `
    -Uri "$javaEndpoint/api/v1/jobs/create?owner=installed-acceptance" `
    -Method Post `
    -Payload @{}
  $jobId = [string]$job.job_id
  if ($jobId -notmatch '^[0-9a-f]{32}$') {
    throw "installed Java lifecycle did not create a canonical job id"
  }
  $reference = Invoke-JsonRequest `
    -Uri "$javaEndpoint/api/v1/jobs/$jobId/run-reference" `
    -Method Post `
    -TimeoutSeconds 90 `
    -Payload @{
      published_version_id = $versionId
      actor = "installed-acceptance"
      ruleset_version = "v1"
      params = $workflowParams
    }
  if (-not $reference.ok -or [string]$reference.workflow_definition_source -ne "version_reference") {
    $diagnosticPath = Join-Path $ProductRoot "acceptance-debug.json"
    [System.IO.File]::WriteAllText(
      $diagnosticPath,
      ($reference | ConvertTo-Json -Depth 40),
      [System.Text.UTF8Encoding]::new($false)
    )
    throw "installed version-backed workflow execution failed; diagnostic=$diagnosticPath"
  }
  if ([string]$reference.published_version_id -ne $versionId) {
    throw "installed version-backed execution lost the publication reference"
  }
  if ([string]$reference.published_app_id -ne $publishedAppId) {
    throw "installed published execution was not resolved through its published object"
  }
  if (-not (Test-Path -LiteralPath ([string]$reference.final_output.path) -PathType Leaf)) {
    throw "installed version-backed workflow did not create its Markdown artifact"
  }
  $lifecycle = Invoke-JsonRequest -Uri "$javaEndpoint/api/v1/jobs/$jobId" -Method Get
  if ([string]$lifecycle.job_id -ne $jobId -or -not [string]$lifecycle.status) {
    throw "installed Java lifecycle query failed after version-backed execution"
  }

  $historyBeforeCrash = @(Invoke-JsonRequest -Uri "$javaEndpoint/api/v1/jobs/history?limit=100" -Method Get)
  $gluePidBeforeCrash = @(Get-PortOwners @(([Uri]$glueEndpoint).Port) | Select-Object -First 1)
  if ($gluePidBeforeCrash.Count -ne 1) {
    throw "installed acceptance could not identify the supervised Glue process"
  }
  Stop-Process -Id $gluePidBeforeCrash[0] -Force -ErrorAction Stop
  $gluePidAfterCrash = $null
  $crashRecoveryDeadline = (Get-Date).AddSeconds(90)
  while ((Get-Date) -lt $crashRecoveryDeadline) {
    $candidatePid = @(Get-PortOwners @(([Uri]$glueEndpoint).Port) | Select-Object -First 1)
    if ($candidatePid.Count -eq 1 -and $candidatePid[0] -ne $gluePidBeforeCrash[0]) {
      try {
        $recoveredHealth = Invoke-JsonRequest -Uri "$glueEndpoint/health" -Method Get -TimeoutSeconds 3
        if ($recoveredHealth.ok -and
            [string]$recoveredHealth.release_version -eq [string]$runtimeManifest.release_version -and
            [string]$recoveredHealth.contract_version -eq [string]$runtimeManifest.contract_version) {
          $gluePidAfterCrash = $candidatePid[0]
          break
        }
      } catch { }
    }
    Start-Sleep -Milliseconds 500
  }
  if ($null -eq $gluePidAfterCrash) {
    throw "installed supervisor did not recover Glue after a runtime crash"
  }
  $historyAfterCrash = @(Invoke-JsonRequest -Uri "$javaEndpoint/api/v1/jobs/history?limit=100" -Method Get)
  if ($historyAfterCrash.Count -ne $historyBeforeCrash.Count) {
    throw "installed supervisor replayed lifecycle work after the Glue crash"
  }
  $recoveredVersion = Invoke-JsonRequest `
    -Uri "$glueEndpoint/governance/workflow-versions/$versionId" `
    -Method Get
  if (-not $recoveredVersion.ok -or [string]$recoveredVersion.item.version_id -ne $versionId) {
    throw "installed Glue governance state was unavailable after crash recovery"
  }

  $app.Refresh()
  if (-not $app.HasExited) {
    if (-not $app.CloseMainWindow()) {
      throw "installed desktop did not accept a normal window close request"
    }
    if (-not $app.WaitForExit($ShutdownTimeoutSeconds * 1000)) {
      throw "installed desktop did not close within $ShutdownTimeoutSeconds seconds"
    }
  }

  $shutdownDeadline = (Get-Date).AddSeconds($ShutdownTimeoutSeconds)
  while ((Get-Date) -lt $shutdownDeadline -and @(Get-PortOwners $ports).Count -gt 0) {
    Start-Sleep -Milliseconds 250
  }
  $remainingOwners = @(Get-PortOwners $ports)
  if ($remainingOwners.Count -gt 0) {
    throw "desktop exited but managed runtime remained active: pids=$($remainingOwners -join ',')"
  }

  [ordered]@{
    ok = $true
    product_root = $ProductRoot
    release_version = [string]$productManifest.version
    contract_version = [string]$runtimeManifest.contract_version
    components = @($ready.Keys | Sort-Object)
    prestarted_services = 0
    workflow_validation = "valid-and-invalid"
    draft_execution = "import-clean-compute-review-output"
    version_reference_execution = "java-glue-rust"
    governance_persistence = "version-and-published-app-write-read"
    lifecycle_query = [string]$lifecycle.status
    sidecar_crash_recovery = "glue-restarted-without-request-replay"
    runtime_processes_after_close = 0
  } | ConvertTo-Json -Compress
}
finally {
  if ($null -ne $app) {
    try {
      $app.Refresh()
      if (-not $app.HasExited) { Stop-Process -Id $app.Id -Force -ErrorAction SilentlyContinue }
    } catch { }
  }
  foreach ($processId in $runtimePids) {
    Stop-Process -Id $processId -Force -ErrorAction SilentlyContinue
  }
  foreach ($processId in @(Get-PortOwners $ports)) {
    Stop-Process -Id $processId -Force -ErrorAction SilentlyContinue
  }
  $env:LOCALAPPDATA = $previousLocalAppData
  $env:AIWF_RUNTIME_MANIFEST = $previousManifest
  $env:AIWF_NATIVE_PERF = $previousPerf
  $env:AIWF_NATIVE_PERF_AUTO_EXIT_MS = $previousAutoExit
  $env:AIWF_DEBUG_ERRORS = $previousDebugErrors
  Remove-Item -LiteralPath $acceptanceDataRoot -Recurse -Force -ErrorAction SilentlyContinue
}

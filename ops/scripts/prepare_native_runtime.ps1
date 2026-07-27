param(
  [string]$Root = "",
  [Parameter(Mandatory = $true)]
  [string]$Version,
  [string]$OutDir = "",
  [switch]$SkipBuild,
  [string]$PythonExecutable = "",
  [string]$JavaHome = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Info($message) { Write-Host "[INFO] $message" -ForegroundColor Cyan }
function Ok($message) { Write-Host "[ OK ] $message" -ForegroundColor Green }
function Require-Command([string]$Name) {
  $command = Get-Command $Name -ErrorAction SilentlyContinue
  if (-not $command) { throw "$Name is required to assemble the native runtime" }
  return $command.Source
}
function Copy-Directory([string]$Source, [string]$Target) {
  New-Item -ItemType Directory -Path $Target -Force | Out-Null
  Copy-Item (Join-Path $Source "*") $Target -Recurse -Force
}

if (-not $Root) {
  $Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
}
$Root = (Resolve-Path $Root).Path
if (-not $OutDir) {
  $OutDir = Join-Path $Root ("release\native_runtime_{0}" -f $Version)
}

$rustRoot = Join-Path $Root "apps\accel-rust"
$glueRoot = Join-Path $Root "apps\glue-python"
$baseRoot = Join-Path $Root "apps\base-java"
$missingSourceDirs = @(@($rustRoot, $glueRoot, $baseRoot) | Where-Object { -not (Test-Path $_) })
if ($missingSourceDirs.Count -gt 0) {
  throw "AIWF runtime source directories are incomplete"
}

if (-not $JavaHome) {
  $javaCandidates = @(
    $env:JAVA_HOME,
    "D:\Environments\Java\Java21"
  )
  foreach ($searchRoot in @("C:\Program Files\Java", "C:\Program Files\Microsoft", "C:\Program Files\Eclipse Adoptium")) {
    if (Test-Path $searchRoot) {
      $javaCandidates += Get-ChildItem $searchRoot -Directory -ErrorAction SilentlyContinue | Select-Object -ExpandProperty FullName
    }
  }
  foreach ($candidate in @($javaCandidates | Where-Object { $_ } | Select-Object -Unique)) {
    $candidateJavac = Join-Path $candidate "bin\javac.exe"
    if (-not (Test-Path $candidateJavac)) { continue }
    $candidateVersion = (& $candidateJavac -version 2>&1 | Out-String).Trim()
    if ($candidateVersion -match "\b21(?:\.|\b)") {
      $JavaHome = $candidate
      break
    }
  }
  if (-not $JavaHome) {
    $javaExe = Require-Command "java"
    $JavaHome = Split-Path -Parent (Split-Path -Parent $javaExe)
  }
}
$javaExecutable = Join-Path $JavaHome "bin\java.exe"
$javacExecutable = Join-Path $JavaHome "bin\javac.exe"
if (-not (Test-Path $javaExecutable) -or -not (Test-Path $javacExecutable)) {
  throw "Java 21 JDK executables were not found under JavaHome: $JavaHome"
}
$previousErrorActionPreference = $ErrorActionPreference
try {
  $ErrorActionPreference = "Continue"
  $javacVersion = (& $javacExecutable -version 2>&1 | Out-String).Trim()
} finally {
  $ErrorActionPreference = $previousErrorActionPreference
}
if ($javacVersion -notmatch "\b21(?:\.|\b)") {
  throw "Native runtime packaging requires JDK 21; found $javacVersion at $JavaHome"
}
$env:JAVA_HOME = $JavaHome
$env:Path = (Join-Path $JavaHome "bin") + [System.IO.Path]::PathSeparator + $env:Path

if (Test-Path $OutDir) {
  Remove-Item $OutDir -Recurse -Force
}
$runtimeRoot = Join-Path $OutDir "runtime"
$rustOut = Join-Path $runtimeRoot "accel"
$glueOut = Join-Path $runtimeRoot "glue"
$baseOut = Join-Path $runtimeRoot "base"
New-Item -ItemType Directory -Path $rustOut, $glueOut, $baseOut -Force | Out-Null
$contractsRoot = Join-Path $Root "contracts"
if (-not (Test-Path -LiteralPath $contractsRoot -PathType Container)) {
  throw "product contracts directory not found: $contractsRoot"
}
Copy-Directory $contractsRoot (Join-Path $OutDir "contracts")

if (-not $SkipBuild) {
  Info "building accel-rust release binary"
  Push-Location $rustRoot
  try {
    cargo build --release
    if ($LASTEXITCODE -ne 0) { throw "cargo build --release failed" }
  } finally { Pop-Location }

  Info "building base-java executable jar"
  Push-Location $baseRoot
  try {
    mvn -DskipTests package
    if ($LASTEXITCODE -ne 0) { throw "mvn -DskipTests package failed" }
  } finally { Pop-Location }
}

$rustExe = Join-Path $rustRoot "target\release\accel-rust.exe"
if (-not (Test-Path $rustExe)) { throw "accel-rust binary not found: $rustExe" }
Copy-Item $rustExe (Join-Path $rustOut "accel-rust.exe") -Force

$baseJar = Get-ChildItem (Join-Path $baseRoot "target") -Filter "*.jar" -File |
  Where-Object { $_.Name -notmatch "^(original-|.*-sources|.*-javadoc)" } |
  Sort-Object Length -Descending |
  Select-Object -First 1
if (-not $baseJar) { throw "base-java executable jar not found under target" }
Copy-Item $baseJar.FullName (Join-Path $baseOut "aiwf-base.jar") -Force

if (-not $PythonExecutable) { $PythonExecutable = Require-Command "python" }

Info "creating embedded glue-python environment"
$gluePythonRoot = Join-Path $glueOut "python"
& $PythonExecutable -m venv $gluePythonRoot
$embeddedPython = Join-Path $gluePythonRoot "Scripts\python.exe"
& $embeddedPython -m pip install --no-cache-dir --disable-pip-version-check --no-input -r (Join-Path $glueRoot "requirements-lock.txt")
if ($LASTEXITCODE -ne 0) { throw "glue-python dependency installation failed" }
& $embeddedPython -m pip check
if ($LASTEXITCODE -ne 0) { throw "glue-python dependency graph is inconsistent" }

$glueAppOut = Join-Path $glueOut "app"
Copy-Directory $glueRoot $glueAppOut
Get-ChildItem $glueAppOut -Directory -Recurse -Force |
  Where-Object { $_.Name -in @(".venv", "__pycache__", ".pytest_cache") } |
  Sort-Object FullName -Descending |
  ForEach-Object { Remove-Item $_.FullName -Recurse -Force }
Get-ChildItem $glueAppOut -File -Recurse -Force -Filter "*.pyc" | Remove-Item -Force
Push-Location $glueAppOut
try {
  & $embeddedPython -c "from app import app; assert app is not None"
  if ($LASTEXITCODE -ne 0) { throw "embedded glue-python application import failed" }
} finally { Pop-Location }

Info "copying Java runtime"
Copy-Directory $JavaHome (Join-Path $baseOut "java")

$runtimeEnv = @(
  "# Generated release identity and local runtime configuration. Replaced on upgrade.",
  "# AIWF_DB_URL may override the bundled H2 lifecycle store when explicitly required.",
  "AIWF_DATA_DIR=%LOCALAPPDATA%\\AIWF\\NativeWinUI\\data",
  "AIWF_RELEASE_VERSION=$Version",
  "AIWF_CONTRACT_VERSION=workflow.v1",
  "AIWF_ROOT=%LOCALAPPDATA%\\AIWF\\NativeWinUI\\data",
  "AIWF_BUS=%LOCALAPPDATA%\\AIWF\\NativeWinUI\\data\\bus",
  "AIWF_LAKE=%LOCALAPPDATA%\\AIWF\\NativeWinUI\\data\\lake",
  "AIWF_BASE_URL=http://127.0.0.1:18080",
  "AIWF_GLUE_URL=http://127.0.0.1:18081",
  "AIWF_ACCEL_URL=http://127.0.0.1:18082",
  "AIWF_BASE_JAVA_PORT=18080",
  "AIWF_BASE_JAVA_HOST=127.0.0.1",
  "AIWF_GLUE_PY_PORT=18081",
  "AIWF_ACCEL_RUST_PORT=18082",
  "AIWF_ACCEL_RUST_HOST=127.0.0.1",
  "AIWF_ALLOW_EGRESS=false"
)
$runtimeEnv | Set-Content (Join-Path $runtimeRoot "runtime.env") -Encoding UTF8

$manifest = [ordered]@{
  schema_version = "aiwf.runtime-bundle.v1"
  release_version = $Version
  contract_version = "workflow.v1"
  environment_file = "runtime.env"
  components = @(
    [ordered]@{
      id = "accel-rust"; version = $Version; executable = "accel\\accel-rust.exe"; working_directory = "accel"
      endpoint = "http://127.0.0.1:18082"; health_path = "/health"; health_property = "ok"; health_value = "true"; startup_timeout_seconds = 60
      environment = [ordered]@{ AIWF_ACCEL_RUST_HOST = "127.0.0.1"; AIWF_ACCEL_RUST_PORT = "18082"; AIWF_PRODUCT_ROOT = "..\\.." }
    },
    [ordered]@{
      id = "glue-python"; version = $Version; executable = "glue\\python\\Scripts\\python.exe"; working_directory = "glue\\app"
      arguments = @("-m", "uvicorn", "app:app", "--host", "127.0.0.1", "--port", "18081")
      endpoint = "http://127.0.0.1:18081"; health_path = "/health"; health_property = "ok"; health_value = "true"; startup_timeout_seconds = 90
      environment = [ordered]@{ AIWF_GLUE_PY_PORT = "18081" }
    },
    [ordered]@{
      id = "base-java"; version = $Version; executable = "base\\java\\bin\\java.exe"; working_directory = "base"
      arguments = @("-jar", "aiwf-base.jar", "--server.address=127.0.0.1", "--server.port=18080")
      endpoint = "http://127.0.0.1:18080"; health_path = "/actuator/health"; health_property = "status"; health_value = "UP"; startup_timeout_seconds = 90
      release_property = "components.runtimeRelease.details.release_version"; contract_property = "components.runtimeRelease.details.contract_version"
      environment = [ordered]@{ AIWF_BASE_JAVA_HOST = "127.0.0.1"; AIWF_BASE_JAVA_PORT = "18080" }
    }
  )
}
($manifest | ConvertTo-Json -Depth 8) | Set-Content (Join-Path $runtimeRoot "runtime-manifest.json") -Encoding UTF8
Get-ChildItem $runtimeRoot -File -Recurse | Get-FileHash -Algorithm SHA256 |
  ForEach-Object { "{0}  {1}" -f $_.Hash.ToLowerInvariant(), $_.Path.Substring($runtimeRoot.Length).TrimStart('\\') } |
  Set-Content (Join-Path $runtimeRoot "SHA256SUMS.txt") -Encoding ASCII

Ok "native runtime ready: $runtimeRoot"
Write-Output $runtimeRoot

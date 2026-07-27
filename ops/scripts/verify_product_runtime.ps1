param(
  [string]$Root = "",
  [switch]$SkipWinUiTests
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $Root) { $Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot) }

function Resolve-Java21Home {
  $candidates = @($env:JAVA_HOME, "D:\Environments\Java\Java21")
  foreach ($searchRoot in @("C:\Program Files\Java", "C:\Program Files\Microsoft", "C:\Program Files\Eclipse Adoptium")) {
    if (Test-Path -LiteralPath $searchRoot -PathType Container) {
      $candidates += Get-ChildItem -LiteralPath $searchRoot -Directory -ErrorAction SilentlyContinue |
        Select-Object -ExpandProperty FullName
    }
  }

  foreach ($candidate in @($candidates | Where-Object { $_ } | Select-Object -Unique)) {
    $javac = Join-Path $candidate "bin\javac.exe"
    if (-not (Test-Path -LiteralPath $javac -PathType Leaf)) { continue }
    $previousErrorActionPreference = $ErrorActionPreference
    try {
      $ErrorActionPreference = "Continue"
      $version = (& $javac -version 2>&1 | Out-String).Trim()
    } finally {
      $ErrorActionPreference = $previousErrorActionPreference
    }
    if ($version -match "\b21(?:\.|\b)") {
      return $candidate
    }
  }
  throw "JDK 21 is required for base-java component tests"
}

# Category 1: generated HTTP/RPC contracts, compiled boundaries, and complete component tests.
powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "verify_generated_contracts.ps1")
if ($LASTEXITCODE -ne 0) { throw "OpenAPI/client contract verification failed" }
powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "check_winui_runtime_boundary.ps1") -Root $Root
if ($LASTEXITCODE -ne 0) { throw "WinUI facade boundary verification failed" }

Push-Location (Join-Path $Root "apps\glue-python")
try {
  & python -m pytest -q
  if ($LASTEXITCODE -ne 0) { throw "glue-python component tests failed" }
  & python -m bandit -q -ll -r . -x .\tests
  if ($LASTEXITCODE -ne 0) { throw "glue-python security scan failed" }
} finally {
  Pop-Location
}

Push-Location (Join-Path $Root "apps\accel-rust")
try {
  & cargo test --all-targets --locked
  if ($LASTEXITCODE -ne 0) { throw "accel-rust component tests failed" }
} finally {
  Pop-Location
}

$javaHome = Resolve-Java21Home
$previousJavaHome = $env:JAVA_HOME
$previousPath = $env:Path
try {
  $env:JAVA_HOME = $javaHome
  $env:Path = (Join-Path $javaHome "bin") + [System.IO.Path]::PathSeparator + $previousPath
  Push-Location (Join-Path $Root "apps\base-java")
  try {
    & mvn test
    if ($LASTEXITCODE -ne 0) { throw "base-java component tests failed" }
  } finally {
    Pop-Location
  }
} finally {
  if ($null -eq $previousJavaHome) {
    Remove-Item Env:JAVA_HOME -ErrorAction SilentlyContinue
  } else {
    $env:JAVA_HOME = $previousJavaHome
  }
  $env:Path = $previousPath
}

# Category 3: one-way Electron data migration, runtime-supervisor regression, and all desktop tests.
if (-not $SkipWinUiTests) {
  & dotnet test (Join-Path $Root "apps\dify-native-winui\tests\WinUI3Bootstrap.Tests\WinUI3Bootstrap.Tests.csproj")
  if ($LASTEXITCODE -ne 0) { throw "complete desktop component tests failed" }
}

[ordered]@{
  ok = $true
  checks = @("contract_generation_and_compile_boundary", "complete_component_tests", "migration_and_runtime_regression")
} | ConvertTo-Json -Compress

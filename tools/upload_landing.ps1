param(
    [Parameter(Mandatory=$true)][string]$Profile,
    [ValidateSet("baseline", "scale_test")][string]$Environment = "baseline",
    [string]$Catalog,
    [string]$LocalLanding = "data/phase1"
)

$ErrorActionPreference = "Stop"
$repoRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..")).Path
$localLandingPath = if ([System.IO.Path]::IsPathRooted($LocalLanding)) {
    $LocalLanding
} else {
    Join-Path $repoRoot $LocalLanding
}
$cli = Join-Path $PSScriptRoot "../.tools/databricks/databricks.exe"
if (-not (Test-Path -LiteralPath $cli)) { throw "Databricks CLI missing at $cli" }
if (-not (Test-Path -LiteralPath (Join-Path $localLandingPath "manifest.json"))) {
    throw "Local landing manifest missing: $localLandingPath"
}
$sourceRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "../src")).Path
$oldPythonPath = $env:PYTHONPATH
try {
    $env:PYTHONPATH = $sourceRoot
    $volume = & python -c "from factorypulse.environment import resolve_environment; print(resolve_environment('$Environment').landing_volume)"
    if ($LASTEXITCODE -ne 0) { throw "Could not resolve landing volume for $Environment" }
} finally {
    $env:PYTHONPATH = $oldPythonPath
}
if ($Catalog -and $Catalog -ne "workspace") {
    throw "Catalog '$Catalog' conflicts with the shared FactoryPulse environment configuration"
}
$remote = "dbfs:$volume"
& $cli fs mkdir "$remote/reference" --profile $Profile
if ($LASTEXITCODE -ne 0) { throw "Reference directory creation failed" }
& $cli fs cp $localLandingPath $remote --recursive --profile $Profile
if ($LASTEXITCODE -ne 0) { throw "Landing upload failed" }
& $cli fs cp (Join-Path $repoRoot "fixtures/machine_assignment_changes.csv") `
    "$remote/reference/machine_assignment_changes.csv" --profile $Profile
if ($LASTEXITCODE -ne 0) { throw "SCD2 fixture upload failed" }
Write-Output "Uploaded synthetic landing files to $remote. Bronze verifies each remote SHA-256 before ingestion."

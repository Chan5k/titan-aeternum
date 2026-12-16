param([switch]$SkipBuild)
$ErrorActionPreference='Stop'
$root=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
Push-Location -LiteralPath $root
try {
    python -B tools/configure.py
    if ($LASTEXITCODE -ne 0) {throw 'Could not initialize Phase V local credentials'}
    $env:TITAN_PHASE5_IMAGE='titan-phase5:aeternum'
    if (-not $SkipBuild) {
        docker build --tag titan-phase5:aeternum .
        if ($LASTEXITCODE -ne 0) {throw 'Phase V Docker build failed; baseline was not changed'}
    }
    docker compose -p titan-phase5 up -d
    if ($LASTEXITCODE -ne 0) {throw 'Phase V Compose startup failed; no baseline operations were requested'}
    Write-Output 'Phase V nodes start on 127.0.0.1:9591 through 9595.'
} finally {Pop-Location}

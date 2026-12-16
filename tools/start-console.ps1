$ErrorActionPreference='Stop'
$root=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
if (-not (Test-Path -LiteralPath (Join-Path $root 'compose.yaml'))) {throw 'TITAN workspace not found'}
$running=$false
try {
    $reply=Invoke-WebRequest -UseBasicParsing -Uri 'http://127.0.0.1:3094/' -TimeoutSec 2
    $running=($reply.StatusCode -eq 200 -and $reply.Content -match 'TITAN')
} catch {}
if ($running) { Write-Output 'TITAN console is already running at http://127.0.0.1:3094'; exit 0 }
$console=Join-Path $root 'console'
if (-not (Test-Path -LiteralPath (Join-Path $console 'out/index.html'))) {
    Push-Location -LiteralPath $console
    try {
        npm.cmd ci
        if ($LASTEXITCODE -ne 0) {throw 'Failed to install console dependencies'}
        npm.cmd run build
        if ($LASTEXITCODE -ne 0) {throw 'Console build failed'}
    } finally {Pop-Location}
}
$node=(Get-Command node.exe).Source
$run=Join-Path $root '.titan-local'
[void](New-Item -ItemType Directory -Force -Path $run)
$stale=Join-Path $run 'stop-console'
if (Test-Path -LiteralPath $stale) {Remove-Item -LiteralPath $stale}
$env:TITAN_CONSOLE_LOCAL_STOP='1'
$p=Start-Process -FilePath $node -ArgumentList @('--env-file-if-exists=../.env','server.mjs') -WorkingDirectory $console -WindowStyle Hidden -RedirectStandardOutput (Join-Path $run 'console.log') -RedirectStandardError (Join-Path $run 'console-error.log') -PassThru
$p.Id | Set-Content -LiteralPath (Join-Path $run 'console.pid')
Start-Sleep -Seconds 2
$reply=Invoke-WebRequest -UseBasicParsing -Uri 'http://127.0.0.1:3094/' -TimeoutSec 5
if ($reply.StatusCode -ne 200 -or $reply.Content -notmatch 'TITAN') {throw 'TITAN console did not respond'}
Write-Output 'TITAN console at http://127.0.0.1:3094'
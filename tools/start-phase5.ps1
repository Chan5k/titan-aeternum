$ErrorActionPreference='Stop'
$root=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
Push-Location -LiteralPath $root
try {
    python -B tools/configure.py
    if ($LASTEXITCODE -ne 0) {throw 'Could not initialize Phase V credentials'}
    $local=Join-Path $root '.titan-local'
    $binary=Join-Path $local 'titan-phase5-linux'
    if (-not (Test-Path -LiteralPath $binary -PathType Leaf)) {throw 'The verified Linux release is missing. See docs/PHASE-V.md.'}
    $integrity=Join-Path $local 'titan-phase5-linux.sha256'
    if (-not (Test-Path -LiteralPath $integrity -PathType Leaf)) {throw 'Missing binary hash'}
    $expected=(Get-Content -LiteralPath $integrity -Raw).Trim()
    if ((Get-FileHash -LiteralPath $binary -Algorithm SHA256).Hash -ne $expected) {throw 'Phase V release hash mismatch'}
    $wsl=(Get-Command wsl.exe).Source
    $ready=Join-Path $local 'wsl-ready.json'
    function Test-Phase5Node {
        $old=$ErrorActionPreference
        try {
            $ErrorActionPreference='Continue'
            python -B tools/titan_client.py status --node 1 *> $null
            return ($LASTEXITCODE -eq 0)
        } finally {$ErrorActionPreference=$old}
    }
    function Test-Phase5Release {
        if (-not (Test-Path -LiteralPath $ready -PathType Leaf)) {return $false}
        try {
            $state=Get-Content -LiteralPath $ready -Raw | ConvertFrom-Json
            return ($state.binary_sha256 -eq $expected) -and (Test-Phase5Node)
        } catch {return $false}
    }
    $existing=Test-Phase5Release
    if (-not $existing -and (Test-Path -LiteralPath $ready) -and (Test-Phase5Node)) {
        throw 'A different Phase V build is active. Run Stop TITAN.cmd first, then restart.'
    }
    if(-not ($existing -and (Test-Path -LiteralPath $ready))) {
        $linuxRoot=(& $wsl -d Ubuntu -- wslpath -a "$root").Trim()
        if ($LASTEXITCODE -ne 0 -or -not $linuxRoot.StartsWith('/mnt/')) {throw 'Could not resolve the isolated project in Ubuntu'}
        $arg='-d Ubuntu -- python3 -B "'+$linuxRoot+'/tools/phase5_wsl.py" --binary "'+$linuxRoot+'/.titan-local/titan-phase5-linux"'
        $p=Start-Process -FilePath $wsl -ArgumentList $arg -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $local 'wsl.log') -RedirectStandardError (Join-Path $local 'wsl-error.log')
        $until=(Get-Date).AddSeconds(35)
        do {
            if ($p.HasExited) {throw ('Phase V supervisor exited: '+(Get-Content -LiteralPath (Join-Path $local 'wsl-error.log') -Raw))}
            Start-Sleep -Milliseconds 400
            $isReady=Test-Phase5Release
        } until ($isReady -or (Get-Date) -gt $until)
        if (-not $isReady) {
            New-Item -ItemType File -Path (Join-Path $local 'stop-wsl') -Force | Out-Null
            throw 'Isolated nodes could not be reached from Windows. Check .titan-local/wsl-error.log.'
        }
    }
    & (Join-Path $PSScriptRoot 'start-console.ps1')
    if (-not $?) {throw 'Phase V console failed to start'}
    $quorum=Invoke-RestMethod -Uri 'http://127.0.0.1:3094/readyz' -TimeoutSec 6
    if(-not $quorum.ready) {throw 'Monolith started, but a database quorum read was not confirmed.'}
    Write-Output 'Phase V console confirmed a real quorum read.'
} finally {Pop-Location}

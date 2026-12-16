param(
  [ValidateSet('baseline','fixed','extra','replay')][string[]]$Tag = @('baseline','fixed')
)
$ErrorActionPreference = 'Stop'
& python -B (Join-Path $PSScriptRoot 'phase2_pg_verify.py') @Tag
if ($LASTEXITCODE -ne 0) { throw 'PostgreSQL differential evidence mismatch' }


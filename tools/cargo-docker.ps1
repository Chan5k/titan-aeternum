param([Parameter(ValueFromRemainingArguments=$true)][string[]]$CargoArgs)
$ErrorActionPreference='Stop'
$root=(Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
if (-not (Test-Path -LiteralPath (Join-Path $root 'Cargo.toml'))) { throw 'TITAN workspace not found' }
if (-not $CargoArgs) { $CargoArgs=@('test','--locked') }
docker run --rm --mount "type=bind,source=$root,target=/work" --mount "type=volume,source=titan-local-cargo-registry,target=/usr/local/cargo/registry" --mount "type=volume,source=titan-phase2-target,target=/target" -w /work -e CARGO_TARGET_DIR=/target rust:1-bookworm cargo @CargoArgs
exit $LASTEXITCODE
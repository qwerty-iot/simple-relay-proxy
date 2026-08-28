[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$repositoryRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repositoryRoot
try {
    go run ./tools/protogen
    if ($LASTEXITCODE -ne 0) {
        throw "protocol generation failed with exit code $LASTEXITCODE"
    }
} finally {
    Pop-Location
}

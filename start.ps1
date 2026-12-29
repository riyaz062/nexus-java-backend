$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
function Invoke-NexusCommand {
    param([string]$Executable, [string[]]$Arguments)
    & $Executable @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Failed to run $Executable" }
}
Invoke-NexusCommand docker @('info','--format','Docker {{.ServerVersion}}')
Invoke-NexusCommand .\gradlew.bat @('bootJar','--max-workers=3')
Invoke-NexusCommand npm.cmd @('--prefix','ui','ci','--no-audit')
Invoke-NexusCommand npm.cmd @('--prefix','ui','run','build')
Invoke-NexusCommand docker @('compose','up','-d','--wait','--wait-timeout','180','postgres','redis','kafka','prometheus','grafana','collector')
Invoke-NexusCommand docker @('compose','up','-d','--force-recreate','--no-deps','gateway','inventory','order','payment','notification','replay','ui')
Invoke-NexusCommand node @('tests/ready.mjs')

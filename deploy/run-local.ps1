param([switch]$Detached)
$ErrorActionPreference = 'Stop'
$projectRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$pythonPath = Join-Path $projectRoot '.venv\Scripts\python.exe'
$artifactRoot = Join-Path $projectRoot 'artifacts'
if (-not (Test-Path -LiteralPath $pythonPath -PathType Leaf)) {
    throw 'The project virtual environment is missing. Run uv sync --frozen first.'
}
New-Item -ItemType Directory -Path $artifactRoot -Force | Out-Null
$existing = @(Get-CimInstance Win32_Process | Where-Object {
    $_.ExecutablePath -eq $pythonPath -and $_.CommandLine -match '\-m\s+ridequeues\.service(?:\s|$)'
})
if ($existing.Count -gt 0) {
    Write-Output "RideQueues is already running (PID $($existing[0].ProcessId))."
    exit 0
}
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
foreach ($name in @('service.stdout.log', 'service.stderr.log')) {
    $logPath = Join-Path $artifactRoot $name
    if (Test-Path -LiteralPath $logPath) {
        Copy-Item -LiteralPath $logPath -Destination "$logPath.before-$stamp"
    }
}
$service = Start-Process -FilePath $pythonPath -ArgumentList @('-m', 'ridequeues.service') `
    -WorkingDirectory $projectRoot -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $artifactRoot 'service.stdout.log') `
    -RedirectStandardError (Join-Path $artifactRoot 'service.stderr.log') -PassThru
Set-Content -LiteralPath (Join-Path $artifactRoot 'service.pid') -Value $service.Id
Set-Content -LiteralPath (Join-Path $artifactRoot 'app.pid') -Value $service.Id
Write-Output "RideQueues started (PID $($service.Id)): http://localhost:8501"
if (-not $Detached) {
    $service.WaitForExit()
    exit $service.ExitCode
}

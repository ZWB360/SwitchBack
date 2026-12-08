$ErrorActionPreference = 'Stop'
$projectRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$pythonPath = Join-Path $projectRoot '.venv\Scripts\python.exe'
$artifactRoot = Join-Path $projectRoot 'artifacts'
$taskRecord = Join-Path $artifactRoot 'startup-task.json'
if (Test-Path -LiteralPath $taskRecord) {
    $startup = Get-Content -LiteralPath $taskRecord -Raw | ConvertFrom-Json
    $task = Get-ScheduledTask -TaskName $startup.task_name -ErrorAction SilentlyContinue
    $expectedLauncher = Join-Path $PSScriptRoot 'run-local.ps1'
    if ($task -and $startup.launcher -eq $expectedLauncher -and
        ($task.Actions.Arguments | Where-Object { $_ -like "*`"$expectedLauncher`"*" })) {
        # An intentional stop must not trigger the task's failure restart.
        Stop-ScheduledTask -TaskName $startup.task_name -ErrorAction SilentlyContinue
    }
}
$roots = [System.Collections.Generic.HashSet[int]]::new()
foreach ($name in @('service.pid', 'app.pid', 'collector.pid')) {
    $pidFile = Join-Path $artifactRoot $name
    if (Test-Path -LiteralPath $pidFile) {
        $recorded = 0
        if ([int]::TryParse((Get-Content -LiteralPath $pidFile -Raw).Trim(), [ref]$recorded)) {
            $null = $roots.Add($recorded)
        }
    }
}
foreach ($rootId in $roots) {
    $rootProcess = Get-CimInstance Win32_Process -Filter "ProcessId=$rootId"
    if (-not $rootProcess) { continue }
    if ($rootProcess.ExecutablePath -ne $pythonPath -or $rootProcess.CommandLine -notmatch '\-m\s+ridequeues\.(service|cli)(?:\s|$)') {
        Write-Warning "PID $rootId no longer identifies this project's service; left it running."
        continue
    }
    $allProcesses = Get-CimInstance Win32_Process
    $owned = [System.Collections.Generic.List[int]]::new()
    $owned.Add($rootId)
    for ($index = 0; $index -lt $owned.Count; $index++) {
        foreach ($child in @($allProcesses | Where-Object { $_.ParentProcessId -eq $owned[$index] })) {
            if (-not $owned.Contains([int]$child.ProcessId)) { $owned.Add([int]$child.ProcessId) }
        }
    }
    for ($index = $owned.Count - 1; $index -ge 0; $index--) {
        Stop-Process -Id $owned[$index] -Force -ErrorAction SilentlyContinue
    }
    Write-Output "Stopped verified RideQueues process tree $rootId."
}

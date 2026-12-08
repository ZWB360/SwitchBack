$ErrorActionPreference = 'Stop'
$projectRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$record = Join-Path $projectRoot 'artifacts\startup-task.json'
if (-not (Test-Path -LiteralPath $record)) { throw 'No installed RideQueues startup task is recorded.' }
$metadata = Get-Content -LiteralPath $record -Raw | ConvertFrom-Json
$expectedLauncher = Join-Path $PSScriptRoot 'run-local.ps1'
if ([IO.Path]::GetFullPath($metadata.launcher) -ne [IO.Path]::GetFullPath($expectedLauncher)) {
    throw 'The recorded startup task belongs to another project path.'
}
$task = Get-ScheduledTask -TaskName $metadata.task_name -ErrorAction SilentlyContinue
if ($task) {
    if (-not ($task.Actions.Arguments | Where-Object { $_.Contains($expectedLauncher) })) {
        throw 'The task action has changed; it was not removed.'
    }
    Unregister-ScheduledTask -TaskName $metadata.task_name -Confirm:$false
}
Remove-Item -LiteralPath $record
Write-Output 'RideQueues automatic startup removed. Existing application processes were left running.'

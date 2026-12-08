$ErrorActionPreference = 'Stop'
$projectRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$launcher = Join-Path $PSScriptRoot 'run-local.ps1'
$identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$digest = [Security.Cryptography.SHA256]::Create()
try {
    $suffix = ([BitConverter]::ToString($digest.ComputeHash([Text.Encoding]::UTF8.GetBytes($projectRoot)))).Replace('-', '').Substring(0, 8)
} finally { $digest.Dispose() }
$taskName = "RideQueues-$suffix"
$action = New-ScheduledTaskAction -Execute 'powershell.exe' `
    -Argument "-NoProfile -NonInteractive -WindowStyle Hidden -File `"$launcher`"" `
    -WorkingDirectory $projectRoot
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $identity
$principal = New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -RestartCount 5 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew
$existing = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
if ($existing -and $existing.Actions.Arguments -notcontains $action.Arguments) {
    throw "Task $taskName exists with a different action; it was not changed."
}
Register-ScheduledTask -TaskName $taskName -Action $action -Trigger $trigger `
    -Principal $principal -Settings $settings -Force `
    -Description 'RideQueues dashboard and enabled data workers. Starts after sign-in and restarts after failures.' | Out-Null
$artifactRoot = Join-Path $projectRoot 'artifacts'
New-Item -ItemType Directory -Path $artifactRoot -Force | Out-Null
@{ task_name = $taskName; launcher = $launcher; trigger = 'Current user logon' } | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $artifactRoot 'startup-task.json')
Write-Output "Installed $taskName. The app will start after this user signs in."

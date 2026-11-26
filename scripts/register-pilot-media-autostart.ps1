#requires -Version 7.2
[CmdletBinding(SupportsShouldProcess)]
param([switch]$DefinitionOnly)

$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$launcher = Join-Path $PSScriptRoot 'run-pilot-photo-worker.ps1'
$pwsh = (Get-Process -Id $PID).Path
$user = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$taskName = 'YapChat Media Worker'
foreach ($file in @(
    $launcher, (Join-Path $PSScriptRoot "PilotMediaProcessLifetime.cs"),
    "$root/.local/pilot-media-gateway-worker.exe",
    "$root/.local/pilot-media-gateway.dpapi", "$root/.local/pilot-storage-publishable-key"
)) {
    if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Required pilot worker file is missing: $file" }
}

$arguments = '-NoProfile -NonInteractive -WindowStyle Hidden -File "{0}" -Worker media -Unattended' -f $launcher
$action = New-ScheduledTaskAction -Execute $pwsh -Argument $arguments -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $user
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
# The Go process reconnects itself. Task Scheduler does not restart rejected credentials.
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$task = New-ScheduledTask -Action $action -Trigger $trigger -Principal $principal -Settings $settings
if ($DefinitionOnly) { return $task }
if ($PSCmdlet.ShouldProcess($taskName, 'Register media worker at sign-in')) {
    Register-ScheduledTask -TaskName $taskName -InputObject $task
}

#requires -Version 7.2
param(
    [Parameter(Mandatory)][ValidateSet('media','vision','recommendations')][string]$Worker,
    [Security.SecureString]$GatewayKey,
    [switch]$Unattended
)

$ErrorActionPreference = 'Stop'
if ($Unattended -and $Worker -ne 'media') { throw 'Unattended launch is supported only for media.' }
$root = Split-Path $PSScriptRoot -Parent
$local = Join-Path $root '.local'
$projectRef = 'xnvjuodcrujtpcvgjimg'

$info = [Diagnostics.ProcessStartInfo]::new()
$info.WorkingDirectory = $root
$info.UseShellExecute = $false
$info.Environment.Clear()
foreach ($name in @('Path','SystemRoot','SystemDrive','WINDIR','TEMP','TMP','USERPROFILE','APPDATA','LOCALAPPDATA','ProgramFiles','ProgramW6432','CUDA_PATH','ComSpec','PATHEXT')) {
    $value = [Environment]::GetEnvironmentVariable($name)
    if ($value) { $info.Environment[$name] = $value }
}
$pub = (Get-Content -LiteralPath (Join-Path $local 'pilot-storage-publishable-key') -Raw).Trim()
if ($pub -notmatch '^sb_publishable_[A-Za-z0-9_-]+$') { throw 'Expected a Supabase publishable key.' }
$info.Environment['SUPABASE_URL'] = "https://$projectRef.supabase.co"
if ($Worker -eq 'media') {
    $info.FileName = (Resolve-Path (Join-Path $local 'pilot-media-gateway-worker.exe')).Path
    $info.Environment['SUPABASE_PUBLISHABLE_KEY'] = $pub
    $keyVariable = 'MEDIA_STORAGE_GATEWAY_KEY'
} elseif ($Worker -eq 'vision') {
    $info.FileName = (Resolve-Path (Join-Path $local '.venv-vision-cuda/Scripts/python.exe')).Path
    foreach ($arg in @('-B','ml/vision_worker.py','--device','cuda')) { $info.ArgumentList.Add($arg) }
    $info.Environment['HF_HOME'] = (Join-Path $root '.cache/huggingface')
    $info.Environment['HF_HUB_OFFLINE'] = '1'
    $info.Environment['SUPABASE_ANON_KEY'] = $pub
    $keyVariable = 'VISION_STORAGE_GATEWAY_KEY'
} else {
    $model = 'http://127.0.0.1:8091'
    $health = Invoke-RestMethod -Uri "$model/healthz" -MaximumRedirection 0 -TimeoutSec 5
    if (!$health.embedding_model -or !$health.artifact_id) { throw 'The pinned loopback E5 service is not ready.' }
    $info.FileName = (Resolve-Path (Join-Path $local 'pilot-recommendation-gateway-worker.exe')).Path
    foreach ($arg in @('-concurrency','1')) { $info.ArgumentList.Add($arg) }
    $info.Environment['SUPABASE_PUBLISHABLE_KEY'] = $pub
    $info.Environment['MODEL_URL'] = $model
    $info.Environment['YAP_VISION_PILOT'] = '1'
    $keyVariable = 'RECOMMENDATION_GATEWAY_KEY'
}
function Invoke-PilotVisionWorker([Diagnostics.ProcessStartInfo]$StartInfo) {
    # Access violation and stack overflow from the native inference process.
    $restartableCodes = @(0xC0000005, 0xC00000FD)
    $restartDelays = @(5, 10, 20)

    for ($attempt = 0; ; $attempt++) {
        $process = [Diagnostics.Process]::Start($StartInfo)
        try {
            while (!$process.WaitForExit(500)) {}
            $exitCode = $process.ExitCode
        } finally {
            if (!$process.HasExited) { $process.Kill($true); $process.WaitForExit() }
            $process.Dispose()
        }

        if ($exitCode -notin $restartableCodes -or $attempt -ge $restartDelays.Count) {
            return $exitCode
        }
        $delay = $restartDelays[$attempt]
        Write-Warning "SigLIP2 exited with Windows status $exitCode. Restarting in $delay seconds."
        Start-Sleep -Seconds $delay
    }
}

$mediaLock = $null
$lifetime = $null
$ownsLock = $false
try {
    if ($Worker -eq 'media') {
        $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
        $identity = [Text.Encoding]::UTF8.GetBytes($sid + '|' + $info.FileName.ToUpperInvariant())
        $name = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData($identity))
        $mediaLock = [Threading.Mutex]::new($false, "Global\YapChat-Media-$name")
        try {
            $ownsLock = $mediaLock.WaitOne(0)
        } catch [Threading.AbandonedMutexException] {
            $ownsLock = $true
        }
        if (!$ownsLock) { exit 0 }
        # Also cover an instance started before the launcher gained the lock.
        $processName = [IO.Path]::GetFileNameWithoutExtension($info.FileName)
        $active = Get-Process -Name $processName -ErrorAction SilentlyContinue |
            Where-Object { $_.Path -eq $info.FileName }
        if ($active) { exit 0 }
    }
    $keyFile = Join-Path $local "pilot-$Worker-gateway.dpapi"
    if (!$GatewayKey -and (Test-Path -LiteralPath $keyFile)) {
        $GatewayKey = ConvertTo-SecureString ((Get-Content -LiteralPath $keyFile -Raw).Trim())
    }
    if (!$GatewayKey) {
        if ($Unattended) { throw 'Run setup under this Windows user to store the media key before enabling autostart.' }
        $GatewayKey = Read-Host "Gateway key for $Worker" -AsSecureString
    }
    $info.Environment[$keyVariable] = [Net.NetworkCredential]::new('', $GatewayKey).Password
    if ($Worker -eq 'vision') { exit (Invoke-PilotVisionWorker $info) }

    $info.RedirectStandardOutput = $Unattended.IsPresent
    $info.CreateNoWindow = $Unattended.IsPresent
    if ($Unattended) {
        if (!('PilotMediaProcessLifetime' -as [type])) {
            Add-Type -Path (Join-Path $PSScriptRoot 'PilotMediaProcessLifetime.cs')
        }
        $lifetime = [PilotMediaProcessLifetime]::new()
    }
    $child = [Diagnostics.Process]::Start($info)
    $log = $null
    try {
        if ($Unattended) {
            $lifetime.Attach($child)
            $path = Join-Path $local 'pilot-gateway-media-task.out'
            $log = [IO.StreamWriter]::new($path, $true)
            $log.AutoFlush = $true
            $pending = $child.StandardOutput.ReadLineAsync()
            while ($true) {
                if (!$pending.Wait(500)) { continue }
                $line = $pending.GetAwaiter().GetResult()
                if ($null -eq $line) { break }
                if ($log.BaseStream.Length -ge 1MB) {
                    $log.Dispose()
                    [IO.File]::Move($path, "$path.1", $true)
                    $log = [IO.StreamWriter]::new($path, $false)
                    $log.AutoFlush = $true
                }
                $log.WriteLine($line)
                $pending = $child.StandardOutput.ReadLineAsync()
            }
        }
        while (!$child.WaitForExit(500)) {}
        $code = $child.ExitCode
    } finally {
        if ($log) { $log.Dispose() }
        if (!$child.HasExited) { $child.Kill($true); $child.WaitForExit() }
        $child.Dispose()
    }

} finally {
    if ($lifetime) { $lifetime.Dispose() }
    if ($ownsLock) { $mediaLock.ReleaseMutex() }
    if ($mediaLock) { $mediaLock.Dispose() }
}
exit $code

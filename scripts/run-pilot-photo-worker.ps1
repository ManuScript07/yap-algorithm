#requires -Version 7.2
param(
    [Parameter(Mandatory)][ValidateSet('media','vision')][string]$Worker,
    [Security.SecureString]$GatewayKey
)

$ErrorActionPreference = 'Stop'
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
if ($pub -notmatch '^sb_publishable_[A-Za-z0-9_-]+$') { throw 'Expected a publishable Storage key.' }
$info.Environment['SUPABASE_URL'] = "https://$projectRef.supabase.co"
if ($Worker -eq 'media') {
    $info.FileName = (Resolve-Path (Join-Path $local 'pilot-media-gateway-worker.exe')).Path
    $info.Environment['SUPABASE_PUBLISHABLE_KEY'] = $pub
    $keyVariable = 'MEDIA_STORAGE_GATEWAY_KEY'
} else {
    $info.FileName = (Resolve-Path (Join-Path $local '.venv-vision-cuda/Scripts/python.exe')).Path
    foreach ($arg in @('-B','ml/vision_worker.py','--device','cuda')) { $info.ArgumentList.Add($arg) }
    $info.Environment['HF_HOME'] = (Join-Path $root '.cache/huggingface')
    $info.Environment['HF_HUB_OFFLINE'] = '1'
    $info.Environment['SUPABASE_ANON_KEY'] = $pub
    $keyVariable = 'VISION_STORAGE_GATEWAY_KEY'
}
$keyFile = Join-Path $local "pilot-$Worker-gateway.dpapi"
if (!$GatewayKey -and (Test-Path -LiteralPath $keyFile)) {
    $GatewayKey = ConvertTo-SecureString ((Get-Content -LiteralPath $keyFile -Raw).Trim())
}
if (!$GatewayKey) { $GatewayKey = Read-Host "Storage gateway key for $Worker" -AsSecureString }
$info.Environment[$keyVariable] = [Net.NetworkCredential]::new('', $GatewayKey).Password
$child = [Diagnostics.Process]::Start($info)
try {
    while (!$child.WaitForExit(500)) {}
    $code = $child.ExitCode
} finally {
    if (!$child.HasExited) { $child.Kill($true); $child.WaitForExit() }
    $child.Dispose()
}
exit $code

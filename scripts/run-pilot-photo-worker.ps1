#requires -Version 7.2
param(
    [Parameter(Mandatory)][ValidateSet('media','vision')][string]$Worker,
    [Security.SecureString]$GatewayKey
)

$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$local = Join-Path $root '.local'
$projectRef = 'xnvjuodcrujtpcvgjimg'
if ($Worker -eq 'media') {
    $connectionsPath = Join-Path $local 'pilot-photo-connections.dpapi'
    if (!(Test-Path -LiteralPath $connectionsPath)) { throw 'Configure the pilot database logins first.' }
    $connections = ConvertTo-SecureString ((Get-Content -Raw -LiteralPath $connectionsPath).Trim())
    $dsn = ([Net.NetworkCredential]::new('', $connections).Password | ConvertFrom-Json -AsHashtable)[$Worker]
    $db = [uri]$dsn
    $expectedUser = "yap_pilot_${Worker}_pc.$projectRef"
    $query = [Web.HttpUtility]::ParseQueryString($db.Query)
    $expectedCa = Join-Path $local 'supabase-pilot-ca.crt'
    if (@($query.AllKeys | Where-Object { $_ -notin @('sslmode','sslrootcert','connect_timeout') }).Count -gt 0 -or
        !$query['sslrootcert'] -or [IO.Path]::GetFullPath($query['sslrootcert']) -ne [IO.Path]::GetFullPath($expectedCa)) {
        throw 'Unexpected database connection options.'
    }
    if ($db.Scheme -ne 'postgresql' -or $db.Host -ne 'aws-0-eu-central-1.pooler.supabase.com' -or
        $db.Port -ne 5432 -or $db.AbsolutePath -ne '/postgres' -or $db.UserInfo.Split(':')[0] -cne $expectedUser -or
        $query['sslmode'] -cne 'verify-full' -or !(Test-Path -LiteralPath $query['sslrootcert'] -PathType Leaf)) {
        throw 'Unexpected pilot database target or TLS settings.'
    }
}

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
    $info.Environment['MEDIA_DATABASE_URL'] = $dsn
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

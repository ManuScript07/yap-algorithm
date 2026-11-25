#requires -Version 7.2
[CmdletBinding(SupportsShouldProcess, ConfirmImpact='High')]
param([string]$AppRoot = 'D:/StudioProjects/Yap_chat')

$ErrorActionPreference = 'Stop'
$project = 'xnvjuodcrujtpcvgjimg'
$cli = Join-Path $AppRoot 'node_modules/.bin/supabase.cmd'
$linked = (Get-Content -Raw -LiteralPath (Join-Path $AppRoot 'supabase/.temp/project-ref')).Trim()
if ($linked -cne $project -or !(Test-Path -LiteralPath $cli -PathType Leaf)) { throw 'Check the linked YapChat checkout and its Supabase CLI.' }
$local = Join-Path (Split-Path $PSScriptRoot -Parent) '.local'
$ca = (Resolve-Path (Join-Path $local 'supabase-pilot-ca.crt')).Path
$dest = Join-Path $local 'pilot-photo-connections.dpapi'
$pending = "$dest.pending"
if (Test-Path -LiteralPath $dest) { throw 'The connection file already exists. This command does not rotate passwords.' }
if (Test-Path -LiteralPath $pending) { throw 'A previous attempt is pending. Check the two roles in Supabase before retrying. Retain the pending file.' }
if (!$PSCmdlet.ShouldProcess("YapChat ($project)",'Create yap_pilot_media_pc and yap_pilot_vision_pc for 30 days; save DB credentials under your Windows account')) { return }

function New-ScramVerifier([string]$Password) {
    $salt = [Security.Cryptography.RandomNumberGenerator]::GetBytes(16)
    $key = [Security.Cryptography.Rfc2898DeriveBytes]::Pbkdf2($Password,$salt,4096,[Security.Cryptography.HashAlgorithmName]::SHA256,32)
    $hmac = [Security.Cryptography.HMACSHA256]::new($key)
    try {
        $client = $hmac.ComputeHash([Text.Encoding]::ASCII.GetBytes('Client Key'))
        $stored = [Security.Cryptography.SHA256]::HashData($client)
        $server = $hmac.ComputeHash([Text.Encoding]::ASCII.GetBytes('Server Key'))
        return 'SCRAM-SHA-256$4096:{0}${1}:{2}' -f [Convert]::ToBase64String($salt),[Convert]::ToBase64String($stored),[Convert]::ToBase64String($server)
    } finally { $hmac.Dispose(); [Array]::Clear($key) }
}

$statements = @('begin')
$connections = @{}
$expiry = [DateTime]::UtcNow.AddDays(30).ToString('yyyy-MM-dd HH:mm:ss+00',[Globalization.CultureInfo]::InvariantCulture)
foreach ($kind in @('media','vision')) {
    $login = "yap_pilot_${kind}_pc"
    $role = "yap_feed_${kind}_worker"
    $limit = if ($kind -eq 'media') { 3 } else { 1 }
    $password = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    $verifier = New-ScramVerifier $password
    $statements += "create role $login login inherit nosuperuser nocreatedb nocreaterole noreplication nobypassrls connection limit $limit password '$verifier' valid until '$expiry'"
    $statements += "grant $role to $login"
    $statements += "alter role $login set statement_timeout = '15s'"
    $connections[$kind] = "postgresql://${login}.${project}:${password}@aws-0-eu-central-1.pooler.supabase.com:5432/postgres?sslmode=verify-full&sslrootcert=$([Uri]::EscapeDataString($ca))&connect_timeout=8"
}
$statements += 'commit'
$encrypted = ($connections | ConvertTo-Json -Compress | ConvertTo-SecureString -AsPlainText -Force | ConvertFrom-SecureString)
# CreateNew also prevents concurrent launches from losing the winning credentials.
$stream = [IO.File]::Open($pending,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write,[IO.FileShare]::None)
try {
    $bytes = [Text.Encoding]::ASCII.GetBytes($encrypted)
    $stream.Write($bytes,0,$bytes.Length)
    $stream.Flush($true)
} finally { $stream.Dispose() }

$sqlFile = [IO.Path]::GetTempFileName()
try {
    [IO.File]::WriteAllText($sqlFile,($statements -join ";`n") + ';')
    & $cli --workdir $AppRoot db query --linked --file $sqlFile *> $null
    if ($LASTEXITCODE -ne 0) {
        throw 'Supabase did not confirm the transaction. Keep the .pending file and check the roles before retrying.'
    }
    [IO.File]::Move($pending,$dest)
    Write-Host "Created both database logins. Valid until $expiry (UTC). Connections saved to $dest"
} finally { Remove-Item -LiteralPath $sqlFile }

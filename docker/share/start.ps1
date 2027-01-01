# PowerShell 7 on Windows. Build the local guest snapshot and rotate its password.
# Publishing via Tailscale is a separate step after checking the gate.
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidatePattern('^auditflow-guest-[0-9]+$')][string]$Project,
    [Parameter(Mandatory)][string]$PasswordFile
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$target = [IO.Path]::GetFullPath($PasswordFile)
$root = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../..'))
if ($target.StartsWith($root, [StringComparison]::OrdinalIgnoreCase) -or (Test-Path -LiteralPath $target)) {
    throw 'Choose an unused password file outside this checkout.'
}
$identity = [Security.Principal.WindowsIdentity]::GetCurrent().User
$acl = [Security.AccessControl.FileSecurity]::new()
$acl.SetAccessRuleProtection($true, $false)
$acl.SetOwner($identity)
$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($identity, 'FullControl', 'Allow'))
New-Item -ItemType File -Path $target | Out-Null
Set-Acl -LiteralPath $target -AclObject $acl
$secret = [Convert]::ToBase64String([Security.Cryptography.RandomNumberGenerator]::GetBytes(18)).Replace('+','-').Replace('/','_')
[IO.File]::WriteAllText($target, "Username: guest" + [Environment]::NewLine + "Password: " + $secret)
$previousEnvFile = $env:COMPOSE_DISABLE_ENV_FILE
$previousVerifier = $env:GUEST_VERIFIER
$env:COMPOSE_DISABLE_ENV_FILE = '1'
try {
    # Send the password only through stdin to a networkless, non-root helper.
    $image = 'nginx:stable-alpine@sha256:83cc137be6094da4a311e2882a048eb15d463ff06250f4c05dd611d27468bdce'
    $env:GUEST_VERIFIER = $secret | docker run --rm -i --network none --user nginx --cap-drop ALL --read-only `
        --entrypoint sh $image -c 'tr -d "\r" | mkpasswd -P 0 -m sha512'
    if ($LASTEXITCODE -ne 0 -or $env:GUEST_VERIFIER -notmatch '^\$6\$[./0-9A-Za-z]{1,16}\$[./0-9A-Za-z]{86}$') {
        throw 'Password hashing failed.'
    }
    docker compose --project-name $Project -f "$PSScriptRoot/demo.yml" -f "$PSScriptRoot/compose.yml" `
        up --build --wait --wait-timeout 180 -d
    if ($LASTEXITCODE -ne 0) { throw 'Demo startup failed.' }
    & "$PSScriptRoot/check.ps1" -PasswordFile $target
    Write-Host "Guest demo ready on http://127.0.0.1:46178. Credentials saved in $target"
} finally {
    $env:COMPOSE_DISABLE_ENV_FILE = $previousEnvFile
    $env:GUEST_VERIFIER = $previousVerifier
    $secret = $null
}

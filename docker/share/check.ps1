# Smoke check the isolated listener on this computer. Never send the password to a user-supplied URL.
[CmdletBinding()]
param([Parameter(Mandatory)][string]$PasswordFile)
$ErrorActionPreference = 'Stop'
$local = 'http://127.0.0.1:46178'
$secret = ((Get-Content -LiteralPath $PasswordFile)[-1] -replace '^Password: ', '')
if ($secret -cnotmatch '^[a-zA-Z0-9_-]{24}$') { throw 'Unexpected password file.' }
$auth = @{Authorization='Basic ' + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes('guest:' + $secret))}
$http = @{NoProxy=$true; MaximumRedirection=0; SkipHttpErrorCheck=$true; TimeoutSec=10}
function Test-GuestResponse([string]$Path, [int]$Expected, [hashtable]$Headers, [string]$Method = 'GET') {
    $body = @{}
    if ($Method -ne 'GET') { $body = @{ContentType='application/json'; Body='{}'} }
    $result = Invoke-WebRequest ($local + $Path) -Method $Method -Headers $Headers @http @body
    if ($result.StatusCode -ne $Expected) { throw "$Method $Path returned $($result.StatusCode), expected $Expected." }
    if ($Expected -eq 401) {
        if (($result.Headers['WWW-Authenticate'] -join ',') -ne 'Basic realm="AuditFlow demo"') {
            throw 'Missing demo password challenge.'
        }
        if ($result.Headers['Set-Cookie'] -or $result.Content -match 'helios-payments|<script|<title>AuditFlow|\{"') {
            throw 'Unexpected data on password challenge.'
        }
    }
    if (($result.Headers['Cache-Control'] -join ',') -notmatch 'no-store') { throw 'Missing no-store policy.' }
    if ($Expected -ne 200) { return }
    if ($Path -in '/', '/auditor', '/auditor/', '/dashboard', '/auditor/dashboard' -and
        !$result.Content.Contains('<meta name="auditflow-demo" content="helios-payments">')) {
        throw "Missing guest mode marker on $Path."
    }
    if ($Path -in '/api/v1/me', '/auditor/api/v1/me') {
        $user = $result.Content | ConvertFrom-Json
        if ($user.customerId -cne 'helios-payments' -or $user.customerName -cne 'Helios Payments' -or
            $null -ne $user.actingAs -or $user.roles -isnot [array] -or $user.roles.Count -ne 2 -or
            $user.roles -cnotcontains 'USER' -or $user.permissions -isnot [array]) {
            throw "Guest identity mismatch on $Path."
        }
        if ($Path -eq '/auditor/api/v1/me') {
            if ($user.roles -cnotcontains 'AUDITOR' -or $user.permissions.Count -ne 0) {
                throw 'Unexpected Auditor roles or permissions.'
            }
        } elseif ($user.roles -cnotcontains 'ANALYST' -or $user.permissions.Count -ne 2 -or
                  $user.permissions -cnotcontains 'PREVIEW_RULES' -or $user.permissions -cnotcontains 'EXPORT_REPORTS') {
            throw 'Unexpected Analyst roles or permissions.'
        }
    }
    $type = $result.Headers['Content-Type'] -join ','
    if ($Path.StartsWith('/api/v1/reports/SOC2?format=csv')) {
        if ($type -notmatch '^text/csv\b') { throw 'Missing guest CSV export.' }
    } elseif ($Path -match '^(/auditor)?/api/v1/' -and $type -notmatch '^application/json\b') {
        throw "Expected JSON on $Path."
    }
}

$forged = $auth.Clone()
$forged['X-Customer-Id'] = 'orbit-logistics'
$forged['X-Roles'] = 'admin,operator'
$forged['X-Demo-View'] = 'admin'
$forged['X-Acting-Customer-Id'] = 'northwind-health'
$forged['X-Acting-Reason'] = 'synthetic-scope-check'
$wrongPassword = @{Authorization='Basic Z3Vlc3Q6aW52YWxpZA=='}

foreach ($path in '/config.json', '/favicon.svg') {
    Test-GuestResponse $path 401 @{}
    Test-GuestResponse $path 200 $auth
}
Test-GuestResponse '/auditor' 401 @{}
Test-GuestResponse '/auditor' 200 $forged
foreach ($prefix in '', '/auditor') {
    $opposite = $auth.Clone()
    $opposite['X-Demo-View'] = if ($prefix) { 'analyst' } else { 'auditor' }
    Test-GuestResponse "$prefix/api/v1/me" 200 $opposite
    foreach ($path in '/', '/api/v1/me') {
        Test-GuestResponse "$prefix$path" 401 $wrongPassword
        Test-GuestResponse "$prefix$path" 200 $auth
    }
    foreach ($path in '/', '/dashboard', '/audit-log', '/alerts', '/rules', '/reports', '/access-log',
             '/api/v1/me', '/api/v1/stats', '/api/v1/alerts', '/api/v1/audit-logs',
             '/api/v1/audit-logs/demo-incident-1', '/api/v1/alert-rules', '/api/v1/access-log',
             '/api/v1/reports', '/api/v1/reports/SOC2/summary') {
        Test-GuestResponse "$prefix$path" 401 @{}
        Test-GuestResponse "$prefix$path" 200 $forged
    }
    Test-GuestResponse "$prefix/api/v1/alerts?limit=5" 200 $forged
    foreach ($path in '/admin', '/operator', '/settings', '/api/v1/operator/customers', '/api/v1/operator/stats',
             '/actuator/health', '/docs/auditflow.html') {
        Test-GuestResponse "$prefix$path" 404 $forged
    }
    Test-GuestResponse "$prefix/api/v1/alert-rules" 404 $forged 'POST'
    foreach ($method in 'PUT', 'PATCH', 'DELETE') {
        Test-GuestResponse "$prefix/api/v1/alert-rules/helios-payments-bulk-export" 404 $forged $method
    }
}
foreach ($path in '/api/v1/alert-rules/validate', '/api/v1/alert-rules/dry-run') {
    Test-GuestResponse $path 401 @{} 'POST'
    Test-GuestResponse $path 200 $forged 'POST'
    Test-GuestResponse "/auditor$path" 404 $forged 'POST'
}
# A short window keeps the synthetic export small. The gateway records this download.
$from = [DateTime]::UtcNow.AddMinutes(-5).ToString('o')
Test-GuestResponse '/api/v1/reports/SOC2?format=csv' 401 @{}
Test-GuestResponse "/api/v1/reports/SOC2?format=csv&from=$from" 200 $forged
Test-GuestResponse '/auditor/api/v1/reports/SOC2' 404 $forged
Test-GuestResponse "/auditor/api/v1/reports/SOC2?format=csv&from=$from" 404 $forged
# Check the actual hashed bundles and recheck the login boundary after a successful request.
$page = Invoke-WebRequest "$local/" -Headers $auth @http
$assets = [regex]::Matches($page.Content, '(?:src|href)="(/assets/[a-zA-Z0-9_-]+\.(?:js|css|woff2|webp))"')
if ($assets.Count -lt 2) { throw 'Missing guest assets.' }
foreach ($asset in $assets) {
    Test-GuestResponse $asset.Groups[1].Value 401 @{}
    Test-GuestResponse $asset.Groups[1].Value 200 $auth
}
foreach ($path in '/', '/api/v1/me', '/auditor/', '/auditor/api/v1/me') {
    Test-GuestResponse $path 401 @{}
}
Write-Host 'Guest login, Helios Analyst and Auditor reads, Analyst-only previews and exports, and blocked writes passed.'

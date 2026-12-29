# Share the synthetic demo

Visitors use a browser, the username `guest` and a shared password. The
Tailscale Funnel address is public. Anyone with the password can see the
same fictional Helios Payments data. The original link opens **Analyst**.
Append `/auditor/` to the site origin to open **Auditor**. The switch at
the top of the console changes views while keeping the current section.

| Guest view | Read activity, rules and report summaries | Preview rules | Export evidence |
| --- | --- | --- | --- |
| Analyst · `/` | Yes | Yes | Yes |
| Auditor · `/auditor/` | Yes | No | No |

Both views share one password. Anyone with it can return to Analyst.
The Auditor link demonstrates read-only access. Use separate credentials
if specific people must be restricted to Auditor. Report downloads create
entries in shared access history. Neither view can save rules, switch
customers or open Admin or Operator tools. Close private windows after use.

Use this stack only for synthetic data. It has its own database, gateway
and password gate. The original demo at port 8080 accepts development
identities and must stay private. No data, credentials or volumes from
that instance are required here. The guest snapshot covers 30 days before
its first startup. For fresh dates, use a new project after closing the
old share.

## Start locally

From the checkout root, use Windows PowerShell 7.4 or newer, Docker Desktop
and a signed-in Tailscale client. The script creates a random password in a
new file restricted to the current account. Keep it outside the checkout.
Only a salted password hash goes to the gate container.

```powershell
$Project = "auditflow-guest-$(Get-Random -Minimum 1000000 -Maximum 9999999)"
$PasswordFile = Join-Path $HOME "$Project.txt"
./docker/share/start.ps1 -Project $Project -PasswordFile $PasswordFile
```

Wait for the checks to pass. Re-run them using
`./docker/share/check.ps1 -PasswordFile $PasswordFile`. Each run tests a
five-minute CSV export and leaves a download entry in the demo access log.
Confirm the [guest page](http://127.0.0.1:46178/) prompts for a password. Send the
password separately from the URL. Do not put credentials in a URL.

## Publish and verify

Check `tailscale serve status` and `tailscale funnel status` first. Use
10000 only when the port is free. Never replace a private listener with a
public one. Review [Funnel permissions](https://tailscale.com/docs/features/tailscale-funnel)
if Tailscale requests approval. The default permission can apply to all
members. Prefer a policy limited to the intended device.

```powershell
tailscale funnel --bg --https=10000 http://127.0.0.1:46178
tailscale funnel status
```

Open the printed HTTPS URL on a device outside your tailnet. Expect a
password prompt and then the read-only dashboard. Keep this computer awake,
with Docker and Tailscale running. The background listener can survive a
restart. Use [Funnel's per-port off command](https://tailscale.com/docs/reference/tailscale-cli/funnel)
before shutting down the gate or reusing its local port.

## Close or rotate

```powershell
tailscale funnel --https=10000 off
tailscale funnel status
```

Confirm the guest listener is gone. To rotate the password, repeat the
local startup with the same project and a new password filename. To stop
the containers while keeping the synthetic snapshot, use the project name
from startup and run the following from the checkout root.

```powershell
$env:GUEST_VERIFIER = 'unused-for-down'
try {
    docker compose -p $Project -f docker/share/demo.yml -f docker/share/compose.yml down
} finally {
    Remove-Item Env:GUEST_VERIFIER
}
```

## Boundaries

- Only Nginx binds a host port, on loopback. It requires HTTP Basic
  authentication and accepts a fixed set of guest routes and methods.
  It drops incoming identity, role, authorization and acting headers before
  setting `X-Demo-View` from the original path. Auditor API paths reject
  previews and exports. The proxy strips the prefix before forwarding.
- The gateway's `guest` profile accepts exactly one supported view and
  always uses `helios-payments`. It ignores development identity headers.
  Keep the gateway private. Only the proxy checks the password.
- The gateway and database have no host ports. Separate internal networks
  keep the proxy off the database network. The seed job restricts the
  tenant database role to one customer and revokes rule changes.
- The proxy inserts a guest marker into HTML. The console checks the
  returned customer, roles and permissions before rendering. The marker
  controls the UI. The proxy, gateway and database enforce access.
- The guest password controls everyone using the link. It provides no
  per-person identity. Keep real accounts, private data, cloud secrets,
  notification destinations and the collector out of this project.

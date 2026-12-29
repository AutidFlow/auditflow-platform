# Gateway identity and revocation

The gateway authenticates a signed ID token and checks the current grant on the PostgreSQL primary for every authenticated request. All replicas must use the same writable primary. The gateway can execute a membership predicate. It cannot read the membership table or provision grants.

## Deployment prerequisites

1. Run all [shared migrations](DATABASE.md) with the migration identity. V13 leaves every existing grant inactive. Reconcile each enabled assignment with the trusted directory, activate its exact revision and require a fresh login before opening traffic. Keep disabled assignments inactive. Assign the service login only the gateway capability. Keep the issuer, database and identity provider clocks synchronized.
2. Grant a trusted provisioning process permission to execute `apply_identity_grant` and `activate_identity_grant` only. Keep that process separate from the gateway, console, customer administrators and regular workers. Use typed parameters with verified directory data. The migration owner can provision synthetic identities in isolated tests.
3. Configure the ID token issuer, app client, HTTPS signing-key endpoint and hosted sign-out domain. Only the test profile accepts the loopback HTTP signing fixture and the exact internal Docker test key endpoint. Require the identity provider to prevent users and app clients from writing their own home customer, groups or grant version. The infrastructure owner must verify this.
4. Provision each principal before enabling traffic. Require a single exact customer group for home access. Use `customer-auditors`, `customer-analysts` or `customer-admins`. The independent `operators` group permits platform work only when the current grant also permits it. Operator-only identities retain their assigned organization ID for attribution and have no home customer reads. Support reads require a different target customer, a reason and a successful access record.
5. Require a signed string `custom:customer_id`, a decimal string `custom:grant_version`, an integer `auth_time` in epoch seconds, subject, issue time, expiration, intended issuer and audience, and `token_use=id`. Token renewal must preserve the original authentication time. Verify this integration before rollout.

## Provisioning contract

Call `apply_identity_grant(issuer, subject, revision, customer_id, customer_role, platform_access, enabled)` on the primary. One row per issuer and subject holds the latest complete assignment. Revision is a positive, strictly increasing 64-bit integer allocated by the provisioning authority. Preserve that sequence across migrations and restores.

Use `ADMIN`, `ANALYST` or `AUDITOR` for an active customer role. Use SQL null when no customer role is assigned. An operator requires an independent true platform flag. Disable all access by setting enabled and platform access to false and the customer role to null. Retain the disabled row. Never delete it to revoke an identity.

Commit the assignment first. A new revision immediately invalidates the old assignment at commit. All access remains denied until the enabled revision is activated. In a **separate transaction** call `activate_identity_grant(issuer, subject, revision)` on the primary and commit. The database rejects same-transaction activation, including across savepoints, and refuses stale, absent or disabled assignments. The activation time cannot precede the assignment commit. A disabled assignment needs no activation.

These synthetic calls grant one customer role, downgrade it, then disable it. Execute each statement separately with autocommit enabled.

```sql
SELECT apply_identity_grant('https://issuer.example', 'fixture', 1, 'example', 'ANALYST', false, true);
SELECT activate_identity_grant('https://issuer.example', 'fixture', 1);
SELECT apply_identity_grant('https://issuer.example', 'fixture', 2, 'example', 'AUDITOR', false, true);
SELECT activate_identity_grant('https://issuer.example', 'fixture', 2);
SELECT apply_identity_grant('https://issuer.example', 'fixture', 3, 'example', NULL, false, false);
```

Replaying either operation for the current assignment preserves its original timestamps. Retry an uncertain commit with identical values. A conflicting or earlier revision raises an error. Investigate conflicting state before publishing another revision. If activation fails, withhold the new credentials and retry only after verifying the latest committed assignment.

## Revocation and recovery

- Commit the database change first. The successful commit is the acknowledgement point. Every subsequent request must pass the new revision check on the primary. An already-authorized response in progress cannot be recalled.
- After activation commits, publish the new grant version and assignments through the trusted identity provider. Require a new interactive authentication strictly after the activation second. A refreshed token with its old authentication time cannot activate newly assigned rights, even if login occurred during the assignment transaction.
- Measure upstream change delivery separately from the database commit and the first subsequent decision on each gateway. This repository does not deploy the upstream sync. An identity provider change alone does not acknowledge revocation to AuditFlow.
- Invalid credentials return 401. A valid token lacking current authority returns 403. An unavailable grant check or mandatory support recorder returns 503 with `authority_unavailable`. The console immediately discards protected state and pending work on lost authority. It revalidates a replacement token before submitting work and checks visible tabs periodically and on return.
- A rate-limited retry obtains credentials again. Signed support views bind the saved reason to the operator's verified home identity, customer, grant revision, roles and permissions in tab storage. Before opening or restoring a view, or renewing a token in that view, the console verifies the same token at home without the support headers. A mismatch or an older saved reason without that binding requires a fresh sign-in.
- If the primary, issuer, grant version or provisioning process cannot be trusted, withhold traffic. Restore the last trusted grant history and reconcile changes before resuming. Never roll back to a build that skips the current-grant check.

## Synthetic-only profiles

For isolated development, use exactly the `local` Spring profile and explicitly disable gateway authentication. For a synthetic snapshot, use only the `guest` profile with authentication disabled behind the password gate. Keep its gateway private and assign a dedicated database identity. Both modes require the matching database fixture marker on each new connection. The isolated Compose loader provisions it. Never provision a marker in a customer database or combine these profiles with production.

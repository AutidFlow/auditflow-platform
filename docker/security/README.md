# Isolation and evidence integrity gates

Run from the repository root in Bash, including Git Bash on Windows.

```bash
bash docker/security/run.sh
bash docker/security/guest.sh
```

Use a local Docker engine with Linux containers and Docker Compose supporting
`!override`, `!reset` and `--wait`. Run separately from memory-intensive tests
on a 4 GB engine. No local browser, Java or Node installation is required.
The first build needs access to public image and package registries. Cache the
infrastructure images from [Compose](../../docker-compose.yml) first if needed.
The test starts with `--pull never` and uses two internal Docker networks with
no published ports. Keep real credentials and data out of the environment.

Each script reserves a new Compose project, builds the current checkout and
removes its test containers, volumes and project images on exit. It never
starts the demo seed or stream. Do not enable shell tracing, print request
bodies or capture authentication headers. Temporary signing keys and issued
credentials live in the fixture loader's tmpfs. A separate private pipe
delivers the collector credential. The test certificate is valid only for
the two fixture hosts and is removed with the test volumes.

The second command runs the actual password proxy and its synthetic snapshot in
a separate project. A throwaway password travels over stdin. Chromium checks
both guest paths, a fresh server grant before the Analyst's CSV download and
the absence of Auditor export controls. Direct calls check identity pinning,
missing or incorrect passwords, and blocked rule writes and operator access.
This leaves the public guest demo untouched.

Run `bash docker/local-project.test.sh` to check the project safeguards
for both gates, the recovery drills, stress and smoke without a Docker daemon. A disposable CLI
stub accepts fresh local projects and verifies that a remote or unknown
engine, failed inventory or name collision stops setup and cleanup.

## Packaged startup matrix

The first command runs [the startup matrix](startup.sh) automatically,
before loading customer data. It runs the packaged JARs from the same four
images used by the positive controls. The first seven launches use
`docker run --network none` without the Compose environment. The others
use one-off containers in the isolated project with the configured dependencies.

| Expected refusals | Configuration under test |
| --- | --- |
| 6 | Gateway and ingestion each lack required settings, use a misspelled local profile with authentication disabled or intake open, or mix incompatible profiles. |
| 2 | Open ingestion requests MSK IAM. Local static tokens target the separate signed stack's Kafka cluster with registry credentials removed. |
| 6 | All four services try the migration owner. The gateway also tries the alerting login and local mode against an unmarked database. |
| 4 | Gateway autocommit disabled, enrichment and ingestion initialization SQL replaced, alerting validation query replaced. |
| 4 | Public health details or components enabled globally or on the readiness or liveness group. |

Each refusal must exit with status 1 and the expected reason before a
successful application start. A timeout, unrelated failure or missing case
fails the gate. The harness retains only the count, elapsed time and failure
stage. It discards private startup output.

The [running packages](startup.mjs) must use four distinct restricted
database logins. All twelve unauthenticated health checks must answer UP.
Liveness and readiness return only status. The health root may also list
those two groups. The gateway accepts a locally signed identity and refuses
untrusted development headers. Intake denies an unsigned event before
accepting enrolled events. The separate guest run covers its marked snapshot.

## What a passing run proves

| Boundary | Positive and negative checks |
| --- | --- |
| Enrollment | Enroll the actual server UUID. Reject shared ownership, a second customer and reassignment. Retire the binding, require a 401, send more queries, then verify that the checkpoint and stored evidence exclude the new activity. |
| Capture | Execute a real MySQL update. Preserve its approved alias, redact the SQL literal, and attribute the event to the enrolled source in Kafka, PostgreSQL and object storage. |
| Intake | Register separate source credentials. Give three customers the same two event IDs and different markers. Submit concurrent retries and changes, including one from a second verified source. Refuse whole mixed batches and reject raw logs before publication. |
| API | Check dashboard totals, event and alert source IDs, foreign rule and alert IDs, and absent credentials. Match API and MySQL events to their sources in both CSV and text downloads. Require both to call the period incomplete and to count exactly this customer's changed versions. Verify all six ordered customer pairs. |
| Browser | Chromium opens the gateway's built console with locally signed sessions. Check the operator directory, reason-bound support and return home, Analysts, an Auditor and an Admin. Verify the source on events, linked alerts and report CSV rows. Preview the same source condition that triggered the MySQL alert. Check support receipts and refused direct calls. |
| Revocation | Hold a real dry-run response, withdraw the Admin grant, then release it. Check for no draft, protected data or mutation. Downgrade an Analyst with loaded rows and immediately click Export CSV. Require refusal without a download or a focus change. |
| Notifications | The fake Slack HTTPS and SES email endpoints validate customer, destination, content, console origin and database alert ID. Two channels fail once. Remove one approval before retrying. A third customer with configured but unapproved destinations must cause zero requests. |
| Recovery | Check recorded channel sets, retry counts and final states. Scan Kafka keys, headers, payloads, both dead-letter topics, object digests, database references and logs. Fail on incomplete scans, unexpected sends, marker violations, an unplanned restart, an out-of-memory kill or final consumer lag. |

### Process interruption and reconciliation

`run.sh` runs [the reconciliation tests](reconcile.test.mjs) in the loader,
then [interrupts enrichment twice](recovery.sh) in the new project.
The temporary database trigger pauses one transaction for up to 20 seconds
and always aborts it. The harness requires the worker to reach the barrier,
stops only that container with SIGKILL, checks exit 137 and excludes an
out-of-memory kill. It removes the trigger before restarting the same container.
Never install the barrier or run the fixture in an existing environment.

1. After upload and before the event transaction commits, the inventory
   must show exactly one orphan object, its independent upload confirmation
   and no committed event, publication or alert. The raw consumer retries
   on restart. The original object key must survive.
2. After Kafka accepts the first publication, stop enrichment before the
   acknowledgement commits. Require the raw offset to have advanced, a
   matching alert to exist and one pending receipt with its original payload.
   Restart without another source submission. Allow the lease of the claim, ten seconds, to
   expire. The second claim must settle and release the temporary payload.
   The two broker records must have identical line digests.
3. For each customer, start with a matching export and an ordinary read.
   Replay both, then verify the changed versions remain quarantined. In
   particular, the export submitted under the read's ID must cause no alert.
   The original read remains visible. The signed event drawer, linked alert,
   CSV and text reports must agree with the stored key and line digest.

The [read-only snapshot](snapshot.sql) and [verifier](reconcile.mjs) are
reusable during a **fresh synthetic V20 run** with the functions from
[stack.sh](stack.sh). After traffic stops and the workers drain, repeat this pipeline
inside the harness before teardown.

```bash
snapshot | loader reconcile.mjs
```

The fixture owner reads all synthetic customers together to detect stray
writes. The pipe carries references and checksums only, plus synthetic
event classifications and alert IDs. Never redirect it into logs. The
loader's evidence mount is read-only. The verifier prints counts and exits
nonzero for incomplete observations. It checks the file digest including
LF and each line without LF, compares the bucket, customer, key and object
digest against every upload confirmation, checks both sides of each reference, and
distinguishes missing lines, unreferenced objects, replay references,
conflicts, pending work and inconsistent snapshots. Repeated lines with
the same key and digest share one reference. The gate separately verifies
the expected matches and actual receiver attempts. This small in-memory
check assumes every event belongs to this run. It cannot certify legacy
or retired history.

For `C` canonical events including the variable MySQL activity, require
`C + 13` raw records (six retries and seven changes) and `C + 1` enriched
records (one interrupted settlement). Only the interrupted export may occur
twice downstream. Expect four logical alerts. Require all six partitions
per topic, zero dead letters, zero final lag, zero pending obligations, an empty ledger of accepted events and
zero unexplained differences. Record counts and elapsed recovery and total
times. Preserve private diagnostics separately. A skipped control blocks release.

### Expected delivery ledger

| Customer and event | First attempt | After the approval change |
| --- | --- | --- |
| First customer, MySQL update | Both delivered | No repeat |
| First customer, export | Email succeeds, Slack returns 503 | Slack withdrawn, partial delivery |
| Second customer, export | Slack succeeds, email returns 503 | Only email retried, both delivered |
| Third customer, export | No destination approved | Failed with zero sends |

The harness advances the retry timestamp after changing approval. The worker
makes every delivery decision. Seven attempts must yield exactly five
successful sends and no repeated success. MySQL health queries can change the
total event count. The test reconciles each run against its own evidence.

## Scope and release use

This test substitutes local signed sessions for the external identity-provider
redirect. The gateway verifies signatures and checks real grants. The source
network uses a fixture HTTPS terminator and the email client talks to a fake
SES API. No real provider or public demo is used. The site can prevent a new
export through the console. It cannot retract bytes already sent to a user.

Run alongside the console suite, backend verification with Testcontainers,
and the [multi-customer isolation
suite](../stress/README.md). Retain only sanitized totals, timings and
failure stages. A skipped check or failed control blocks sign-off. See
[database rollout](../../docs/DATABASE.md) for production prerequisites.
Capacity and third-party configuration need separate verification.
[The recovery drills](../../docs/RECOVERY.md) reuse this stack, its fixtures and
its reconciliation for failures and a local restore.

### Upgrade and safe recovery

1. Pause intake and collectors. Save checkpoints, backups, evidence
   references and delivery receipts. Drain old workers and stop them.
   Rehearse the [forward migrations](../../docs/DATABASE.md) on a populated
   synthetic copy. Verify history through V21 and compare legacy receipts.
   Keep unverified alerts closed. Never infer their evidence from reused IDs.
2. Check restricted logins, source bindings, identity grants, rules and
   destination approvals. Start alerting, enrichment and the signed gateway
   with intake still paused. Use only the authorized reconciliation identity
   for customer-scoped review. Keep fixture owner queries out of customer
   environments. Check pending obligations, offsets and both dead-letter
   topics before reopening intake and resuming collectors.
3. Stop rollout on missing observations, a wrong digest, unexpected delivery,
   ownership mismatch, incomplete migration or unresolved backlog. Preserve
   the objects and receipts. For an upload without a commit, verify source
   ownership and the raw offset before permitting a retry. Preserve and
   investigate orphaned or changed versions. Never republish quarantine.
4. For [committed work](../../docs/PUBLICATION.md), restore the dependency,
   restart the worker and wait for its lease. Reconcile the new receipt and
   any repeated broker record. Never edit offsets, fabricate acknowledgements
   or overwrite immutable evidence. Check [channel receipts](../../docs/DELIVERY.md)
   and receiver records before any manual resend. Remote acceptance just
   before a lost local receipt leaves delivery uncertain. Keep that case
   open until the recipient or provider confirms the outcome.

# AuditFlow Platform

AuditFlow records data access, links events to compliance controls and alerts
customers when their rules match. The console lets a customer investigate an
event, trace notification delivery and export evidence for an audit. The
[control catalogue](shared/common-lib/src/main/resources/compliance/controls.json)
covers SOC 2, HIPAA, GDPR and NIST 800-53. A match identifies possible
evidence. An auditor still needs to assess whether the control is effective.

**Start here** · [Code tour](docs/CODE-TOUR.md) · [Security and operations](docs/SECURITY.md) · [Supported load](docs/CAPACITY.md) · [Architecture graph](docs/graph.md) · [Graph data](.ua/knowledge-graph.json)

For the [interactive guide](docs/auditflow.html), open the local copy of
`docs/auditflow.html` in a browser.

To share a password-protected synthetic app through Tailscale Funnel,
use the [isolated guest demo](docker/share/README.md). The same guest
password opens Analyst at `/` and Auditor at `/auditor/`. Both views
stay on Helios Payments. Keep the development console on port 8080 private.

## Run the local demo

**Use synthetic data only.** The demo gateway trusts caller-selected identities,
including the operator role. Compose publishes ports on loopback and uses
public test credentials. Keep cloud credentials, real tokens and notification
destinations out of this stack. Use a clean shell without `AUDIT_AUTH_ENABLED`
or `COGNITO_*` overrides and check your local `.env` file.

Run these commands at the repository root with Docker and Compose v2.
The [Dockerfile](Dockerfile) builds both the React console and the Java services.

```sh
docker compose -p auditflow-demo --profile demo up --build -d
docker compose -p auditflow-demo --profile demo ps -a
```

1. Wait for `demo-seed` to exit with code 0. It loads 30 days of fictional
   activity once. `demo-stream` then submits fresh events through ingestion.
   The MySQL collector sends queries for `orbit-logistics`.
2. Open [the console](http://localhost:8080). Choose **Use demo customer**
   (`helios-payments`) and a customer role, then **Continue**. Start as
   **Auditor** to inspect an event and compare report summaries. Sign out
   and try **Analyst** for previews and downloads, or **Admin** to save a rule.
3. To try support access, sign out, enter `platform` and select **Platform
   operator**. In **Operator**, choose **View as** and enter a fictional ticket
   reference. The customer sees this reason in **Access history**.

For startup issues, check the seed and ingestion logs. Seeding refuses to
reuse customer IDs already in use by other data. The historical rows come
from [SQL](docker/demo/seed.sql). Use live events to exercise the evidence bucket.

```sh
docker compose -p auditflow-demo --profile demo logs --tail 60 demo-seed ingestion-service
```

[Compose](docker-compose.yml) without a profile starts Kafka (9092), Postgres
(5432) and VersityGW (S3 on 4566). The `app` profile adds the four services
without the demo history, generator or MySQL source. Both application profiles
use the four fixed local ingestion tokens in `x-ingestion-tokens`.

## Send and inspect an event

Run these Bash examples while the demo is up. The token below is public and
works only with the matching demo tenant. Give each new event a unique ID.
Preserve the ID and source timestamp when retrying.

```bash
event="example-$(date -u +%s)-$RANDOM"
at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
api=http://localhost:8080/api/v1
customer='X-Customer-Id: helios-payments'

curl -i http://localhost:8081/api/v1/events \
  -H 'Content-Type: application/json' \
  -H 'X-Audit-Token: demo-only-token-for-helios-payments' \
  -d "{\"eventId\":\"$event\",\"customerId\":\"helios-payments\",\"userId\":\"demo-user\",
       \"type\":\"DATA_EXPORT\",\"resource\":\"customers_table\",
       \"action\":\"EXPORT_CSV\",\"occurredAt\":\"$at\"}"
```

A **202** means Kafka acknowledged the event. Allow a few seconds for
enrichment before looking up the ID. An alert also needs a matching rule.

```bash
curl -fsS -H "$customer" "$api/audit-logs/$event"
curl -fsS -H "$customer" "$api/alerts?limit=5"
curl -fsS -H "$customer" "$api/reports/SOC2/summary"
curl -fsS -H "$customer" -H 'X-Roles: analyst' -H 'Content-Type: application/json' \
  -d '{"eventType":"DATA_EXPORT","riskThreshold":"HIGH"}' "$api/alert-rules/dry-run"

# Local operator read followed by the affected customer's record of access.
curl -fsS -H 'X-Customer-Id: platform' -H 'X-Roles: operator' \
  -H 'X-Acting-Customer-Id: helios-payments' -H 'X-Acting-Reason: DEMO-42' "$api/stats"
curl -fsS -H "$customer" "$api/access-log?limit=5"
```

- Ingestion accepts a single JSON object up to 128 KiB or an array of 1–500
  events up to 4 MiB at `POST /api/v1/events/batch`. A batch **200** can include
  rejected items. Inspect `accepted` and `rejected` with zero-based indexes.
  A mismatched tenant refuses the whole request. Respect `Retry-After` on
  429 or 503.
- Gateway times use ISO-8601 instants in `[from, to)`. To page through
  `audit-logs`, `alerts` or `access-log`, keep the filters and pass the last
  `eventId`, `alertId` or `entryId` as `olderThan`. The default limit is 100,
  maximum 1,000.
- `GET /api/v1/me` returns the identity's roles and the permissions available
  in this view. Local requests default to Auditor. Use `X-Roles: analyst`
  for previews or exports and `X-Roles: admin` for rule changes. Enforced
  mode ignores both development headers and uses verified Cognito groups.
- `GET /api/v1/reports` lists supported frameworks. Analysts and Admins can
  download a full report at `GET /api/v1/reports/{id}?format=csv` or use
  `format=text`. The gateway records each download request in access
  history. Protect exported copies. Summaries and downloads state their
  coverage as `COMPLETE`, `INCOMPLETE` or `UNVERIFIED`. The last two also
  appear in the CSV file name. The first line of a CSV after the header is
  about the period, the others are events. See [report coverage](docs/CODE-TOUR.md#what-a-report-can-prove).

When finished, stop the demo. Shutdown keeps named volumes. To start a
fresh demo later, use a new project name with `-p`.

```sh
docker compose -p auditflow-demo --profile demo down
```

## How the services fit together

| Module | Responsibility |
| --- | --- |
| `ingestion-service` · 8081 | Binds a source token to a tenant, validates events, redacts SQL literals and publishes to `audit-events` keyed by customer. |
| `enrichment-service` · 8082 | Applies [risk rules](services/enrichment-service/src/main/resources/risk.json) and controls, writes JSONL evidence to S3, records metadata in Postgres and publishes to `audit-events-enriched`. |
| `alerting-service` · 8083 | Matches rules, records alerts, retries pending delivery to Slack or SES and tracks suppression, partial delivery and failure. Missing approvals and log-only mode record non-delivery. |
| `api-gateway-service` · 8080 | Serves the [console](frontend/), reads scoped Postgres data, manages rules and streams evidence reports. |

[Shared code](shared/common-lib/) holds the event model, rule evaluator and
[Flyway migrations](shared/common-lib/src/main/resources/db/migration/).
Run the [schema job](docs/DATABASE.md) before services. Compose runs it automatically.
Provision [identity grants](docs/IDENTITY.md), [source credentials](docs/SOURCES.md)
and [delivery approvals](docs/DELIVERY.md) outside the synthetic demo. Follow
[the recovery runbooks](docs/RECOVERY.md) for the rollout order and after a failure.
The [code tour](docs/CODE-TOUR.md) follows an event through each module.

### Resistance

[Resistance](https://github.com/iGyalchester/Resistance) is a job-application
tracker that pushes login, data-change and personal-data access events. The
optional [collector agent](agent/collector-agent/) also reads its MySQL
`general_log` with a persistent checkpoint. Both paths use ingestion.
The demo uses fictional sources and needs no Resistance installation.

![Resistance push and MySQL collection paths through AuditFlow](docs/resistance-auditflow-flow.svg)

## Security and capacity limits

Read [Security and operations](docs/SECURITY.md) before connecting any customer
system. The demo provides no production isolation or retention guarantees.

- In enforced mode the gateway verifies Cognito ID tokens and resolves the
  tenant from `custom:customer_id`. Tenant queries use bound IDs and a restricted
  Postgres role. Only a customer's Admins can change that customer's rules.
  Operator views require a recorded reason and exclude previews, downloads
  and changes. See the [role matrix](docs/SECURITY.md#who-can-do-what).
- Omit sensitive values at the source. SQL redaction leaves identifiers intact.
  Nonempty `rawLog` values are rejected. Default Kafka retention
  is seven days. The 400-day event purge leaves alerts, access records, backups,
  evidence objects and downloaded copies on their own retention schedules.
- [Supported load](docs/CAPACITY.md) has the agreed load, its limits, the settings that it needs and what was not
  tested. It was measured on one PC and is no promise for other hardware. The default settings are for less.
- A customer's event rate and the room for waiting events hold for
  [all copies of ingestion together](docs/SECURITY.md#limits-that-copies-of-intake-share).
  Copies of enrichment share the limit on
  [events that wait for publication](docs/PUBLICATION.md#how-much-may-wait), and copies of
  alerting send [one alert at a time](docs/DELIVERY.md#fairness-between-customers) for each customer.
  All gateways together allow [three report downloads and dry runs](docs/SECURITY.md#verification-and-incident-response)
  at a time by default, and four report summaries, statistics and filtered searches. The rest get **429**.
  Another gateway does not add to these. Other rate limits and concurrency caps apply per instance. Dry runs stop
  after 50,000 candidates by default. Check `complete` and the actual `from`.
  A report streams from a database snapshot, but the browser still
  buffers a file. A download that takes longer than 10 minutes (`audit.database.report-timeout`) breaks off and
  fails. Choose a shorter period then. Large reports can also hit database, network or browser limits.
- Delivery is at least once. Retries can duplicate evidence objects or external
  notifications. Monitor consumer lag, dead-letter topics and pending alerts.
  Check `/actuator/health/liveness` and `/actuator/health/readiness` on each
  service. A running process alone does not confirm evidence or delivery.

## Verification and deployment

[Build CI](.github/workflows/build.yml) verifies Maven modules, builds and
tests the console, checks dependencies, runs CodeQL and exercises the demo
images. Locally, use Docker for builds and tests. With the demo ports free,
`bash docker/smoke.sh` exercises the images in its own Compose project and
removes that project's volumes on exit. Check Testcontainers skip counts
separately when running Maven tests.

Run `bash docker/security/run.sh` for the [Phase 1 isolation test](docker/security/README.md)
and `bash docker/recovery/run.sh` for the [recovery drills](docs/RECOVERY.md).
The isolation test checks the built console in Chromium, an enrolled MySQL collector, signed
requests and fake Slack and email receivers in one isolated Docker project.

Run `bash docker/stress/run.sh` for the [local multi-customer stress
test and measurements](docker/stress/README.md). It sends 2,375,016 synthetic
events and 8,000 replays through authenticated ingestion. It creates its own
disconnected Compose project, checks every SOC 2 CSV row and evidence object,
and removes the test volumes on exit. The demo can keep running.
Use `bash docker/stress/run.sh --10m` to check 10 million unique events
and 16,000 replays across 32 customers. Use `bash docker/stress/run.sh --10m-100`
for 10 million events plus 50,000 replays across 100 customers. Both use
the [fresh-broker settings](docker/throughput.yml). The [interactive timeline](docs/auditflow.html#load)
compares the completed runs, including storage time and sampled Kafka lag.
These runs check that a volume gets through intact. They do not show the [supported load](docs/CAPACITY.md).
See [queue controls](docs/SECURITY.md#manage-a-growing-queue) for the tradeoff
between broker lag and client wait time. `bash docker/stress/collector.sh`
[measures the enrolled MySQL collector](docker/stress/README.md#measure-the-enrolled-mysql-collector)
in the same kind of isolated project.

The manual [Deploy workflow](.github/workflows/deploy.yml) builds the four
service images, assumes the GitHub OIDC role configured via `AWS_ROLE_ARN`
and `AWS_REGION`, pushes to ECR and rolls out to an active ECS cluster.
If the cluster is absent the workflow stops after publishing images.
[Infrastructure](https://github.com/iGyalchester/auditflow-infrastructure)
owns provisioning, `ecs_enabled`, secret injection and network controls.

The `aws` profile requires enforced gateway authentication and ingestion tokens.
Configure the Cognito issuer, client ID and hosted UI domain. Register the
actual console origin's `/callback` and `/` as callback and logout URLs,
including the execute-api origin if used before custom DNS. Verify MSK IAM,
the evidence bucket's Object Lock policy, Aurora permissions, per-tenant
delivery destinations and the trusted proxy's `X-Client-IP` handling before
serving traffic.

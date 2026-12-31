# CLAUDE.md — AuditFlow Platform

## What this is

AuditFlow collects data-access events, classifies evidence, delivers alerts
and serves a tenant-scoped web console. This worktree contains four Spring
Boot services, the MySQL collector, a shared library and a React frontend.
[README](README.md) covers the local demo. Read the [code tour](docs/CODE-TOUR.md)
and [security notes](docs/SECURITY.md) before changing a boundary.
Cloud infrastructure belongs to `auditflow-infrastructure`.

## Owner context

- Owner: **Boris Gerard** (GitHub `iGyalchester`). Associate Software
  Engineer at JPMorganChase through Aug 2026; IBM ODM V8.10 Developer
  certified — deep experience with Decision Center / Rule Designer /
  Decision Server, rule flows, decision tables, and an Ab Initio→ODM
  migration. AWS Cloud Practitioner. This background matters here: the
  alerting `RuleEngine` is intentionally an "ODM in embryo" (rules as
  data evaluated against facts) and he understands that tradeoff space
  better than most — pitch rules-engine discussions at that level.
- Part of his three-repo portfolio ("my stack") with
  `auditflow-infrastructure` and `Resistance` (a Spring Boot 4 + React
  job-application tracker).
- His workflow preference across repos: small branches + PRs that **he
  merges himself** (never merge or approve for him), tests accompanying
  every change.

## Working agreement

- Check `git worktree list` and `git status --short --branch` first. Work in
  the active checkout. Preserve others' staged, unstaged and untracked work.
  Do not stage, commit, push or open PRs unless Boris asks. Leave approvals
  and merges to him.
- Build, run and test locally **in Docker only**. Keep synthetic data and
  disposable test credentials separate from personal or production systems.
  No paid services, cloud deploys or live notifications. Never paste real
  event bodies, tokens, connection strings or report contents into logs or
  chat. Do not remove existing volumes to solve a local conflict.
- Use the current source and tests to resolve stale notes. The newest entry
  in [the console deviations log](docs/plans/CONSOLE.md#deviations-log)
  supersedes earlier slices where contracts changed. For navigation, see
  [the graph](docs/graph.md), [its data](.ua/knowledge-graph.json) and the
  [interactive guide](docs/auditflow.html), opened locally in a browser.

## Run and verify

Use a fresh Compose project name for a demo and keep all published ports
on loopback. `demo-seed` exits successfully after loading the database.
Avoid inherited auth, webhook or cloud settings. The explicit local profile accepts
synthetic identities and the demo ingestion tokens are public.

```sh
docker compose -p auditflow-demo --profile demo up --build -d
docker compose -p auditflow-demo --profile demo ps -a
docker compose -p auditflow-demo --profile demo down
```

- [Compose](docker-compose.yml) starts Kafka, Postgres 16 and VersityGW.
  The `app` profile adds the services. The `demo` profile adds seed data, a
  live generator, MySQL and the agent. Enrichment creates the local bucket.
  The console is at `http://localhost:8080`. Try `helios-payments`.
- [Dockerfile](Dockerfile) builds the frontend with Node 22 and all modules
  with Maven 3.9.16 and JDK 17. The parent [POM](pom.xml) imports Spring
  Boot 4.1.4. Keep `maven.compiler.parameters=true`, Spring Boot repackaging
  and Surefire's `argLine` with `-Dapi.version=1.44`. A late system property
  can let Testcontainers silently skip tests on Docker Engine 29.
- In a local Maven container with a disposable source copy, use
  `mvn -B verify` for the reactor. `-Dfrontend.skip=true` omits the Maven
  console profile. For targeted backend work use
  `mvn -B -Dfrontend.skip=true -pl services/api-gateway-service -am test`.
  In a Node container under `frontend/`, run `npm ci --ignore-scripts`,
  `npm run build` and `npm test -- --run`. See
  [Build CI](.github/workflows/build.yml) for the full matrix. Building the
  application images skips tests.
- Use direct unit tests and real Kafka, Postgres, S3-compatible storage
  and MySQL in integration tests. Testcontainers needs access to a local
  Docker daemon from its runner. Report skips explicitly. Extend the
  gateway's `DatabaseTest` for HTTP and SQL coverage. Use wire-level fakes
  for outbound integrations and stub browser fetch at the HTTP boundary.
  Never substitute mocked repositories for a tenant-isolation check.
- [docker/smoke.sh](docker/smoke.sh) builds and checks the Docker stack in
  its own project, including access controls, live evidence and MySQL
  collection. It needs the demo ports free and removes its own data.

## Boundaries to keep intact

1. **Intake, port 8081.** `IngestTokenFilter` binds `X-Audit-Token` to a tenant and source.
   `RequestThreads` keeps slow clients from taking the threads of other customers, also in the gateway.
   `SharedLimits` counts a customer's rate and the room in a partition for all copies
   in PostgreSQL. Without its answer nothing gets in. The public refusal never says which limit it was.
   `EventReader` bounds request size, `InFlight` bounds memory and
   `EventIntake` validates timestamps, checks identity and redacts SQL.
   `EventPublisher` waits for Kafka acknowledgements on `audit-events`
   keyed by customer. `AcceptedLedger` records the positions before the source
   hears of it, or the answer is 503. A single event gets 202. A batch gets a 200 receipt
   with indexed rejections. Treat retries as possible duplicate deliveries.
   Keep `audit.ingestion.max-age` aligned with `audit.retention.days`.
2. **Enrichment, port 8082.** `KafkaConsumerAdapter` orders processors
   by `EventProcessor.order()`. `RiskTable` reads
   [risk.json](services/enrichment-service/src/main/resources/risk.json).
   `ControlClassifier` uses the shared
   [control catalogue](shared/common-lib/src/main/resources/compliance/controls.json).
   Batch sinks run in Spring order. S3 evidence comes first, followed by
   Postgres rows with object keys and line digests, then
   `audit-events-enriched` without `rawLog`. `PublicationGate` stops reading a raw
   partition when [too many stored events wait](docs/PUBLICATION.md#how-much-may-wait). Preserve tenant and event IDs
   together on every join and deduplication key. Positions belong to one
   topic ID. Never store from another topic of the same name. Check every
   implementer when changing a `shared/common-lib` interface.
3. **Alerting, port 8083.** `matching/RuleBook` refreshes enabled rules from
   Postgres. `recording/AlertOutbox` records deterministic alerts, snapshots
   and cooldowns. `delivery/AlertDispatcher` leases pending alerts and retries
   outstanding channels. `alert_turns` lets a customer have one alert on its way in all
   instances, and slow receivers share half of the workers. A successful send followed by a crash can duplicate
   the notification. Check [per-customer approvals](docs/DELIVERY.md)
   before each send. Never substitute another route.
4. **Gateway, port 8080.** `SecurityConfig` protects decoded API paths before
   the SPA fallback. Enforced mode verifies Cognito ID tokens with a tenant
   claim, subject and [current membership](docs/IDENTITY.md).
   Keep `CurrentCustomer` and `RequestScope` authoritative.
   Operators must provide an auditable reason for another customer's data.
   Their scope allows GET and HEAD only. Store the access record before
   reading. `TenantJdbc` sets a transaction-local role and tenant for row
   policies. Bind the tenant in SQL too. A report states only facts about its
   customer, or about the deployment without a hint whose they are. Review any cross-tenant query with
   `DatabaseAccessTest`.
5. **Console.** `frontend/src/auth/AuthContext.tsx` verifies scope with
   `/api/v1/me`. Keep tokens out of views, clear state across tenant changes
   and cancel old requests, retries and downloads. Update TypeScript contracts,
   Java records, route tests and browser fixtures together. Preserve keyboard
   access, text alternatives, UTC windows and the strict content security policy.
6. **Collector.** `agent/collector-agent` reads MySQL `general_log`, redacts
   literals and sends batches. Hold the checkpoint until accepted rows and
   permanent rejections are accounted for and the registry has recorded the
   period. Never claim a period that was not proven. Protect both the checkpoint and
   quarantine files on persistent storage. Only MySQL collection is implemented.

## Shared data and scaling

A [separate schema job](docs/DATABASE.md) applies the shared
[Flyway migrations](shared/common-lib/src/main/resources/db/migration/).
Add the next `V<n>__<name>.sql`. Never edit an applied migration.
Rehearse a change to positions, coverage or set-aside records with
`bash docker/recovery/run.sh` and keep [the runbooks](docs/RECOVERY.md) true.
Check counter triggers, retention deletes, role permissions and row policies
together. The migration principal must be able to create and grant the tenant
role. Keep credentials and service-wide permissions out of clients.
A transaction that locks what others need must also end when its copy
[stands still](docs/DATABASE.md#a-copy-that-stands-still).

Customer conditions use the shared `Condition` parser and `RuleMatcher`.
Preserve the read-only SpEL context, method allowlist, 512-character limit,
1,000-operation budget and ban on regex matching. Test rule validation,
dry runs and actual delivery for changes to these semantics.

`EventCounts` reads rollups and partial windows. `Query.olderThan` uses time
and ID. Keep those cursors stable for tied timestamps. `EvidenceReports`
streams text or CSV from one database snapshot. `HeavyWork` limits concurrent
downloads and dry runs for all gateways together, and separately summaries,
statistics and searches that no index serves. Both limits together must stay
below the pool size of one gateway. Changes of rules are limited per gateway:
one for each customer, and half of the look-ups in total. Preserve incomplete dry-run metadata.
The browser still creates a Blob for downloads. Check database timeouts,
connection budgets, Kafka partition skew and which quotas are per instance before
making capacity claims.

## Agent skills

### Issue tracker

Use GitHub Issues in `AutidFlow/auditflow-platform`. See [issue tracker guidance](docs/agents/issue-tracker.md).

### Domain docs

AuditFlow uses one root glossary and one architecture decision log. See [domain guidance](docs/agents/domain.md).

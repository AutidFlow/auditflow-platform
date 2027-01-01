# Following an AuditFlow event

Start with a single failed sign-in. Its source supplies a stable `eventId`, a
`customerId`, `type: AUTH_EVENT` and `action: LOGIN_FAILURE`. Trace it through
the files below. A record can reach Kafka, become evidence and appear on the
dashboard without ever triggering an alert. Each step has a separate outcome.

The links point to working code. The named tests live under the same module's
`src/test/java`. [Security and operations](SECURITY.md) covers what to verify
before connecting customer systems.

## 1. Identify the source

Open [the ingestion filters](../services/ingestion-service/src/main/java/com/auditflow/ingestion/security)
and follow a `POST /api/v1/events`.

1. `RequestThreads` limits how many threads one customer and refused bodies can keep.
   `PolledHealth` answers the health probes without asking Kafka or the database each time.
   `SecurityConfig` installs the shared IP rate limiter ahead of `IngestTokenFilter`.
   Both cover the API paths of `RequestPaths.isApi`. No token is looked up elsewhere.
   `EnrollmentRegistry` checks the primary for a current customer and source
   binding. Only an explicit synthetic local profile uses `TenantTokens`.
2. [EventIngestionController](../services/ingestion-service/src/main/java/com/auditflow/ingestion/api/EventIngestionController.java)
   reserves capacity with `InFlight`. A permit covers 64 KiB and stays held while
   Kafka responds. `EventReader` accepts one JSON object up to 128 KiB, or a
   JSON array of 1–500 events up to 4 MiB at `/api/v1/events/batch`.
3. [EventIntake](../services/ingestion-service/src/main/java/com/auditflow/ingestion/intake/EventIntake.java)
   validates fields and source time, checks the customer against the token,
   redacts SQL and charges a per-tenant event quota. A different valid
   customer ID refuses the entire request before publication. An absent
   `occurredAt` defaults to arrival time. In Compose, `KafkaBacklog` reads
   enrichment's committed offsets. `SharedLimits` charges the quota and the
   room in the partition for all copies of intake, in one call of `claim_intake` from V21, and queues waiting
   customers in order. Only the synthetic local profile counts in its own process, with `LocalLimits` and `PartitionBudget`.
   The [fresh-broker configuration](../docker/throughput.yml) trades
   smaller per-partition budgets for more partitions and faster feedback.
   It retains the same aggregate target and a separate per-customer quota.
4. `EventPublisher` waits for Kafka. Then `AcceptedLedger` puts the positions
   on record for this customer, so that a report can wait for them. Only after
   both does a single valid event get 202, or a batch 200 with an accepted count
   and indexed rejections. A source must inspect that receipt. On 429 or 503, retry with the original IDs and
   timestamps. An acknowledgement can be lost after Kafka has stored a record.
   Without the ID of the raw topic, which `AcceptedLedger` reads every second,
   intake accepts nothing.

Read `IngestionApiTest`, `AcceptedEventsCanBeStoredTest`, `KafkaOutageTest`, `IntakeCopiesTest`
and [KafkaConnection](../shared/common-lib/src/main/java/com/auditflow/common/kafka/KafkaConnection.java).
The latter configures idempotent producers, acknowledgements and the record
type each consumer accepts.

## 2. Turn the event into evidence

[KafkaConsumerAdapter](../services/enrichment-service/src/main/java/com/auditflow/enrichment/adapters/KafkaConsumerAdapter.java)
receives batches from `audit-events`. It sorts processors by
`EventProcessor.order()` and sinks by Spring order.

- [RiskTable](../services/enrichment-service/src/main/java/com/auditflow/enrichment/processors/RiskTable.java)
  applies [risk.json](../services/enrichment-service/src/main/resources/risk.json).
  The highest matching risk wins, with file order breaking ties. Our failed
  sign-in becomes `MEDIUM` and gets `risk.reason = Sign-in failed`.
- `ControlClassifier` consults the common
  [control catalogue](../shared/common-lib/src/main/resources/compliance/controls.json).
  Authentication counts towards several controls, including `SOC2:CC6.1`
  and `NIST-800-53:IA-2`. The event stores its references at classification
  time. Editing the catalogue affects future processing.

The [two storage sinks](../services/enrichment-service/src/main/java/com/auditflow/enrichment/adapters)
run in a deliberate order.

| Order | Sink | Result |
| --- | --- | --- |
| 10 | `S3WriterAdapter` | `EvidenceBatch` groups a batch by tenant and UTC day. Each conditional JSONL upload records an independent V18 receipt. Occupied keys require prior confirmation of the exact bucket, key and object checksum. |
| 20 | `AuroraWriterAdapter` | One transaction commits first versions and their publication obligations. It also records restricted references for changed submissions and replays in new objects. |

Only the first committed version of a `(customer_id, event_id)` pair enters
`event_publications`. Each pending batch holds the same minimized UTF-8
lines written to evidence, in customer order. The raw-topic offset can
advance before the publisher receives a Kafka acknowledgement.
`PublicationPublisher` asks `PublicationQueue` for a lease, then the queue
checks the canonical references and passes the exact lines to `EnrichedTopicSink`.
The active claim settles after Kafka acknowledges the batch. `PublicationGate`
stops reading a raw partition when `PublicationBacklog` finds [too many stored
events waiting](PUBLICATION.md#how-much-may-wait). Follow the
[canonical event contract](DATABASE.md#canonical-event-upgrade) to compare
inputs and the [publication guide](PUBLICATION.md) to inspect recovery.

`EvidenceSink` lets both storage adapters reuse one serialization and set
of digests per attempt. A retry of a smaller batch builds fresh evidence.
The V8 insert trigger groups repeated control inputs by customer and UTC
hour before expanding dimensions. User and resource counts remain daily.

A failed batch can be retried in smaller groups to isolate one bad event.
A partial success can leave the same event in two evidence objects. The
database row points to one. After retries, the listener's error handler
sets a failed record aside: a dead letter on `audit-events.DLT` and a receipt
in `set_aside_events`. During a database outage it holds the offset instead.
`Replay` puts one customer's dead letters back, for enrichment or alerting.

`ProcessingProgress` stores how far each raw partition is complete, in the
transaction that stores the events, and resumes from there.
`ProcessingConfirmer` gives operators the time through which everything accepted
is accounted for, and sweeps settled entries from the ledger. `RawTopic` knows
the ID of the topic, and nothing is stored from another one of the same name.
It also asks the broker whether its log still holds what was stored. Reports
wait for that answer.
See [resuming from storage](PUBLICATION.md#resuming-from-storage)
and `ProcessingRecoveryIntegrationTest`.

Read `RiskTableTest`, `ControlCatalogueTest`, `EvidenceBatchTest`,
`AuroraWriterAdapterIntegrationTest` and `EnrichmentPipelineIntegrationTest`.

## 3. Decide who should hear about it

In [matching](../services/alerting-service/src/main/java/com/auditflow/alerting/matching),
`RuleBook` loads enabled
rules from Postgres and refreshes every 30 seconds by default. A failed initial
load stops startup. A failed refresh leaves the last successful set active.

A rule for `AUTH_EVENT`, a minimum risk of `MEDIUM` and the condition
`action == 'LOGIN_FAILURE'` matches our example. The gateway uses the same
[RuleMatcher and Condition](../shared/common-lib/src/main/java/com/auditflow/common/rules)
for validation and dry runs. See `ConditionTest` for the allowed operations,
limits and unavailable expressions.

[EnrichedEventListener](../services/alerting-service/src/main/java/com/auditflow/alerting/recording/EnrichedEventListener.java)
records matches through `AlertOutbox`. The tenant, rule and event determine
the alert ID. `Match` checks the event and rule owner. A trigger from V19 checks ownership
again in Postgres. V17 requires a matching canonical digest and records
the original evidence reference. History retains the rule name and configured channels
even after rule deletion. A match during the cooldown can be `SUPPRESSED`.

[AlertDispatcher](../services/alerting-service/src/main/java/com/auditflow/alerting/delivery/AlertDispatcher.java)
leases pending alerts from the database, one for each customer at a time in all instances.
Customers whose receiver is slow [share half of the workers](DELIVERY.md#fairness-between-customers).
It records which channels succeeded and retries outstanding deliveries. Each attempt requires a current
[customer destination approval](DELIVERY.md). A crash between an external send and
settlement can send the same message twice. Inspect `delivery`,
`notified_channels`, `failures` and `delivered_at` in `alert_history` when investigating a
missed notification.

Read `RuleBookTest`, `AlertOutboxTest`, `AlertDispatcherTest`, `FairDeliveryTest`,
`DestinationsTest` and `AlertingEndToEndTest`.

## 4. Read a customer's data

The [gateway](../services/api-gateway-service/src/main/java/com/auditflow/gateway)
serves the React bundle and all console APIs. Start with `security/SecurityConfig`,
`CurrentCustomer` and `controllers/RequestScope`. The authenticated identity
selects the customer. `security/IdentityGrants` confirms the current assignment
on the primary. `security/Roles` maps one customer group to permissions.
`RequestScope.requireOwn` checks those permissions before rule changes, previews
and report exports. An operator viewing another tenant needs an explicit
reason. `data/AccessLog` records that access before the read proceeds.
The [role matrix](SECURITY.md#who-can-do-what) covers assignment and defaults.

`data/TenantJdbc` opens a transaction, switches to a restricted Postgres role
and sets the tenant locally. Repositories still bind the customer in SQL.
Read the [Flyway migrations](../shared/common-lib/src/main/resources/db/migration)
alongside the code. The [migration job](DATABASE.md) owns the schema.
The gateway, ingestion, enrichment and alerting each use a separate runtime role.
Add a new migration for any change to an applied version.

| Question | Where to look |
| --- | --- |
| What happened just before this event? | `AuditLogRepository` and `Query.olderThan` order by time and ID, as the indexes do. So a page reads only its own rows, also among many events of one instant. Event, alert and access-log lists use the last ID as a cursor. |
| Why was that alert raised? | `AlertHistoryRepository` joins the source event by tenant, event ID, evidence key and digest. Alerts can outlive purged events. |
| Did the rule change? | `AlertRuleRepository` writes the change and the access entry in one transaction. `RuleDryRun` limits evaluation and returns a completeness flag. |
| How busy was this period? | `StatsRepository` combines alerts and `EventCounts`. V3 triggers maintain hourly and daily counters. Partial buckets use actual events. |
| Which events support this report? | `reports/EvidenceReports` reads one database snapshot and streams text or CSV through a cursor. A download whose lines disagree with its totals breaks off. So does one that takes too long. `HeavyWork` bounds concurrent downloads and dry runs of all gateways together, and separately report summaries, statistics and searches that no index serves. |
| Was the period fully collected? | `reports/Coverage` assesses the coverage ledger in the same snapshot. |
| What can support staff see? | `OperatorController` and `OperatorRepository` show cross-tenant totals. `AccessLogController` lists actions for one customer. |

Read `CognitoJwtAuthTest`, `RequestScopeTest`, `TenantJdbcTest`,
`DatabaseAccessTest`, `AccessLogTest`, `EventCountsTest`,
`ReportCoverageTest` and `ReportControllerTest`. The last one includes an
interrupted download.

### What a report can prove

Every summary, text file and CSV carries one status for its period.

- **Complete** needs at least one enrolled source, and proven coverage from
  the start to the end by every source active in the period. Everything
  that this customer was told is accepted must be stored, with nothing set
  aside, lost, left out or expired.
- **Incomplete** means that there is a known reason why activity may be missing,
  or be listed in another period. It does not prove a loss. The reason can be a
  gap that touches the period, a record of this customer that was set aside
  and never stored, an accepted event that was lost, one that is left out
  because another event has the same ID, a start before the retention horizon,
  or accepted records that expired, were on a queue that was replaced or could not
  be read, and that [nobody can assign](SECURITY.md#what-a-loss-tells-other-customers).
- **Unverified** is everything else. A source that pushes through the API
  cannot prove continuity. Nor can a source that never started, or was enrolled
  or retired during the period. An accepted event that is not stored yet
  leaves its period unverified too. So does a damaged record of this customer
  without a known time that arrived after the period, or up to five minutes
  before it.

A source counts as active from its enrollment, or from its earliest event if
that is from before. One that delivers something old makes that old period
unverified, or needs coverage for it.

A window that ends now is normally unverified, because collection runs a little
behind. `confirmedThrough` says how far the period is confirmed without a
break. `pendingCount` and `lostCount` are upper bounds. Intake records
events in the groups in which they arrived, and a group that reaches into the
period counts as a whole.

A set-aside record counts as resolved when an event of the same customer, ID and
content is stored or retired. If it was left out as a conflict, it counts there.
Content is compared by its digest. Where a digest is missing, as on an event
from before version 16, the time has to be the same, or before the horizon for
a retired ID. The receipt of a damaged record names no event, so it never counts
as resolved. Whose it is comes from the ledger of accepted events and never from
the key of the record. When two submissions share an ID, the first one is stored
and the other is in `event_conflicts` only. `conflictCount` says how many
versions were left out. An exact repetition is not one.

Lists stop at 50 sources, 20 gaps per source and 20 interruptions. The `gaps`
cell of a CSV has at most 100 gaps over all sources, because a spreadsheet cuts
a long cell. The text report lists more. The counts
beside them and the status cover all of them. The text report states the
coverage before the lines and the status again at the end.

The first data line of a CSV is about the period and the rest are events. The
column `record` says `coverage` or `event`, so a period without events has one line.

| Columns | `coverage` line | `event` lines |
| --- | --- | --- |
| `occurred_at` to `source_id` | Empty | The event |
| `coverage_status` | Status of the period | The same |
| `confirmed_through` | How far the period is confirmed, empty if it is not | Empty |
| `gap_count`, `gaps` | The number of all gaps, and up to 100 of them with their source, times and reason | Empty |
| `set_aside`, `set_aside_undated` | Events that could not be processed, and those without a known time that may belong to the period | Empty |
| `pending`, `lost` | Accepted and not stored yet, and lost, at most | Empty |
| `conflicts`, `conflicts_undated` | Left out because of a shared ID, and those without a known time that may belong to the period | Empty |
| `expired_before`, `interruptions` | How far retention reaches in, and what was lost that nobody can assign | Empty |

An incomplete or unverified CSV also says so in its file name. A text report
says so only in its content.

[The recovery runbooks](RECOVERY.md) cover what makes a period incomplete and what can still be recovered.

## 5. Follow the browser request

Start in [frontend/src](../frontend/src). `auth/AuthContext.tsx` reads public
configuration and verifies the active identity with `/api/v1/me`. The response
keeps identity roles separate from permissions in the current view.
`auth/access.ts` controls previews, editing and downloads. In enforced mode,
`auth/oidc.ts` runs the authorization code flow with PKCE. See
`test/TokenRenewal.test.tsx` for how the console handles a change of role
before a pending edit.
`api/client.ts` provides typed requests, handles 401 and 429 responses and
cancels outstanding requests when the active scope changes. Compare its
`api/types.ts` contracts with the gateway's Java records.

The pages join that API to the dashboard, audit logs, alerts, rules, reports
and operator views. The tests under [src/test](../frontend/src/test) exercise
interactions at the HTTP boundary. They complement the gateway tests against
the real database.

## 6. Trace a database source

The [MySQL agent](../agent/collector-agent/src/main/java/com/auditflow/agent)
is an optional producer. `AgentRunner` polls `MySqlGeneralLogCollector`,
which reads `mysql.general_log` and checks the last row at its saved position.
`LogInterpreter` and `StatementClassifier` turn log rows into events.
[SqlRedactor](../shared/common-lib/src/main/java/com/auditflow/common/sql/SqlRedactor.java)
handles SQL before delivery. `IngestionPublisher` posts batches and checks
the receipt. It quarantines the allowed redacted fields on permanent refusal.
[Enrollment](SOURCES.md) pins the customer, source and verified server
identity before the agent can advance its checkpoint.
After successful handling, the collector claims the period it delivered at
`/api/v1/source/coverage` and then commits its position to `CheckpointStore`,
together with the logins that later activity can still prove. That adds a
separate `LOGIN_SUCCESS`.
`CollectedPage` holds one page of the log and says which period it proves.
Without a checkpoint it asks there whether this is a first enrollment, which
starts at the current end of the log by default, or a loss, which replays the
retained log from 28 hours before the last confirmed time.
See [coverage](SOURCES.md#coverage).

Read `CoverageTest`, `StatementClassifierDifferentialTest`, `MySqlGeneralLogCollectorIntegrationTest`, `CheckpointStoreTest`,
`SqlRedactorTest` and `IngestionPublisherTest`.

## 7. Verify the assembled system

[Compose](../docker-compose.yml) starts Kafka, Postgres and a local S3-compatible
server. The `app` profile adds the services. The `demo` profile adds fictional
history, live events and an example MySQL source. [The smoke test](../docker/smoke.sh)
runs a separate Compose project and checks the application images end to end.
The [build workflow](../.github/workflows/build.yml) also runs Maven and console
tests. Check skipped-test counts. Testcontainers classes can skip when Docker
is unavailable.

[The recovery drills](RECOVERY.md) stop a worker, lose a checkpoint, replace a
source log, set events aside, restore the database, damage two records, let one
customer's events expire and date a session in another time zone. They compare what senders were
told with what is stored after each one.

For a larger test, [run the isolated workload](../docker/stress/README.md).
Follow one shared ID such as `evt-0` through each customer. Compare the
customer-specific user, resource, evidence key and alert. A successful
intake receipt precedes the corresponding dashboard count. [Supported load](CAPACITY.md) says by how much at the agreed load.
Check consumer lag and reconcile the stored data after both consumers drain.

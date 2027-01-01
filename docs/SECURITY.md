# AuditFlow security and operations

**Keep real customer data out of the local demo.** Compose publishes ports on
loopback. Its credentials are public, its explicit local gateway profile accepts caller-selected
identities, and its local storage provides no assurance of production retention.
Use fictional data, a fresh Compose project and a clean environment without
real webhook URLs, tokens or cloud credentials.

This document describes the application and its expectations of a deployment.
The infrastructure, identity provider, secret store and backup policies are
managed outside this repository. Check their effective settings before use.

## Who can do what

| Principal | Authority | Scope |
| --- | --- | --- |
| Event source | `X-Audit-Token` resolved by ingestion | Submit events for the bound tenant. |
| Customer Auditor | `customer-auditors` with a current matching membership | Read this customer's events, alerts, rules, report summaries and access history. |
| Customer Analyst | `customer-analysts` | Auditor reads plus rule validation, dry runs and evidence downloads. |
| Customer Admin | `customer-admins` | Analyst actions plus creating, editing, enabling, disabling and deleting this customer's rules. |
| Platform operator | `operators` | See platform aggregates and the customer directory. Read another customer's records with a logged reason. No previews, exports or changes in that view. |
| Pipeline workers | Kafka, object store and database service credentials | Process data across tenants. Keep these credentials out of the console and collector. |
| MySQL agent | A source database account and one tenant's ingestion token | Read the configured source log and send events to ingestion. |

Assign one customer group per person in the identity provider. The gateway
uses exact, case-sensitive names in the verified ID token's `cognito:groups`
list. The verified `custom:customer_id` sets the home customer. Unrelated
groups are ignored. A missing, malformed or ambiguous customer role grants
no customer access. Platform authority is independent. Customer Admins
cannot assign groups or change their home customer.

Follow [identity provisioning and withdrawal](IDENTITY.md) before upgrading.
The primary database must confirm the signed subject, tenant, role, grant
revision and authentication time on each request. A committed withdrawal
invalidates the old authority across replicas. Identity-provider propagation
before that commit and requests already authorized are separate windows.
Changing scope or losing access ends the previous console session and
discards pending actions. Audit log CSV export checks the current grant again
before creating a file from loaded rows. The console discards late approvals
after navigation or a filter change. Grant withdrawal cannot retract data
already delivered. Run the [local isolation test](../docker/security/README.md)
to exercise these checks with the enrolled collector and delivery receivers.

`roles` contains `USER`, a customer role when granted and optionally `OPERATOR`.
`permissions` lists the actions allowed in the current view. Admins have
`PREVIEW_RULES`, `EXPORT_REPORTS` and `MANAGE_RULES`. Analysts have the first
two. Auditors and operators viewing another customer have an empty list.
The gateway checks these actions on every request. Local development alone
accepts `X-Roles` such as `analyst,operator` and trusts `X-Customer-Id`.

Treat all read access as sensitive. Users who can view individual records
can copy them or page through the API. Download controls restrict the
report endpoint and console export tools. They cannot prevent copying
records a user is authorized to read.

### Shared synthetic demo

The [guest stack](../docker/share/README.md) uses its own database. Its
password gate selects Analyst at the root and Auditor under `/auditor/`.
Both views share a credential, so the Auditor link does not limit a person
who knows the password to Auditor permissions. The gateway's `guest`
profile accepts only these two views and fixes the customer to
`helios-payments`. The gate strips incoming identity headers. Keep the
gateway port private because the gate authenticates visitors. Restrictive
database policies also limit tenant reads and revoke rule changes.

## Settings to verify before accepting traffic

1. **Run [the migration job](DATABASE.md) first.** Default gateway and
   intake modes require verified identities. Only the explicit, isolated
   `local` profile accepts synthetic identity headers and static intake
   credentials. Use `guest` only on the isolated password-gated snapshot.
   Restrict service ports, health endpoints and Kafka to authorized networks.
2. **Configure the gateway.** Set `COGNITO_ISSUER_URI`, `COGNITO_CLIENT_ID` and
   `COGNITO_HOSTED_UI_DOMAIN` for the intended environment. Use HTTPS origins
   under your control. Leave `COGNITO_JWK_SET_URI` unset to derive it from the
   issuer unless a trusted alternative is required. Keep subjects stable and
   prevent users from writing `custom:customer_id` or assigning their own
   groups. The gateway verifies signature, issuer, expiry, audience, token use,
   tenant and subject. The public console config contains no client secret.
3. **Protect ingestion.** Follow [source enrollment](SOURCES.md).
   Verify exclusive source ownership, generate a credential bound to that
   source, provision the collector and confirm the binding at intake. Use
   authenticated, encrypted connections. Never share or reuse credentials.
4. **Check the edge.** Terminate TLS at a trusted edge and protect every
   internal hop. The AWS gateway rate limiter reads `X-Client-IP`. The proxy
   must overwrite this header with its observed address and prevent direct
   access to the origin. Keep request and response bodies, authentication
   headers, OIDC callback parameters, operator reasons and search terms out
   of proxy logs. Bypass shared caches for the API and callback.
5. **Isolate storage.** Use verified TLS for database connections and limit
   Kafka permissions by producer, consumer group and topic. The AWS profile
   uses MSK IAM. Treat the raw, enriched and dead-letter topics as customer
   data. Confirm bucket versioning, encryption, Object Lock, retention and
   writer permissions separately. The application cannot establish these
   controls by naming a bucket.
6. **Review every destination.** Use [delivery approvals](DELIVERY.md)
   for the exact Slack webhook or email recipient list per customer.
   A missing approval blocks sending. Log-only mode disables sending.
   Keep the trusted HTTPS console origin separate from customer input.

## Tenant isolation and access records

The [gateway security chain](../services/api-gateway-service/src/main/java/com/auditflow/gateway/security/SecurityConfig.java)
ignores dev identity headers in enforced mode. An operator requesting another
customer supplies one `X-Acting-Customer-Id` and one `X-Acting-Reason` header.
The reason is percent-encoded UTF-8, up to 200 characters after decoding and
normalization. Use a short ticket reference. The customer sees this text.
Only ordinary GET and HEAD reads are permitted in that scope. The gateway
rejects report downloads even when the caller is an Admin at home.

[RequestScope](../services/api-gateway-service/src/main/java/com/auditflow/gateway/controllers/RequestScope.java)
writes the access record before returning another customer's ID. If logging
fails, access fails. Repeated views of the same path by the same operator for
the same reason within a UTC hour share one entry and a count. Report downloads
are recorded when requested, even if the transfer later fails. Rule changes
and their history commit together. The customer sees a generic operator name.
The database retains the actual subject and may hold an email or username.
Ordinary reads by a customer's own users fall outside this access log.

[TenantJdbc](../services/api-gateway-service/src/main/java/com/auditflow/gateway/data/TenantJdbc.java)
uses the `auditflow_tenant` role and a transaction-local customer setting.
Repository queries also bind the customer ID. The
[row policies](../shared/common-lib/src/main/resources/db/migration/V4__tenant_isolation.sql)
limit damage from a missing filter. The runtime login owns no tables.
The gateway uses narrow functions for grant checks, support records and
platform aggregates. Test with the real service roles whenever changing
policies. A custom PostgreSQL setting is writable by a session. Only bind
a verified customer through the trusted gateway. These policies guard
against missing filters and pooled state, not arbitrary control of that process.

### Check ownership before upgrading to V7

Run this count as a database owner on an existing V6 database. A restricted
tenant session can hide mismatches. Keep identifiers out of the output.

```sql
SELECT count(*) AS mismatched_rules
FROM alert_history h
LEFT JOIN alert_rules r ON r.customer_id = h.customer_id AND r.rule_id = h.rule_id
WHERE h.rule_id IS NOT NULL AND r.rule_id IS NULL;
```

Stop the upgrade and investigate any nonzero result. Preserve the original
records. [V7](../shared/common-lib/src/main/resources/db/migration/V7__alert_rule_ownership.sql)
validates every live reference by customer and rule together. It fails on a
mismatch. From V7 to V18, deleting a rule clears only the rule ID, preserving the historical
owner and snapshot. From [V19](DATABASE.md#tables) on the ID stays too, so do not run this count there: it
finds the alerts of deleted rules. This syntax needs PostgreSQL 15 or later. The local
stack uses 16. Plan for the table locks during constraint validation.

## Data handling and retention

- **Minimize before sending.** The agent and ingestion redact SQL literals.
  Standalone `TRUE`, `FALSE` and `NULL` all become `?`, even in `IS NULL`.
  This hides both boolean choices and explicit missing values. An odd
  number of backslashes before a matching quote can change where a string
  ends. Even a complete-looking query can be a truncated log in another
  session mode. The agent, intake and replay replace that string and the
  rest of the query with `?`. Later clauses can therefore be missing.
  The MySQL collector still checks the original log row for possible
  exports and audit configuration changes. A semicolon can start a new
  statement with a different verb. Words in withheld literals or comments
  can trigger this conservative classification. Only the redacted query
  and a known action leave the classifier with the event type.
  When the SQL dialect is unknown, intake and replay retain only text
  both readings identify as code. PostgreSQL dollar strings or nested
  comments can hide the opening quote of a MySQL value. The redacted
  query may therefore omit part of the statement, including parameters.
  The MySQL agent reads executable comments as SQL before delivery.
  For unknown dialects, intake and replay replace everything from an
  executable comment opener (`/*!` or `/*M!`) onward with `?`. An apparent
  comment terminator can be part of a quoted value.
  SQL identifiers, IDs, resources, actions and user agents may still identify
  people. Never send passwords, tokens or unnecessary personal data. Intake
  rejects nonempty `rawLog` values. Replay and dead-letter handling
  remove excluded fields. Keep historical records protected separately.
- **Coordinate changes to SQL redaction.** Pause intake and collectors,
  drain outstanding publications and alert processing, and reconcile the
  backlog before switching versions. Reapplying stricter rules can change
  evidence bytes and digests. Keep historical objects and references intact.
  If a replay no longer matches, withhold it for reconciliation. Never
  attach a different digest to an earlier alert.
- **Read the coverage before the evidence.** A report without an event does
  not prove that nothing happened unless its coverage is complete. The status
  names only the customer's own sources and records. It counts what intake
  accepted from this customer and storage does not have, and what was left out
  because another event has the same ID. What the deployment lost is stated to
  every customer alike, to the UTC day and without saying whose it was. A
  record that nobody was told about changes no report. A download whose lines disagree with its totals fails.
- **Treat exports as sensitive.** Reports can include user IDs, resources and
  IP addresses. Restrict download locations and delete copies according to
  the customer's retention policy. Alert messages omit the query, resource,
  IP address and user ID but include the customer ID, rule name and event
  action. Keep those labels free of sensitive values.
- **Protect the browser.** The console keeps OIDC state in per-tab session
  storage. Same-origin scripts can access it. Keep the
  [content security policy](../services/api-gateway-service/src/main/java/com/auditflow/gateway/security/ConsoleCsp.java)
  restrictive and serve reviewed assets locally. The default console idle
  timeout is 30 minutes with authentication enabled. Browser sign-out cannot
  alone invalidate a copied bearer token. Revoke its grant if exposed. An expired
  session drops the investigation filters on return to sign-in. URLs in
  browser history and copied links may still include user or event IDs.
  Keep customer work in separate browser profiles on shared devices.
- **Protect the collector.** Use a dedicated MySQL instance per customer.
  The collector assigns every captured event from the server-wide general
  log to one customer, even when the connection URL selects a single schema.
  Use a dedicated account with SELECT on
  `mysql.general_log`, a persistent checkpoint and an HTTPS ingestion URL.
  Restrict access to the original MySQL log and the agent volume. Permanently
  refused events retain the redacted submission in
  `<checkpoint>.quarantine.jsonl`. Treat that file as customer data. A full 10 MiB quarantine or a write failure holds the
  checkpoint and requires intervention.
- **Separate retention policies.** By default, Kafka topics retain seven
  days and the enrichment purge removes event metadata older than 400 days.
  Align `audit.ingestion.max-age` with `audit.retention.days`. Event deletion
  adjusts counters. Pending publications delay removal. The purge keeps
  restricted identity and digest references to prevent ID reuse. Protect
  [publication receipts, quarantine and replay references](DATABASE.md#canonical-event-upgrade)
  separately from alert history, access logs, S3 evidence, backups and
  downloaded files. Define retention for each.

## Verification and incident response

Use synthetic tenants for checks. Verify the running deployment rejects a
missing or invalid token, refuses a mismatched ingestion tenant and prevents
a user reading another customer's records. Confirm operator reads require a
reason, leave an entry and cannot change a rule in that scope. Test delivery
with approved non-production destinations. Check the gateway and ingestion
`SecurityConfigTest` classes, `CognitoJwtAuthTest`, `TenantJdbcTest`,
`RuntimePrivilegesTest`, `AccessLogTest`, `SourceEnrollmentTest`,
`IngestionApiTest` and `AlertingEndToEndTest`. A skipped
Testcontainers suite leaves the corresponding integration checks unverified.

The [Docker isolation test](../docker/stress/README.md) covers signed test
identities, overlapping IDs, rejected writes, operator access receipts,
dashboard totals, evidence hashes and exports. Its `--10m` preset uses 32
synthetic customers and checks all 992 directed customer pairs.
The `--10m-100` preset tests all 9,900 directed pairs across 100 customers.
The fixture supplies each signed reader only the synthetic user tokens it
needs. Readers receive no signing key and have no evidence volume mounted.

Monitor consumer lag, dead-letter arrivals, conflicting event IDs, pending publications,
oldest unsettled publication age, pending
notifications, [the age of the oldest one that waits](DELIVERY.md#are-alerts-late) and failed deliveries. These limits hold for all instances of a service together: a customer's event rate
and the room for waiting events [in intake](#limits-that-copies-of-intake-share), the stored events that
[wait for publication](PUBLICATION.md#how-much-may-wait), and [one alert on its way](DELIVERY.md#fairness-between-customers)
for each customer, and what is expensive to read in the gateway. Other quotas and concurrency limits apply per instance.
All pools together have to fit into [what the database accepts](DATABASE.md#connections).

On all gateways together a customer gets one download, one dry run and two look-ups at a time.
Look-ups are report summaries, the dashboard's statistics, and lists of events or
alerts with a filter that no index serves: text, type, risk, anomaly or delivery.
Lists of events by person and period, of alerts by rule and period, and of access records have no such limit.
An index has them in the order of the list, down to the ID, so a page reads a few hundred rows
even if all events of a customer have the same time. All customers together get
`audit.database.heavy-requests` (3) of the first two and
`audit.database.look-ups` (4) of the others. The gateway does not start unless
both together are fewer than `AUDIT_DATABASE_POOL` (10). With fewer than three `heavy-requests` one
customer can take them all, with a download and a dry run. More of them can delay intake if the database has
[little memory](DATABASE.md#memory).

A list that needs one of the look-ups is read in the order of the index too, and ends when its page is full. If hardly anything matches,
it reads the whole period, until the time limit of a statement.

The transaction that does the work claims a place in the database first, with advisory locks. It never waits for one.
**If a gateway dies, its places are free** when its transactions end. That takes about a second if the process is gone, and
at most 40 seconds if the whole machine is, or if it stands still: 10 for a statement and 30 without a new one. If the places cannot be
counted, large requests get 503 and all others go on.

A change of a rule can wait until alerting has recorded a batch, up to the 10 seconds of a statement. It keeps a connection
for that time. So **each gateway** lets one change per customer and two of all customers wait like that, which is half of its look-ups.
They take the places of look-ups there, so the other half and three more connections are always left for reads. The next change waits
up to a second for its turn, without a connection. Alerting that [stands still](DATABASE.md#a-copy-that-stands-still) while
it records can keep a rule for longer than those 10 seconds, but not for more than 15. The change then fails and can be repeated. Every gateway counts these for itself, because they
can only use up its own pool.

**A download ends after 10 minutes** (`audit.database.report-timeout`), however slowly it is read, and after 20 seconds in which
its reader takes nothing. The gateway then cuts the connection without the end of the answer. The browser
reports a failed download, and the console saves nothing. The connection to the database and the place are
free at that moment, also if the reader still has the last part of the answer to fetch. The
access log keeps the entry, because part of the report has left.

Beyond a limit a request
gets 429, and the console asks once more after two seconds. The answer is the same
whether the customer's own limit was reached or the one for all. Only the metric
`auditflow.gateway.refused` tells them apart, with the tag `limit`: `customer`, `shared`, or `unavailable` if
the places could not be counted. The last one needs an alarm. The gateway does not export its metrics to
CloudWatch yet, unlike the three other services, so add an export first. Because the
limits are fixed, a customer can still draw conclusions from its own 429s. If it has
nothing under way, others fill all the room at that moment. With the default limits
they are at least two. If it does have something under way, it can also work out
roughly how many requests the others have, on all gateways. And it knows whether those are look-ups, or
downloads and dry runs. It cannot tell who the others are or what they ask for. Never
infer complete delivery from a green liveness probe. Create alarms for
`auditflow.enrichment.unattributed`, `auditflow.alerting.unattributed`,
`auditflow.enrichment.disputed`, `auditflow.enrichment.topic.replaced`,
`auditflow.enrichment.log.lost` and
`auditflow.enrichment.publication.unverified`. Each one means that somebody has to act:
on [a damaged or disputed record](RECOVERY.md#damaged-records),
[a replaced topic](PUBLICATION.md#a-recreated-raw-topic),
[a lost log](PUBLICATION.md#a-raw-topic-that-lost-its-log) or
[a batch that failed its check](PUBLICATION.md#a-batch-that-fails-its-check).
While the last one is above zero, `auditflow.enrichment.publication.blocked` and `blocked.oldest` show what waits behind such a batch.
Create one for `auditflow.enrichment.publication.held` too, because the consumer lag
does not show a partition that [waits for publication](PUBLICATION.md#how-much-may-wait), and one for a high
`auditflow.alerting.oldest`, which shows [alerts that are late](DELIVERY.md#are-alerts-late).

Customers share raw partitions, so a backlog from one of them can delay the
events of another. That includes a customer with [too many stored events that wait for
publication](PUBLICATION.md#how-much-may-wait): its partition is not read any further. A customer whose stored evidence
[failed its check](PUBLICATION.md#a-batch-that-fails-its-check) has much more room, but not without end. Customers
on other partitions are not affected, and one customer can take at most a fifth of
the room for waiting events by default. A customer whose events wait sees them as not stored yet in
a report. That says something about the customer's own data only. The time
through which the deployment has stored everything is closed to customers.

### What a loss tells other customers

Normally nothing. Intake records whose event is at which position before it
answers, so events that expire, were on a replaced topic or on a log that the
broker lost, or cannot be read are reported to the customers who sent them. No other
report changes. For a record that cannot be read, only this ledger names a customer. Its
key can be damaged too, and is never used.

The exception is a loss that the ledger cannot rule out for anybody. Then every
customer is told that records may be missing, and no report on a period that begins
no later than the end of that UTC day is complete. Otherwise one would say complete without proof. This
happens in four cases:

- Events from before this ledger, or that a restored ledger has forgotten, have
  expired or were on a replaced topic.
- A record from before this ledger, that a restored ledger has forgotten, or that
  was read before the first entry of its partition, [is damaged](RECOVERY.md#damaged-records).
  So is one that was set aside shortly before the backup that was restored, or that nobody
  had read by then, also if its receipt names a customer: a claim of another one can be
  newer than the backup.
- A topic is [replaced](PUBLICATION.md#a-recreated-raw-topic) and one of its partitions never got an accepted event.
  Nothing shows since when the ledger covers that partition, so this also
  happens **without any loss**. It is likely with few customers.
- The broker [lost the log](PUBLICATION.md#a-raw-topic-that-lost-its-log) of a
  partition before enrichment had stored anything there that the ledger knows.

Until the owner accepts a lost log, new events only stay pending, and only the
customers who sent them see that. One loss can stay hidden: that of records which
enrichment had not reached yet, on a topic that kept its ID. The runbook says
what to do after one.

The entry names nobody: it has a reason and the end of a UTC day, and no
customer, count, position or time of arrival. Losses for the same reason on one
day are one entry. A customer learns that the deployment may have lost something
by that day, and not whose it was, or how much.

The ledger is as good as the login of intake. A source's credential cannot make
it reach further back than it did, so it cannot take such an entry away from the
others. But whoever holds the ingestion login itself decides what the ledger
says. It can make the first entry of a partition, and it can leave entries out. It can
also name the position of another customer's record. It learns nothing of the record. If that is damaged, the false
claim can get the receipt. The true claim then stays pending as
[disputed](RECOVERY.md#damaged-records) instead of getting lost. A restore forgets every
claim that is newer than the backup, and with it an open dispute, also one about a record that is not
damaged. Only the [saved list](RECOVERY.md#5-database-lost-restore-from-a-backup) puts that on record again. For a damaged
record everybody is told that it may be theirs if it was set aside
in the last hour before the backup (`forget_ledger()` does that) or is read after the restore, however
many claims on it are left. A claim is still forgotten in silence if it came more than an hour after the
receipt, and after the backup. Intake makes a true one within seconds, unless the broker had lost its log and
gave the position out again. For that the runbook has [a step of its own](RECOVERY.md#5-database-lost-restore-from-a-backup).

### Partitions

Check partition assignments as well as lag. A consumer assigned just one
partition can report zero lag while five partitions are unattended. On a
fresh cluster, let the upstream services declare the topics with retention
and six partitions. If topic administration is disabled, provision all four
topics explicitly before startup. The [local test](../docker/stress/run.sh)
starts alerting first and verifies both consumer groups before ingestion.

### Manage a growing queue

[Supported load](CAPACITY.md) has the load that was measured, its limits and the settings that it needs.

Base Compose runs six enrichment workers, one per partition. The service default
outside Compose remains two workers per instance. Each worker needs space
for a batch, an evidence write and a database connection. Count all replicas
before changing concurrency. Preserve the customer routing key and the order
of the evidence, database and enriched-topic writes.

The opt-in [throughput overlay](../docker/throughput.yml) is for a **fresh
local broker**. It declares 24 raw partitions and 24 raw dead-letter
partitions. The enriched topic and its dead-letter topic keep six each.
Eight workers process up to 1,000 records per poll. The HTTP maximum
remains 500. Check memory with representative payload sizes before
selecting larger polls. The stress fixture uses small synthetic records.

Do not apply the overlay to a running six-partition deployment. Changing
the partition count can move a customer's future events ahead of earlier
ones. Plan a controlled cutover with intake paused, consumers drained
and offsets, evidence, rule ownership and alert counts reconciled first.
Keep the original topics available for recovery.

Enrichment also [limits the stored events that wait for
publication](PUBLICATION.md#how-much-may-wait). At a limit it stops reading a raw partition. The
backlog then grows there, and the feedback loop below refuses new batches.
Without that loop only the retention of the raw topic ends its growth.

In this overlay the per-customer sustained rate is 6,000 events/s, with a
20,000-event burst. The normal setting is
2,000/s. For the overlay only, the sampler waits 100 ms between checks
and allows 2,000 outstanding records per partition. Both configurations
allow 48,000 records in aggregate, whatever the number of ingestion replicas.

Compose sets `AUDIT_INGESTION_BACKLOG_ENABLED=true`. Elsewhere the feedback
loop is opt-in. Verify that the ingestion identity can read topic metadata,
earliest and latest offsets, and committed offsets for the configured
`audit.ingestion.backlog.group` (default `enrichment-service`). It never
joins that group. Keep the producer's default UTF-8 keyed partitioning.

By default the service waits 250 ms after the previous check ends.
It reads the committed offsets before requesting end offsets so that a
new commit cannot appear to be past the end of a stale snapshot.
`audit.ingestion.backlog.max-per-partition` defaults to 8,000 records and
must cover a full 500-event batch. Once capacity runs out, batches wait up
to two seconds in arrival order. Each customer can have one batch waiting.
Queue limits also reserve request memory for unrelated work.

#### Limits that copies of intake share

Copies count two things together, in the database that every request needs anyway. So a
further copy adds capacity and no allowance.

- **The event rate of a customer**, `audit.ingestion.tenant-rate-limit`. Only admitted events are charged.
- **The room for waiting events in a partition**, with one queue for all copies. Lag in Kafka is the same for every
  copy. What a reading of it can miss is what copies were sending meanwhile, so each batch claims its
  room first. The claim counts until a reading that began after the batch was sent.

This costs each event request one more statement. A batch that has to wait asks again after every reading.
The tables are unlogged, so it does not wait for the disk.

- **If the copies cannot count together, nothing gets in.** Without an answer of the database the source gets 503, and without
  a reading from the last ten seconds 429.
- **A copy that starts** has the same limits as the others at once. Until its first reading it refuses events.
- **A copy that stops** finishes its requests and gives back what it claimed.
- **A copy that is killed** renews its claims no more. The room it had claimed is free three seconds later at
  most, once Kafka has been read again. Until then the rest of the room stays open. A batch that waited there loses its place within a second.
- **A limit can be exceeded in three cases.** A copy that stands still for more than three seconds, or cannot reach the
  database for that long, can still send what it had claimed. Events of a request that Kafka did not acknowledge in time
  can arrive later. And if PostgreSQL crashes or fails over, the counts are lost: each customer has its whole burst
  once more, and batches on their way are not counted.
- **How exact this is.** Apart from these three cases no number of copies admits more than the limits. At the same offered load, and
  while events are stored as fast, two or three copies admit between 90% and 110% of what one copy admits. A copy more can therefore cost
  or gain a little within the limits, because the readings and the waiting batches meet at other moments. `IntakeCopiesTest` checks both.
- While copies of a release before V21 still run, each of them counts for itself. Stop them before you rely on the limits.
- The synthetic `local` profile has no database and counts in its own process. Run one copy there.

The other limits of intake stay with each copy. They protect its own memory, threads and connections, and another
copy brings its own: `InFlight`, `RequestThreads`, the length of the queue, requests per address and
coverage claims per source. One customer or address can use its part of each copy, and the others keep theirs in each.

**Set the rate for your largest customer.** The defaults stay at 2,000 events/s and a burst of 20,000. They refuse a customer
who sends 4,000/s for 30 seconds after about ten seconds. The rate and the burst together must cover it:
`events-per-second: 3000` and `burst: 60000` admit 2,000/s without end and 4,000/s for a minute.
The [supported load](CAPACITY.md#what-this-load-needs) was measured with these two values.
The setting holds for every customer. Raise it only as far as [the partitions](#partitions) store events.

**Why was a request refused?** The metric `auditflow.ingestion.refused` counts the events by the limit, without a customer.

| `limit` | Meaning | Answer |
| --- | --- | --- |
| `customer_rate` | The customer sent more than one may. The log names it. | 429 |
| `partition_room` | Too many events wait in the partition, or a batch of this customer waits already. The log names the customer. If enrichment does not read the partition because of [what waits for publication](PUBLICATION.md#how-much-may-wait), its gauge `auditflow.enrichment.publication.held` is above zero. | 429 |
| `no_measurement` | No reading of the lag for ten seconds. Check Kafka, the group name and permissions. | 429 |
| `no_coordination` | The database did not count the request. | 503 |
| `customer_in_flight`, `in_flight` | `InFlight` of this copy is full, for the customer or for all | 503 |
| `threads` | `RequestThreads` of this copy is full | 503 |

The source reads the same words for each 429 and is not told which limit it was. It can still draw conclusions. A 429 for its own rate comes
at once, and one for room usually after two seconds. A customer who knows that it sent less than its rate, and has no other
batch waiting, learns that the platform is busy, but not with whom or how much waits. `Retry-After` is one second for all of them.
Only with a rate below 500 events/s can it be longer, and then it tells a customer when its own allowance is back.

A body has 20 seconds to arrive (`audit.ingestion.body-timeout`), and ten
between two pieces of it. An event request that takes longer gets 503. The
rest of a refused body is still read, so that its sender sees the answer, up to
8 MB more and for the same 20 seconds.

**A slow client keeps a thread that all customers need.** It can send a body that never
ends, or not read its answer. `RequestThreads` shares the threads out, in ingestion and
in the gateway alike. A request counts until its answer has left.

| Threads | Ingestion, 250 | Gateway, 200 |
| --- | --- | --- |
| One customer, with all its sources, users and tabs | 125, then 503 | 50, then 429 |
| One address without an identity, also for the files of the console | not let in | 50, then 429 |
| All refused bodies that are still arriving, with or without a token | 50, then the connection is closed | 40, then the connection is closed |
| All customers and addresses together | 175, then 503 | 140, then 429 |
| Free of all of these, for look-ups, short answers and the health probes | 25 | 20 |

Enrichment and alerting serve nothing but health. The same valve refuses every request with a body there, whatever
its path, before anything reads it. It closes all but 40 of the connections whose body never ends, and keeps the
other 160 threads for probes.

So one customer who takes all that it can get leaves the others 50 threads in ingestion and 90
in the gateway, and refused bodies cannot take any of them. `InFlight` is stricter for events:
150 for everybody and 112 for one customer, counted in pieces of 64 KB. A service whose
settings leave the others nothing does not start.

What else can wait in a thread:

- **A health probe waits for nothing.** It is not counted for anybody and gets no 429. A token that comes with
  it is not looked at, and one with a body gets 400. Liveness needs neither the database nor Kafka. Readiness does, but `PolledHealth`
  asks them every five seconds, and all requests get its last answer. After 20 seconds without a new one that is `DOWN`.
- A look-up of a credential or a grant comes before the limits in this table, because only then it is known
  whose request it is. But it comes after the request limit of its address, however the path is spelled: 200 per second in
  ingestion after a burst of 500, and 20 in the gateway after a burst of 40. Outside `/api/` no credential is looked up.
  Ingestion answers 404 there if a token came along and 401 if not. The gateway serves the files of the console without
  counting them for the request limit, and answers 401 for what is closed, also to somebody who is signed in.
- That look-up waits for the database, normally for milliseconds. If the database is gone, each
  takes up to 2 seconds in ingestion and 5 in the gateway, and up to 3 more in ingestion if a
  connection hangs. **During such an outage** nobody can be served anyway, but about 125
  requests per second with credentials in ingestion, which one address may send, or 40 with valid tokens in
  the gateway, which takes two, hold every thread. Liveness then waits for its turn too. Allow for that in the
  timeout and the number of failures after which a task is replaced.
- The gateway fetches the signing keys when a token names one that it does not know. Anybody can send such a token. If
  the identity provider does not answer, a request waits 2 seconds for the fetch of another one, and its own fetch
  gives up after 1 second without a connection and 2 without data. So it takes 5 seconds at most, and
  one address holds 40 + 5 × 20 = 140 of the 200 threads at most. Tokens with a key that is cached, for five minutes, do not wait.
  Finding the address of the provider in DNS has no limit here.
- A coverage claim counts for its customer. One source has one at a time, so many
  sources can only fill the share of their customer. Of the two database connections
  for claims a customer uses one at a time. Its other claims wait up to two seconds and then get 503.
- A small answer never waits. The connection holds all that it can ask for in one go.
- Reports, summaries and dry runs have [stricter limits of their own](#verification-and-incident-response). A
  download that has run out of time holds only its thread until its last part is sent or 20 seconds pass without progress.

`SlowClientsTest` and `AcceptedLedgerTest` hold these threads through the real services.

**This is left to the load balancer:** how many connections one address opens, how many
probes it sends per second, and clients with many addresses or many customers together. With slow bodies and answers they can
fill the 175 or 140 threads. Then others are refused until the slow requests end. Liveness is still answered, so the task
stays alive. With look-ups that wait they can hold **every** thread, and then liveness waits too: two addresses are
enough while the identity provider does not answer.

If no sample is available, or the last one is over ten seconds old, intake
returns 429 for otherwise valid events. Check broker connectivity, group
name, permissions and the database. Clients must keep the same event IDs and timestamps
and retry with jitter after the indicated delay. Monitor 429s, client retry
age, event visibility, consumer lag and dead-letter counts together. A
smaller Kafka backlog can mean a larger queue at the source.

If retention has removed unprocessed records, a consumer can only restart
at the earliest remaining offset. Check source receipts and evidence for
gaps. A zero current lag cannot demonstrate delivery of expired records.

### Suspected exposure

For a suspected exposure, restrict the affected access path, revoke or
rotate credentials, preserve restricted evidence and involve the incident
owner. Record time ranges and opaque references in tickets. Keep customer
payloads, credentials and report contents out of shared channels.

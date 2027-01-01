# Database rollout and recovery

## Release order

1. Use PostgreSQL 16 on a dedicated application database. Pause writers and
   drain the old deployment before cutting over. Preserve a restorable
   database backup and the collectors' checkpoints. Test the upgrade against
   a populated copy using synthetic data. Reconcile the checks below before
   admitting traffic.
2. Give the schema job a dedicated migration account. It must own the
   application tables and have permission to create and grant the capability
   roles. Keep its credentials out of workers, gateway and console. Inspect
   existing cluster roles and memberships before the first upgrade. Use
   dedicated logins per database and environment. The group names are
   cluster-wide.
3. Run the gateway image once with the entry point
   `java -cp /app/app.jar com.auditflow.common.schema.Migrate`. Supply
   `MIGRATION_JDBC_URL`, `MIGRATION_USERNAME` and `MIGRATION_PASSWORD`
   only to that job. It applies and validates versioned migrations. It
   neither cleans nor baselines existing databases. Stop on a checksum
   mismatch, an unversioned schema or any failed migration. Never edit an
   applied version.
4. Verify the complete migration history through V22 or later. Check counts
   by customer, historical alert ownership and snapshots, stored evidence
   references, prior access receipts and rule history. A pre-enrollment
   event has no asserted source. Preserve that fact. V13 invalidates prior
   sessions and requires [post-commit activation](IDENTITY.md) of each
   verified enabled grant. Confirm that `synthetic_gateway` has no rows
   in a customer database. Stop if it contains any marker.
5. Have the trusted database administrator provision a distinct ordinary
   login that inherits each workload's one group below. No login may own
   application objects, administer roles, bypass row security, create schema
   objects or inherit other privileges. Reserve the provisioning operations in
   [Identity](IDENTITY.md), [Sources](SOURCES.md) and [Delivery](DELIVERY.md)
   for trusted processes. Complete those steps before admitting requests.
6. Configure the gateway and workers with their own `AURORA_JDBC_URL`,
   `AURORA_USERNAME` and `AURORA_PASSWORD`. Configure secure ingestion with
   the matching `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME` and
   `SPRING_DATASOURCE_PASSWORD`. Use the primary for authorization and
   delivery approvals. Keep TLS verification enabled outside disposable
   local tests. Use the public schema and a separate trusted database
   for each environment. The services check their fixed runtime capability,
   active schema and successful migration history through V22 on each new
   physical connection and force a first connection before readiness.
   This includes ingestion's private enrollment pool. Only the owner can
   read the migration history. The runtime check returns no migration data.
   Leave Hikari auto-commit enabled. Do not override the connection initialization
   SQL or validation query. Keep health details and components hidden globally
   and in every group. The services reject incompatible settings.
7. Confirm readiness and perform an authorized and a denied operation on
   every replica. Check a downgrade, source revocation, unavailable
   authorization store and destination withdrawal. Do not route traffic to
   mixed generations that disagree about permissions.

| Capability | Runtime authority |
| --- | --- |
| `auditflow_gateway` | Membership check, scoped tenant transactions, platform summaries and support receipts |
| `auditflow_ingestion` | Resolve a presented source credential. For the source it proves, read and extend coverage and record what was accepted. Count events against the limits that all copies share |
| `auditflow_enrichment` | Append events, upload receipts and discrepancy references, check exact uploads, manage pending publications, record processing progress, attribute damaged records to whoever they were accepted from, note for everybody what nobody can assign, settle accepted events or mark them lost, record set-aside events and run retention batches |
| `auditflow_reconciliation` | Separately provisioned, read-only, customer-scoped references, publication receipts, coverage and set-aside records |
| `auditflow_alerting` | Read rules and approved routing fingerprints, lock rules, record and settle alerts, take the turns of customers, record set-aside events, read limited event fields |
| `auditflow_guest` | Isolated synthetic snapshot only, pinned customer, no platform functions or rule changes |

The gateway enters `auditflow_tenant` for the lifetime of a customer
transaction. Do not grant this role directly to application logins.
Only the schema job owns the security-definer functions. Keep creation
rights on their search path limited to trusted administrators. Restrict
application roles to the intended databases at the network and database
connection layers.

## Canonical event upgrade

Stop all old producers and drain their backlogs before upgrading. V16 keeps
historical keys and line digests as they are. It creates no new publication
or source fingerprint for existing records. Only an identical evidence
digest proves a legacy replay. Quarantine other collisions for review,
including submissions under an ID with no historical evidence digest.

The event key is the pair `(customer_id, event_id)`. The first committed
line wins. Within a batch, the earliest occurrence wins. Equality for new
events includes the pair, authenticated source, user, session, source time
at full precision, type, resource, action, address, user agent, location,
redacted query and sorted source tags. It excludes raw input, controls,
risk, anomaly and the derived `risk.reason` tag. Intake alone stamps
`arrivalTimestamp` if the source omits `occurredAt`. Two omitted times
compare equal. The first arrival stays in evidence. Supplying an explicit
time on a retry changes its meaning. The marker is reserved for evidence
and comparison.

Live rules and the writer round the event time to the nearest microsecond,
with exact ties going forward. Previews use this time from `occurred_at`.
For example, `.123456500Z` becomes `.123457Z` and `.999999999Z` carries into
the next second. Evidence lines and their UTC day partitions use the full
timestamp. Existing rows keep their stored times. Older writers let
PostgreSQL round ties, so replaying a historical line through a live rule
can differ from its preview by one microsecond at a tie.

The storage transaction appends one ordered publication batch per customer
with only new lines. Acknowledgement clears the temporary JSONL payload
and retains ordered IDs, keys, digests and outcomes. New object references
for equivalent submissions go into `event_replays`. Divergent references
go into `event_conflicts`. Exact repetitions of a known reference add
nothing. Neither path changes totals or queues more work.

Provision `auditflow_reconciliation` only for a trusted verifier with a
dedicated login. Verify its customer authorization before using
`set_config('auditflow.customer_id', ?, true)` inside a transaction.
Bind that customer explicitly in queries too. The login can set its own
session variables, so never hand it to a customer. It can read references
and outcomes for the selected customer. It cannot read pending payloads.

Retention waits for pending publications. Each purge batch serializes
briefly with event inserts and moves only the identity, evidence key and
digests into `retired_events`. These references prevent ID recycling.
Protect them and the publication, conflict and replay receipts under the
evidence retention policy. There is no automatic receipt expiry. Review
unsettled publications before shortening the retention window.

## Alert evidence upgrade

Before V17, stop alert producers and senders. Reconcile pending work and
record successful channel receipts, attempts and timestamps for comparison.
V17 adds nullable `evidence_key` and `evidence_sha256` to `alert_history`.
Existing alerts keep both fields null. The migration never infers an
evidence link from a later event that happens to have the same ID.

Under the migration's table lock, legacy pending alerts become `FAILED`
if no channel reported success, `SENT` if all configured channels reported
success, or `PARTIAL` otherwise. Only their status and retry schedule
change. Confirm that prior receipts are unchanged, no unverified attempts
remain pending, and the delivery trigger is enabled before restarting.
Reconcile uncertain sends with receiver records. A lost receipt does not
prove that the destination missed the message.

The sender queries `alert_evidence_key` with a customer, event ID and
line digest. It receives only the matching key. The insert policy repeats
the check and the runtime cannot update the snapshot. A retained snapshot
can still identify the original line after event details expire. The
gateway includes event details only for an exact match of all four fields.

## Upload receipts

Before enabling V18 workloads, require an immutable bucket with exclusive
conditional creation, checksum verification and no overwrite, delete or
key reuse during the lifetime of the receipts. Pin the bucket and endpoint
to that environment. Verify versioning, Object Lock and retention separately.
Never grant enrichment object reads. Stop on any lapse in these controls.

V18 limits direct event reads by enrichment to customer and event IDs,
source digest, evidence key and line digest. The writer cannot change a
publication's ready time. A successful conditional write records its bucket,
key and whole-object SHA-256 in `evidence_uploads` before event commit.
Only the reconciliation role can list these receipts by customer. No
historical reference is backfilled. Compare previous receipts, references
and counts before restarting. Include the new receipts in backups and
retention planning. Follow [upload recovery](PUBLICATION.md#interruptions)
for any occupied key without proof.

## Coverage and recovery records

V19 adds the records that let a report say what it can prove. In existing rows it
only fills in `earliest_event_at`, and it makes no claim about earlier periods. With no coverage
recorded, they are unverified. The code tour lists
[how a report uses them](CODE-TOUR.md#what-a-report-can-prove).

### What V19 locks

V19 is one transaction, so every lock lasts until its end.

1. It first builds four indexes on `audit_events` and `alert_history` that end with the ID,
   so that a list reads only its page even if all events have the same time. Nobody can write
   to these tables from then on. Reading goes on. This takes most of the time: 7 and 11 seconds
   in two runs with 2,000,000 events (740 MB) and 1,000,000 alerts, on PostgreSQL 16 on one laptop. It grows a
   little faster than the tables. Measure it on a copy of realistic size.
2. Then it changes `ingestion_sources`, `event_conflicts` and `retired_events`. Until the end nobody
   can read them either, so ingestion cannot check a credential. In this part it reads all events
   once, to find the earliest of each source (half a second in that measurement).
3. Last it drops the four indexes that the new ones replace, and the foreign key from alerts
   to rules with its index. From here to the end nobody can read events, alerts or rules.

It needs free space for the new indexes before the old ones go: about 180 bytes per
event and per alert with IDs of 36 characters. Events have as many indexes afterwards as
before and alerts one less, but the new ones hold the ID too. For events they took twice the space of the old ones.

### Tables

- `source_coverage` holds spans per database source. A hole between two spans
  is a gap, and `opened_because` on the later span says why. Two spans can
  touch when the lost period cannot be dated. That is still a gap. When a
  break is dated inside the span before it, `claimed_from` keeps that date and
  the gap starts there.
  `record_source_coverage` takes the customer and source from the credential
  and never from the caller. It decides whether a fresh start is really a
  lost checkpoint, and opens the first span as `LEDGER_BEHIND` when the claim
  says that it continues something. Only an active MySQL source can call it.
  Losses with the same reason whose gaps touch share one span, also with spans
  of other reasons between them, as long as none of those proves anything.
  Once a source has added 240 spans within an hour, the latest gap takes in
  what was proven after it, and a new break joins that gap or adds one span for
  its own reason. So an hour never adds more than 240 spans and a few for the
  other reasons.
- `accepted_batches` is the private ledger of what intake accepted and storage
  does not have yet. `record_accepted_batch` writes a row after Kafka
  acknowledged a request and before the source hears of it. It takes the
  customer from the credential too. No runtime login can read the table. A
  report asks `outstanding_events` about its customer. It answers only if that
  is the customer of the transaction, with two counts and a time. The counts are upper bounds,
  because a batch that reaches into the period counts as a whole. Enrichment
  removes settled rows with `settle_accepted_batches`. Rows marked `lost`
  stay, and so does the disclosure. A row marked `disputed` claims a position
  that another row claims too, or a damaged record that is or may be another customer's, or came long after its receipt. It stays until
  [somebody has decided](RECOVERY.md#damaged-records). The owner does that with
  `give_disputed_record`, which settles the claim. If the record is damaged, that moves the receipt and keeps the event of whoever had it as lost. All other claims on the position become lost too.
- `alert_history.rule_id` stays when the rule is deleted. Taking it off every alert of a rule, as
  before V19, could take longer than any request may, and alerting waited for it. There is no foreign key any more. A trigger
  refuses an alert with the rule of another customer, and every query looks up a rule
  by its customer and ID. The API leaves out the ID of a deleted rule. Alerts of
  rules that were deleted before V19 have none.
- `ledger_starts` has the first position on record in each partition of a raw
  topic. From there on `accepted_batches` names everybody who lost something, and
  a position without a row is stored, or was accepted from nobody, or intake is about to
  write the row. Before that it can be anybody's, even if there is a row: a restore can have forgotten another one.
  Only a row for a record from the minute in which the ledger began (`begun_at`) counts there.
  The first entry of a partition sets it, and no later one lowers it. Only
  `accept_lost_log` does, if the ledger was already kept when the log was lost.
  `passed` says that storage has got that far.
  No runtime login can read it. After a restore the owner empties it with
  [`forget_ledger()`](RECOVERY.md#5-database-lost-restore-from-a-backup).
- `ingestion_sources.earliest_event_at` is the time of the earliest event that
  a source delivered from before its enrollment. The source counts as active
  from then on. V19 fills it from the stored events. After a restore
  `refresh_earliest_events()` does so again, also from conflicts, from the ledger with its losses and
  from the receipts of events that were set aside and may be replayed later.
- `processing_progress` and `processing_confirmed` say how far the raw topic
  is stored, and under which topic ID. `verified_at` is when the broker's log was
  last found to hold all of that. An accepted event counts as stored only if
  that is later than its entry in the ledger. `broken_at` is set when the log
  turned out to be another one, until [the owner accepts the
  loss](PUBLICATION.md#a-raw-topic-that-lost-its-log). Without that, positions only move forward. The confirmed
  time is for operators. Customers cannot read it, because it moves with
  everybody's traffic. If the raw topic was replaced, [the owner has to accept
  the new one](PUBLICATION.md#a-recreated-raw-topic).
- `processing_interruptions` and `retention_horizon` record what expired,
  was on a topic that was replaced or could not be read, if the ledger cannot say
  whose it was, and how far retention has reached. They describe the deployment and name no customer. An interruption
  ends with a UTC day, so that its time says nothing about anybody's traffic,
  and it has no start. A late delivery can carry events of any age, so no
  period that begins before that midnight, or right at it, is complete.
- `event_conflicts.occurred_at` is the time of a submission that lost its ID to
  another version. It makes that period incomplete. Rows from before V19 have
  no time, and leave the periods they can belong to unverified. `source_sha256`
  is the digest of what the source said, as in `audit_events`.
- `set_aside_events` holds one receipt per record and consumer that gave up on
  it, with no payload. A damaged record gets the customer that the ledger has
  for its position, if that entry was made before the receipt or up to a
  minute after it and no other customer claims the position. Otherwise
  `customer_id` is null. The key of the record is never used. The receipt of a readable event
  has its `source_sha256`. It counts as resolved when that content is stored,
  retired or recorded as a conflict.
  Its position includes the ID of the topic and, for enrichment, the time at
  which the owner accepted the loss of that log, because either can give the same
  position to another record.
  Only those of enrichment count in a report, because an event that alerting
  gave up on is stored. Only the owner can see one without a customer, and [it is an alarm](RECOVERY.md#damaged-records):
  `SELECT count(*) FROM set_aside_events WHERE customer_id IS NULL`.

Row policies now apply to `ingestion_sources`, so that customers can read
their own source IDs, kinds and enrollment dates. If the provisioning login
does not own that table, give it a policy of its own before the upgrade
reopens provisioning. Without one it sees no sources and cannot enroll any.

Include the tables of V19 in backups with the events they describe. Never restore
them separately. A newer position would hide events that the older copy lost.
A dump contains no roles. Follow [the restore runbook](RECOVERY.md#5-database-lost-restore-from-a-backup).

## Bounded publication

V20 adds `event_publications.refused_at`, the time at which the check of a batch
[failed first](PUBLICATION.md#a-batch-that-fails-its-check). It is null in every existing row. The trigger
now lets the holder of a claim extend its lease by at most a minute, and set that mark once. It
still refuses every other change, and no login can take the mark away or change it later.
Enrichment sets it, and the reconciliation role can read it. V20 also adds `event_count`, so that the events that
wait can be counted without reading their IDs. It is null in rows from before. The migration
builds one small index and locks `event_publications` for that long. It reads the whole
table, so allow for its size. Enrichment of the release before works with V20, but it neither
limits what waits nor marks a batch.

## Shared intake limits

V21 adds what [all copies of intake count together](SECURITY.md#limits-that-copies-of-intake-share). It creates
new tables only and locks no existing one. All three are unlogged: they are empty after a crash of the
database and on a replica that takes over, and need no backup. No runtime login can read them.

- `intake_rates` has one row for each customer, with what was left of its allowance at that time.
- `intake_claims` has the events that copies are sending, or have just sent, by partition. Rows go away
  about ten seconds after they were sent, with the next claim for the partition.
- `intake_waiting` has the batches that wait for room.

`claim_intake` takes all events of a request or none, one request of a partition at a time. A lock that takes
longer than a second ends it, and then the request is refused.
`renew_intake_claims` is the sign of life of a copy.

## Alert turns

V22 adds `alert_turns`, which lets the instances of the alerting service
[take turns between customers](DELIVERY.md#fairness-between-customers), and the column
`alert_history.failures` with the reason for each repeated attempt. A trigger adds the
row of a customer with its first pending alert. Only the owner and
`auditflow_alerting` can read the table. It holds customer and alert IDs, times
and whether the last receiver was slow or gave no answer.

Stop alerting during the upgrade. An older instance ignores the turns, so beside a new one
a customer could have two alerts on their way. Each alert still has only one sender.
The migration locks `alert_history` against writing while it builds an index of the alerts that
are waiting. It reads the table once for that. Customers can read their alerts except for a
moment at the end. Pending alerts stay as they are and get their turn. Their earlier
attempts are marked `not recorded`.

## A copy that stands still

A process that is killed loses its connections at once, and PostgreSQL ends its transactions. One that stands still, for
example because its host is overloaded or paused, keeps them, and a host that vanished says nothing either.
What such a transaction has locked would then stop others for as long as that lasts. So every service gives its sessions
these limits when they connect, and the database keeps them even if the service does nothing any more:

| Where the copy stands still | Who may wait for it | At most |
| --- | --- | --- |
| Between two statements of a transaction, or with an answer that it does not take | See the rows below | 10 seconds |
| Enrichment while it stores a batch | Whoever has its raw partitions next. During a purge every writer of events, because the purge waits for the batch and they for the purge | 10 seconds |
| Enrichment while it publishes a batch | That customer's later batches | 15 seconds: `ack-timeout` and 5 |
| Enrichment or alerting while it sets a record aside | Whoever has its partition next | 15 seconds: `delivery-timeout` and 5 |
| Alerting while it records alerts | Whoever has its partition next, and changes of the same rules | 10 seconds |
| Alerting while it sends an alert | [That customer's other alerts](DELIVERY.md#fairness-between-customers) | 10 seconds for the lock, 27 in all |
| Enrichment, alerting or the gateway in the middle of sending a statement | As above | 15 seconds, if another copy of the same service is running |
| Enrichment during the retention purge | Every writer of events | 10 seconds after the statement that deletes a batch |
| Gateway while it changes a rule | Other changes of this customer's rules, and alerting for the partition | 10 seconds |
| Gateway with a large request | [One place](SECURITY.md#verification-and-incident-response) | 40 seconds |
| Ingestion | Nobody. Each of its statements is a transaction of its own and gives up after a second at a lock. | |

PostgreSQL has no limit for a copy that stops in the middle of sending a statement. So each copy of enrichment, alerting
and the gateway looks every five seconds for sessions of its own login that have been in that state for ten, and ends them. If
a service has only one copy, nobody does. Then others can wait until that copy goes on or its connection breaks:
the alerts of a partition for a single gateway, and changes of rules for a single alerting or gateway.

Kafka hands over the partitions of such a copy as if it had been killed, after 10 seconds for enrichment and 15 for alerting.
Both times run side by side. An ended session has committed nothing. Its events were not acknowledged in Kafka either, so
the next reader gets them again. When the copy goes on, its next statement fails and it starts over.

The functions for the owner, such as `accept_replaced_topic`, lock tables that all copies of intake or enrichment write.
Run each as a statement of its own, as the runbooks show. Then the locks end with the statement, whatever becomes
of the terminal. Inside a `BEGIN` they would last until the `COMMIT`, and the owner's sessions have no limit.

## Long downloads and small tables

A download reads one snapshot, and PostgreSQL keeps the older versions of all rows as long as somebody has a snapshot from before.
That matters for the few rows that change with every batch. A download ends after
[10 minutes](SECURITY.md#verification-and-incident-response), so they pile up for that long at most, also if several downloads overlap.
Each of them has a snapshot of its own time.

It was measured at 5,000 events per second, 40% of them from one customer, with 1,536 MB for the database and one report
[held for 10 minutes](../docker/stress/README.md#hold-a-report) and without it:

| Average or slowest customer | Without | With the report held |
| --- | --- | --- |
| Older versions of `audit_event_counts` | Up to 51,000 | 3.3 million |
| Older versions of `alert_turns` / `intake_claims` / `intake_rates` | Under 1,500 | 60,000 / 12,500 / 6,000 |
| `claim_intake`, average per call | 0.6 ms | At most 3.7 ms |
| Counting the events of a batch, average per call | 17 ms | At most 74 ms |
| Accepted, 95% of the slowest customer | 0.13 s | 0.35 s |
| Searchable, 95% of the slowest customer | 0.83 s | 1.00 s |

All limits held, also in a burst of 10,000 per second for 30 seconds eight minutes into the download.
This compares the same load with and without a download. [Supported load](CAPACITY.md) has the results of the whole platform.
Two minutes after its end the times were as before. The tables keep the size that they reached
and use the room again. With a longer `audit.database.report-timeout` more versions pile up, so measure that before you raise it.

## Connections

Every service has a limit for its connections, and all of them together fit into the limit that PostgreSQL has by default.
The copies in this table are those of the [supported load](CAPACITY.md#what-this-load-needs).

| Who | Copies | Each | Together |
| --- | --- | --- | --- |
| Ingestion: 8 for requests, 2 for coverage claims | 3 | 10 | 30 |
| Gateway | 2 | 10 | 20 |
| Enrichment | 2 | 10 | 20 |
| Alerting | 2 | 10 | 20 |
| Schema job | 1 | 2 | 2 |
| Operators, monitoring and backups | | | 5 |
| **Needed** | | | **97** |
| `max_connections` (100) less the 3 that PostgreSQL reserves for superusers | | | 97 |

Health checks take a connection of the pool of their service. `AUDIT_DATABASE_POOL` sets the pool of the gateway, of enrichment
or of alerting. The one of ingestion is fixed.

At its start each service adds this up with the size of its own pool and compares the sum with what the database accepts. If that is
less, it does not start and says so. It cannot see how many copies there are, or what the other services have set.
More copies than in the table need a higher `max_connections`, also for the time in which a deployment runs old and new copies side
by side. Each copy keeps its connections open. With the default limit, stop a copy before its successor starts. A managed
database can reserve further connections for itself. Check that at least 97 are left.

## Memory

Give the database enough memory for the events that are read often, which are usually the latest ones. To read others it has to
make room, and while events pour in, much of what it holds is not yet on the disk. It then writes that first, and
every commit waits behind it, also those of intake.

Local runs of earlier builds on 30 December 2026 compare two sizes. They had 5,000 events per second for two minutes, 40% of them from one customer,
three copies of ingestion and two of every other service, but no burst and no lost copy. The table shows how far that customer was behind its schedule in the second minute,
for 95% of its events. The limit is 2,000 ms. [Auditors](../docker/stress/README.md#let-auditors-work-during-the-load) exported,
previewed and searched all the time.

| Memory of the database | Auditors | Runs within the limit | Median | Highest |
| --- | --- | --- | --- | --- |
| 384 MB, as in the local Compose file | None | 4 of 4 | 4 ms | 5 ms |
| 384 MB | At work | **8 of 10** | 382 ms | 2,464 ms |
| 1.5 GB, with four `heavy-requests` | At work | 3 of 3 | 5 ms | 11 ms |

**So with 384 MB this load missed a limit in some runs while auditors worked.** All other limits held in each of these runs. The results for
5,000 events per second in the [supported load](CAPACITY.md), with its burst and with lost copies, are from 1,536 MB and three `heavy-requests`, the default.
Only the collector was measured with 384 MB there. Which size the
database must have [is not decided](CAPACITY.md#not-decided-yet). The results are from one PC and no promise for another database. If the database reads much from the disk during exports while
intake is slow, add memory before you raise `audit.database.heavy-requests`.
To repeat such a run, set `DATABASE_MEMORY_MB` to 384 or 1536 in a [measured run](../docker/stress/README.md#measure-how-long-each-customer-waits).
Its result names the value.

## Local Docker

Both local Compose stacks wait for the one-shot `migrate` and
`local-logins` services. The latter creates disposable synthetic logins
in its own database. Only this fixture loader adds the corresponding
`local` or `guest` marker to `synthetic_gateway`. The signed stress and
security stacks set `AUDITFLOW_SIGNED_FIXTURE` to leave the table empty.
Never run the synthetic SQL or seed jobs elsewhere. Use a fresh, isolated
project for each release check. Leave existing volumes intact.

## Stop and recover

If role checks, authorization or reconciliation fail, withhold traffic.
If the runtime schema check fails, verify the database and search path,
then run the schema job to completion. Investigate gaps or altered history
against the backup before restarting. Never insert migration receipts by hand.
Keep the migration log and sanitized totals. Stop affected collectors and
preserve their checkpoints. Revoke affected credentials and remove any
unapproved route. Correct grants or use a reviewed forward migration.
Retest in isolation. A rollback must use a compatible build that enforces
these boundaries. Never give workers the migration account or enable a
synthetic profile to get through a failed rollout.

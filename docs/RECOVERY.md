# Recover and roll out

Runbooks for the failures that `docker/recovery/run.sh` rehearses, and the
order of an upgrade to coverage and recovery records (V19). A report states
the outcome in its [coverage](CODE-TOUR.md#what-a-report-can-prove). None of
these steps makes a period complete by hand.

Run the drills on an isolated local stack with synthetic data:

```sh
bash docker/recovery/run.sh
```

It uses three customers who share event IDs. Two of them have a database
source each. After each drill it compares every event that a sender was told
was accepted with stored rows, evidence objects, publications and alerts, and
reads the reports of all three customers. It prints recovery seconds and
measured loss per drill and fails on any difference it cannot explain.

**Recovery objectives are yours to agree with each customer.** The drill times
come from a handful of events on one machine. They show that a procedure
works. They do not predict how long your database, backlog or evidence
bucket takes. Measure on a copy of realistic size before promising anything.

**Not verified here:** automated cloud backups, point-in-time recovery,
snapshot copies, bucket versioning, Object Lock and bucket retention. This
repository does not configure them. Prove each one in the target environment.

## Rollout order

1. Take a restorable database backup. Save the collectors' checkpoints and the
   position of the `alerting-service` consumer group.
2. Stop enrichment and alerting, then run the [schema job](DATABASE.md)
   through V19. This release refuses to start without it.
3. Start ingestion of this release **before any collector**. A new collector
   holds its checkpoint until ingestion records coverage. It loses nothing
   while it waits, but it does not advance.
4. Start enrichment. It has no stored positions yet, so it
   [reads the retained raw topic once more](PUBLICATION.md#resuming-from-storage),
   seven days by default. Expect a backlog, replays and a second dead letter
   for records that were set aside before. Alerts are not raised again for
   stored events. If part of the topic has expired, the first start
   records `RECORDS_EXPIRED` and earlier periods stay incomplete.
5. Wait until `processing_confirmed.through` follows the clock. Then start
   alerting and the gateway, and upgrade the collectors one at a time.
6. Check one report per customer. Coverage starts at the upgrade. Earlier
   periods are unverified and stay so.

To go back, follow [the rollback notes for sources](SOURCES.md#checkpoint-migration-and-recovery).
Never undo a migration.

## First checks in any incident

Run these as the database owner. They return no event content.

```sql
SELECT through, clock_timestamp() - through AS behind FROM processing_confirmed;
SELECT consumer, customer_id IS NULL AS unattributed, count(*) FROM set_aside_events GROUP BY 1, 2;
SELECT to_at, reason FROM processing_interruptions ORDER BY to_at DESC LIMIT 20;
SELECT customer_id, source_id, span, opened_because, claimed_from, covered_from
  FROM source_coverage WHERE opened_because <> 'FIRST_ENROLLMENT' ORDER BY covered_from DESC LIMIT 20;
```

Keep customer names out of messages to other customers. A gap or a set-aside
record appears only in the reports of the customer it belongs to.

## 1. Enrichment stopped

**Signs.** `processing_confirmed.through` stands still while raw lag grows.
Reports on the time since then are unverified, for every customer.

1. Leave ingestion and the collectors running. Kafka keeps what they accept
   for the retention of the raw topic, seven days by default. That is the
   time you have. The exception is a raw topic that was recreated or lost
   data: stop ingestion until [the positions are reconciled](PUBLICATION.md#a-recreated-raw-topic).
   Issue no report until step 3 is done. A late event accepted in the outage
   can belong to a period that was confirmed before it and still reads complete.
   Each report says through when accepted events are processed.
2. Fix the cause and start enrichment. If the object store is down, keep
   enrichment stopped until it is back. Otherwise it sets events aside one by one.
3. Wait until `through` passes the time of the start.
4. Read a report on the period. It is complete again if nothing else broke.

**Loss.** None within the retention. After it, `RECORDS_EXPIRED` marks every
period up to the last expired record as incomplete for all customers.

## 2. Collector checkpoint lost

**Signs.** The collector's volume is new or empty. `source_coverage` gets a
span with `CHECKPOINT_LOST`.

1. Keep the source database and its general log as they are. Do not copy a
   checkpoint from another source, and do not write one by hand.
2. Give the collector a private, persistent volume. If its credential is gone
   too, [issue another one](SOURCES.md#rotation-and-withdrawal).
3. Start the collector. It finds its earlier coverage in the registry and
   replays the log from 24 hours before the last confirmed time.
4. Expect a burst. The replay also reports the polling of the previous
   collector, several statements per poll, because it recognises only the
   statements of its running session as its own. Those events carry the
   collector's account name.
5. Compare the retained log with the stored events of that source.

**Loss.** Nothing that is still in the log. Events that were already stored
count as replays. The period from the last confirmed time to the restart stays
incomplete, because the replay cannot show that the log is whole.

## 3. Source log replaced or not recording

**Signs.** `LOG_REPLACED` after somebody truncated, rotated or swapped
`mysql.general_log`. `RECORDING_OFF` after the log was off, and after **every
restart of the source server**. The settings before a restart cannot be read
afterwards, so each one is a disclosed gap, planned or not. Tell customers
about planned restarts and keep them short.

1. Preserve the old log table if it still exists. The collector never reads it.
2. Check `general_log`, `log_output` and who can change them.
3. Leave the collector running, or start it. It reads the new log from its
   start and confirms coverage from then on.
4. Compare the old log with the stored events. Statements between the last
   confirmed time and the replacement exist only there. Agree with the
   customer how to record them. No command imports them.

**Loss.** Everything written to the old log after the last page that was read.
To rotate a log on purpose, stop writes, wait until the coverage of the source
passes that moment, and then rotate. The gap is still disclosed, but empty.

## 4. Events set aside

**Signs.** A row in `set_aside_events`, and a dead letter in the topic of the
consumer that gave up.

If `consumer` is `enrichment`, the event is **not stored**. The report of its
customer is incomplete for that time, or unverified if the record has no
readable time.

1. Fix the cause first. After an object without an upload receipt, verify the
   object and [record the receipt](PUBLICATION.md#interruptions).
2. Run [the replay](DELIVERY.md#replaying-one-customer) for one customer without
   `--execute`. Compare `replayable` with the number of receipts.
3. Run it again with `--execute`. It republishes only that customer's records.
4. Wait until the events are stored. The receipts stay and count as resolved,
   if the stored event has the same time. If another event won that ID first,
   the replayed one is a [conflict](DATABASE.md) and
   its period stays incomplete. Settle it with the source owner.
5. Replay before the dead-letter topic expires, seven days by default.

If `consumer` is `alerting`, the event is stored and reports are not affected.
Only its rules were not checked. No command repeats that. Follow
[the manual check](DELIVERY.md#dead-letters-and-legacy-evidence) and tell the customer
about any match.

## 5. Database lost, restore from a backup

Keep the Kafka topics and the evidence bucket untouched throughout. Together
with the backup they hold everything that was accepted, as long as the backup
is younger than the retention of the topics.

**With every backup**, record its time, the lag of the `alerting-service`
group on `audit-events-enriched`, and the list of source, credential, grant
and approval changes made since the previous one. For a source, keep the exact
`enrolled_at` or `retired_at`. **Save each collector's
`<checkpoint>.quarantine.jsonl` too.** Refused events exist nowhere else.

1. Stop enrichment, alerting, ingestion and the gateway. Collectors can stay
   up. They hold their position while intake refuses them. API senders must
   retry what was not acknowledged.
2. Create the new cluster. **Roles belong to the cluster and are not in a
   `pg_dump` backup.** Without them the restore fails. The migrations
   create the capability roles, so run the schema job once against an empty
   scratch database and drop that database:

   ```sh
   createdb roles_only
   MIGRATION_JDBC_URL=jdbc:postgresql://<host>:5432/roles_only \
     java -cp app.jar com.auditflow.common.schema.Migrate
   dropdb roles_only
   ```

3. Restore everything from one backup into an empty database, in one transaction:

   ```sh
   pg_restore --exit-on-error --single-transaction --dbname=auditflow backup.dump
   ```

4. Run the schema job against the restored database. It applies what the
   backup lacks and validates the history. Then create the workload logins
   again from the secret store, each with its one capability role.
5. **Repeat every withdrawal made after the backup before you open intake or
   the gateway.** The restore brings back retired sources, revoked
   credentials, identity grants, destination approvals and deleted rules.
   Changes that granted something are gone and have to be approved again. A
   grant needs a [revision](IDENTITY.md) above the last one ever issued, not
   above the one in the backup. Withdraw a source with its original `retired_at`,
   a database source only after step 7, which needs it active.
6. **Enroll every source again that was enrolled after the backup**, as the
   database owner, with its original ID, instance and `enrolled_at`. Without
   it, a report does not know that the source was active and can call the
   period complete. The time cannot be corrected later:

   ```sql
   INSERT INTO ingestion_sources
       (source_id, customer_id, kind, mysql_instance, dedicated, approval_ref, enrolled_at)
     VALUES (...);
   ```

   A source that got its credential after the backup needs a new one. Its
   collector keeps its checkpoint. The time before that checkpoint stays unproven.
7. **Record every refusal again that the restored database does not know.** A
   refused event can be dated long before the backup, and its period would read
   complete again. Take only `occurredAt` from each line of the collector's
   quarantine file and run this with `psql` as the database owner. It changes nothing for a
   refusal that is still inside a known gap:

   ```sql
   WITH gaps AS (
       SELECT opened_because, least(claimed_from, lag(covered_to) OVER (ORDER BY span)) AS gap_from, covered_from AS gap_to
       FROM source_coverage WHERE source_id = :'source'
   )
   SELECT record_source_coverage(
       (SELECT verifier FROM ingestion_credentials WHERE source_id = :'source'
           AND revoked_at IS NULL AND expires_at > now() ORDER BY issued_at DESC LIMIT 1),
       :'at', :'at', 'EVENTS_REFUSED')
   WHERE NOT EXISTS (SELECT FROM gaps WHERE opened_because = 'EVENTS_REFUSED' AND :'at' BETWEEN gap_from AND gap_to);
   ```

8. List the objects in the evidence bucket that have no row in
   `evidence_uploads`. Check that the SHA-256 of each object matches its name
   and that its events were accepted. Record a receipt for each one:

   ```sql
   INSERT INTO evidence_uploads (bucket, evidence_key, object_sha256) VALUES (...);
   ```

9. Start enrichment. Its stored positions are behind the consumer group, so it
   goes back by itself. Never reset its group. Wait until
   `processing_confirmed.through` passes the time of the restore and no
   publication is pending.
10. With alerting still stopped, [move its group back](PUBLICATION.md#after-restoring-a-database)
   to before the backup, minus its lag then. Check the offsets of the dry run,
   then use `--execute`. `Falling back to latest known offset` is expected for
   a partition that got nothing after that time.
11. Start alerting, ingestion and the gateway.
12. Compare the acknowledged events of the senders with stored rows, conflicts
    and `set_aside_events`. The database alone cannot show what it lost.
    `docker/security/reconcile.mjs` has the comparison that the drill uses.

**What customers notice.**

- Alerts recorded after the backup are recorded again under the same alert ID.
  **Their notifications go out a second time.** Warn customers before step 11.
- Reports show a `LEDGER_BEHIND` gap for each database source from the backup
  to its next confirmation, even if every event came back. Later periods can be
  complete again.
- Evidence objects from before the loss stay in the bucket next to the ones
  written again. Both have a receipt, and only the second is referenced.

**Alerting does not know its position.** Unlike enrichment, it cannot tell that
the database is behind. If step 10 is skipped, the alerts between the backup
and the loss are missing and nothing reports it. The drill measures
exactly that before it moves the group back.

**Loss.** Access receipts, rule changes, approvals and grants written after the
backup, except for what you repeated from the list. They exist nowhere else.
A refusal is lost too if the collector's quarantine file is gone. Record the period in the incident, because
the access log cannot show who read or exported data in it.

## Records that name no customer

A record on the raw topic can be too damaged to say whose it is. Enrichment
stores a receipt with a null `customer_id`, which only the owner can see. The
database adds an `UNATTRIBUTED_RECORD` interruption for that UTC day. No report on
a period before the end of that day is complete, for any customer, and
all of them read the same words. The report does not say how many records there
were or suggest whose they are.

Trace the record through its topic, partition and offset with the source
owners. Never guess a customer. When every record of that day is explained,
the owner can remove the interruption under review. If an event is found to
be lost, ask its source for a new authorized submission instead.

## What cannot be recovered

- Activity that a source never logged, or logged in a table that was dropped
- Raw records that expired before they were stored
- Set-aside events after the dead-letter topic expired
- Alerts for events older than the retention of the enriched topic
- Access receipts and administrative changes after the last backup
- The proof of a period with a gap. Replayed events are stored, and the gap stays.
- Anything after the loss of the evidence bucket and the raw topic together

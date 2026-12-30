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
was accepted with stored rows, evidence objects, publications, alerts and
notifications. It also checks the status, reasons and counts in the SOC 2
reports of all three customers, and that none of them can read what belongs to
another. An event for an old
period arrives while enrichment is stopped, and again before the restore. After
the restore one accepted record and one that nobody sent are damaged, both with
the key of a customer whose record it is not, and then the queue drops an
accepted event of one customer. Last, a session dates its activity in another
time zone. A damaged record from shortly before the backup, or from between it and
the loss, is not in it, because no later report of that day could be complete.
`ProcessingRecoveryIntegrationTest` and `ReportCoverageTest` have that case. For the same
reason a log that was lost between the backup and the restore is only in `AcceptedEventsTest`. The drill prints
recovery seconds and measured loss per drill and fails on any difference it
cannot explain.

What happens to one customer must not change the reports of the others. For the
damaged records and in every drill but the restore, the run keeps the SOC 2
summary, CSV and text report of the customers who are not concerned, for a
period that is closed and settled for them. Afterwards they must be the same
byte for byte. With a lost checkpoint, a replaced log, an event set aside or an
expired one, that is a period in which the other customer's report changes.

A restore concerns everybody, so nothing is compared byte for byte there. It
checks that

- every accepted event is stored or counted as a conflict
- every alert from before the loss exists again with the same outcome
- each customer's reports on the period around the loss have the expected
  status, reasons and counts
- the summaries of the old periods to which a refused and a late event belong do
  not say complete again, and those of a period after the restore can.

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
   through V22. This release refuses to start without it. Stop ingestion and the
   gateway too, or expect errors from them: V19 [builds indexes and locks
   tables](DATABASE.md#what-v19-locks) until it is through.
3. Start ingestion of this release **before any collector**, and leave no older
   instance running. An older one accepts events that no report knows are
   pending, and that nobody is told are lost. A new collector holds its checkpoint until ingestion records
   coverage. It loses nothing while it waits, but it does not advance. The
   ingestion identity must be allowed to describe the raw topic. Until it has
   read the topic's ID it is not ready and answers every valid event with 503.
4. Start enrichment. It has no stored positions yet, so it
   [reads the retained raw topic once more](PUBLICATION.md#resuming-from-storage),
   seven days by default. Expect a backlog, replays and a second dead letter
   for records that were set aside before. Alerts are not raised again for
   stored events. If part of the topic has expired, the first start
   records `RECORDS_EXPIRED`, and if a retained record from before the upgrade
   cannot be read, [`OWNER_UNKNOWN`](#damaged-records). Earlier periods then stay
   incomplete for every customer.
5. Wait until `processing_confirmed.through` follows the clock. Then run
   `SELECT refresh_earliest_events();` as the owner. The older ingestion did not
   note which sources sent events from before they were enrolled. Then start
   alerting and the gateway, and upgrade the collectors one at a time. The
   alerting identity must be allowed to describe the enriched topic, or it
   cannot set a failed event aside. The gateway does not start with an
   `AUDIT_DATABASE_POOL` below 9, unless you
   [lower its two limits](SECURITY.md#verification-and-incident-response). No service starts
   if the database accepts [fewer connections](DATABASE.md#connections) than all of them need. An older gateway beside
   a new one counts its large requests for itself.
6. Check one report per customer. Coverage starts at the upgrade. Earlier
   periods are unverified and stay so.

To go back, follow [the rollback notes for sources](SOURCES.md#checkpoint-migration-and-recovery).
Never undo a migration.

**To upgrade again after an older release has run on V19**, repeat the steps with two differences.
The older release does not write to the ledger of accepted events, and the ledger does not know that.
What it accepted and could not store then expires in silence, and reports read complete.

- After step 2, with all services stopped, run `SELECT forget_ledger();` as the owner. Everybody then hears of
  records from that time that have expired or cannot be read.
- In step 4 enrichment does have stored positions. It goes back to where this release stopped and reads
  everything since then again.

## First checks in any incident

Run these as the database owner. They return no event content.

```sql
SELECT through, clock_timestamp() - through AS behind FROM processing_confirmed;
SELECT partition, next_offset, broken_at FROM processing_progress WHERE broken_at IS NOT NULL;
SELECT customer_id, lost, sum(cardinality(offsets)) AS events, min(earliest), min(accepted_at) FROM accepted_batches GROUP BY 1, 2;
SELECT consumer, customer_id IS NULL AS unattributed, count(*) FROM set_aside_events GROUP BY 1, 2;
SELECT to_at, reason FROM processing_interruptions ORDER BY to_at DESC LIMIT 20;
SELECT customer_id, source_id, span, opened_because, claimed_from, covered_from
  FROM source_coverage WHERE opened_because <> 'FIRST_ENROLLMENT' ORDER BY covered_from DESC LIMIT 20;
```

A row from the second query means that [the raw topic lost its log](PUBLICATION.md#a-raw-topic-that-lost-its-log).

Keep customer names out of messages to other customers. A gap or a set-aside
record appears only in the reports of the customer it belongs to.

## 1. Enrichment stopped

**Signs.** `processing_confirmed.through` stands still while raw lag grows.
A customer's report is unverified for each period from which intake accepted
something that is not stored yet, however old the period is. A customer who
sent nothing sees no difference.

1. Leave ingestion and the collectors running. Kafka keeps what they accept
   for the retention of the raw topic, seven days by default. That is the
   time you have. The exception is a raw topic that [was recreated](PUBLICATION.md#a-recreated-raw-topic)
   or [lost its log](PUBLICATION.md#a-raw-topic-that-lost-its-log): settle that first.
2. Fix the cause and start enrichment. If the object store is down, keep
   enrichment stopped until it is back. Otherwise it sets events aside one by one.
3. Wait until `through` passes the time of the start.
4. Read a report on the period. It is complete again if nothing else broke and
   no API source was active in it or sent anything from it.

**Loss.** None within the retention. After it, whoever lost events sees at most
how many, and the period is incomplete. Nobody else sees a difference, because
the ledger knows whose events those were. If it does not reach back that far,
the events can be anybody's: `RECORDS_EXPIRED` then marks every period that
begins no later than the end of that UTC day as incomplete
[for all customers](SECURITY.md#what-a-loss-tells-other-customers).
That is so for events from before the ledger, and after a restore.

## 2. Collector checkpoint lost

**Signs.** The collector's volume is new or empty. `source_coverage` gets a
span with `CHECKPOINT_LOST`.

1. Keep the source database and its general log as they are. Do not copy a
   checkpoint from another source, and do not write one by hand.
2. Give the collector a private, persistent volume. If its credential is gone
   too, [issue another one](SOURCES.md#rotation-and-withdrawal).
3. Start the collector. It finds its earlier coverage in the registry and
   replays the log from 28 hours before the last confirmed time.
4. Expect a burst. The replay also reports the polling of the previous
   collector, several statements per poll, because it recognises only the
   statements of its running session as its own. Those events carry the
   collector's account name.
5. Compare the retained log with the stored events of that source.

**Lost twice.** The first page after the start already confirms that the
checkpoint was lost up to then. If it is lost again while the backlog is still
being delivered, the next start replays only from 28 hours before **that** time.
Older rows stay in the log and are not delivered. The gap of the first loss
stays visible, so no report hides it. To deliver the rest:

1. Stop the collector. Keep its volume and the quarantine file on it, and see to
   it that the volume persists this time. Move the checkpoint out of the way.
2. Set `AGENT_STARTUP_LOOKBACK` so that it reaches back to 28 hours before the
   start of the first `CHECKPOINT_LOST` gap, for example `P5D`. It has no effect
   while there is a checkpoint, and it never shortens the replay.
3. Start the collector and wait until its coverage follows the clock. What was
   delivered before counts as a replay. Intake refuses events older than its
   `max-age`.
4. Remove the setting again. The gap stays and now reaches to this restart.

**Loss.** Nothing that is still in the log. Events that were already stored
count as replays. A login can appear once more, as an attempt or as a success,
because [that depends on where a page ends](SOURCES.md#coverage). The period from the last confirmed time to the restart stays
incomplete, because the replay cannot show that the log is whole.

## 3. Source log replaced or not recording

**Signs.** `LOG_REPLACED` after somebody truncated, rotated or swapped
`mysql.general_log`. `RECORDING_OFF` while the log is off, and after **every
restart of the source server**. The settings before a restart cannot be read
afterwards, so each one is a disclosed gap, planned or not. Tell customers
about planned restarts and keep them short.

`RECORDING_OFF` shows as a gap of a single moment, at the last proven time,
until recording is back. One that stays open although the log is on has
[another cause](SOURCES.md#sessions-outside-the-log): a session may have left
the log, or a statement named `sql_log_off` and
[was not certain to be harmless](SOURCES.md#statements-that-only-mention-it).
The `AUDIT_CONFIG_CHANGE` event of that source says which account it was. If
none does, a statement was too long for the log or for the collector, and its
event has its own verb.

`TIMES_UNCERTAIN` is no loss. Some rows are dated with another time than when
they were written, so their events are listed in another period. Or a session has
set a time zone and nobody read the log for a while, so nothing shows whether that
happened. Expect one after each stop of such a source's collector or of intake
that leaves the log without a row for more than 30 seconds.
A restart of the source server ends that, unless a routine, trigger or event sets
the time zone.
[Give the server and its sessions one time zone](SOURCES.md#rows-with-another-time).
The steps below do not apply to it.

1. Preserve the old log table if it still exists. The collector never reads it.
2. Check `general_log`, `log_output` and who can change them.
3. Leave the collector running, or start it. It reads the new log from its
   start and confirms coverage from then on. If a session may have left the
   log, coverage starts again only after a **restart of the source server**.
   A routine, trigger or event that can take sessions out of it ends the coverage
   of this enrollment for good.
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
customer is incomplete for that time. Without a readable time, the time it
arrived counts, and other periods it can belong to are unverified.

1. Fix the cause first. After an object without an upload receipt, verify the
   object and [record the receipt](PUBLICATION.md#interruptions).
2. Run [the replay](DELIVERY.md#replaying-one-customer) for one customer without
   `--execute`. Compare `replayable` with the number of receipts. A damaged
   record cannot be replayed. It counts as `refused` if its customer was known
   when it was set aside. Its period stays incomplete, also if the source sends the
   event again.
3. Run it again with `--execute`. It republishes only that customer's records.
4. Wait until the events are stored. The receipts stay and count as resolved,
   if the stored event has the same content. If another event won that ID first,
   the replayed one is a [conflict](DATABASE.md). The report then counts it as
   one, and its period stays incomplete. Settle it with the source owner.
5. Replay before the dead-letter topic expires, seven days by default.

If `consumer` is `alerting`, the event is stored and reports are not affected.
Only its rules were not checked. Run the same replay with
`--consumer=alerting`. An event that already has its alert gets no second one.

## 5. Database lost, restore from a backup

Keep the Kafka topics and the evidence bucket untouched throughout. Together
with the backup they hold everything that was accepted, as long as the backup
is younger than the retention of the topics.

**With every backup**, record its time and the lag of the `alerting-service`
group on `audit-events-enriched`. **Save each collector's
`<checkpoint>.quarantine.jsonl` too.** Refused events exist nowhere else.

**Right after every change** of a source, credential, grant or approval, add it to a
list of changes that is kept apart from the database. A list from the last backup lacks
just the changes that a restore forgets. For a source, note its ID, customer, kind,
instance, approval reference and the exact `enrolled_at` or `retired_at`. With every
backup, check that the list is complete.

**A backup that is made during a restore or after a failover is only as old as what was restored.** It
lacks the same changes, although its time is later. So do not use one from before step 14 is done and
alerting has caught up. Take a new one then. If there is no other, "the backup" in every step below means the one
that was restored before it, with its time and its lag.

**Losses that somebody put on record exist nowhere else either.** Without them a
restored database calls the period complete. The same goes for an open [dispute](#damaged-records). So
save them as soon as `auditflow.enrichment.disputed` goes up or enrichment logs that records
`expired before they were stored`, and right after every act that
[the table below](#what-an-owner-puts-on-record) says to save, and write down
the act, the reason and the time, all apart from the database. With `psql` as the owner:

```sql
\copy (SELECT topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, accepted_at FROM accepted_batches WHERE lost OR disputed) TO 'lost-<time>.csv' CSV
\copy (TABLE processing_interruptions) TO 'interruptions-<time>.csv' CSV
```

Put the current time in UTC into both names, such as `lost-20260901T120000Z.csv`, and never
overwrite a file. Each pair is the whole list. If a command fails, delete what it left and repeat both.
**Never save between a restore and the end of step 12**, whatever a linked procedure
says. Until then the database lacks the losses that you are about to read back.
The files name customers, their sources and the times of events, and nothing of what an event says. Keep them, the
list of changes and the quarantine files where the backups are, encrypted and for the same few
people. Never put them in a ticket, a chat or this repository, and never
show one customer the line of another.

1. Stop enrichment, alerting, ingestion and the gateway. Collectors can stay
   up. They hold their position while intake refuses them. API senders must
   retry what was not acknowledged. Choose a backup that was not made during an
   earlier restore. Copy the newest pair of files with losses from before the
   database was lost, and the list of changes. Steps 5, 6 and 11 need them.
2. Create the new cluster. **Roles belong to the cluster and are not in a
   `pg_dump` backup.** Without them the restore fails. The migrations
   create the capability roles, so run the schema job once against an empty
   scratch database and drop that database:

   ```sh
   createdb roles_only
   MIGRATION_JDBC_URL=jdbc:postgresql://<host>:5432/roles_only \
     java -cp /app/app.jar com.auditflow.common.schema.Migrate
   dropdb roles_only
   ```

3. Restore everything from one backup into an empty database, in one transaction:

   ```sh
   pg_restore --exit-on-error --single-transaction --dbname=auditflow backup.dump
   ```

4. Run the schema job against the restored database. It applies what the
   backup lacks and validates the history. Then create the workload logins
   again from the secret store, each with its one capability role.
5. **Repeat every withdrawal on the list that the restored database lacks before you open intake or
   the gateway.** Go by what the database has, and not by times. The restore brings back retired sources, revoked
   credentials, identity grants, destination approvals and deleted rules.
   Changes that granted something are gone and have to be approved again. A
   grant needs a [revision](IDENTITY.md) above the last one ever issued, not
   above the one in the backup. Withdraw a source with its original `retired_at`,
   a database source only after step 7, which needs it active.
6. **Enroll every source on the list again that the restored database lacks**, as the
   database owner, with its original ID, instance and `enrolled_at`. Without
   it, a report does not know that the source was active and can call the
   period complete. The time cannot be corrected later:

   ```sql
   INSERT INTO ingestion_sources
       (source_id, customer_id, kind, mysql_instance, dedicated, approval_ref, enrolled_at)
     VALUES (...);
   ```

   A source whose last credential is not in the restored database needs a new one. Its
   collector keeps its checkpoint. The time before that checkpoint stays unproven.
7. **Record every refusal again that the restored database does not know.** A
   refused event can be dated long before the backup, and its period would read
   complete again. Take only `occurredAt` from each line of the collector's
   quarantine file and run this with `psql` as the database owner. It changes nothing for a
   refusal that is still inside a known gap. A refused event that is dated in the future counts as
   refused now:

   ```sql
   WITH gaps AS (
       SELECT opened_because, least(claimed_from, lag(covered_to) OVER (ORDER BY span)) AS gap_from, covered_from AS gap_to
       FROM source_coverage WHERE source_id = :'source'
   )
   SELECT record_source_coverage(
       (SELECT verifier FROM ingestion_credentials WHERE source_id = :'source'
           AND revoked_at IS NULL AND expires_at > now() ORDER BY issued_at DESC LIMIT 1),
       least(:'at', now()), least(:'at', now()), 'EVENTS_REFUSED')
   WHERE NOT EXISTS (SELECT FROM gaps WHERE opened_because = 'EVENTS_REFUSED' AND least(:'at', now()) BETWEEN gap_from AND gap_to);
   ```

8. List the objects in the evidence bucket that have no row in
   `evidence_uploads`. Check that the SHA-256 of each object matches its name
   and that its events were accepted. Record a receipt for each one:

   ```sql
   INSERT INTO evidence_uploads (bucket, evidence_key, object_sha256) VALUES (...);
   ```

9. **Make the restored ledger forget where it began**, as the owner and before
   enrichment starts:

   ```sql
   SELECT forget_ledger();
   ```

   It lacks what was accepted after the backup, but still says that it knows
   everything. If some of that expires before it is read again, or
   [is damaged](#damaged-records), only this makes the reports incomplete. A damaged
   record that was set aside just before the backup is not read again, and an entry
   for it can be newer than the backup: the only one, or that of a second customer
   who claimed it. The restore has then forgotten the dispute. So each receipt of a damaged
   record from the last hour before `processing_confirmed.through` in the backup, or
   later, becomes `OWNER_UNKNOWN` here, whether it names a customer or not. The entry names
   nobody.

   A damaged record that enrichment had not read yet at the time of the backup becomes
   `OWNER_UNKNOWN` when it is read, even if the ledger still has a claim on it.
   Its receipt goes to the only customer whose claim is left, but others can have claimed it
   after the backup. Intake begins a new ledger when it opens. That one covers only what is accepted
   from then on, so it does not matter whether enrichment has read the old records by then.
10. Start enrichment. Its stored positions are behind the consumer group, so it
    goes back by itself. Never reset its group. **Keep the gateway closed until
    all three hold.** The ledger of accepted events is as old as the backup, so
    until then a report does not know what is still missing.
    - `processing_confirmed.through` has passed the time of the restore.
    - `accepted_batches` has no rows, except those with `lost` or `disputed`.
    - No publication is pending.

    If enrichment finds the topic replaced or its log lost, repeat
    [`accept_replaced_topic`](PUBLICATION.md#a-recreated-raw-topic) or
    [`accept_lost_log`](PUBLICATION.md#a-raw-topic-that-lost-its-log) with the time that you wrote down. Both say to save what is on record. Do not do that yet.
11. **Put every loss on record again that the backup does not know**, before anybody
    reads a report.
    - Run `give_disputed_record` again for each one after the backup whose row is still in
      `accepted_batches`. If the row is not there, the claim was newer than the backup. Then, if the record
      was damaged, add a lost event for the customer who was given the record,
      [as for one that is found missing](PUBLICATION.md#events-that-are-found-missing-later).
      Do the same for every other claim that the decision made lost and that is not in
      `accepted_batches` now. The rows that you saved after the decision show them.
      Both procedures end with saving what is on record. **Do not do that yet.**
    - Read the pair of files from step 1 back, with `psql` as the owner. What is there already
      stays as it is:

      ```sql
      CREATE TEMP TABLE noted AS SELECT topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, accepted_at
        FROM accepted_batches WHERE false;
      CREATE TEMP TABLE noted_interruptions AS TABLE processing_interruptions WITH NO DATA;
      \copy noted FROM 'lost-<time>.csv' CSV
      \copy noted_interruptions FROM 'interruptions-<time>.csv' CSV
      INSERT INTO accepted_batches (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, accepted_at, lost)
        SELECT n.*, true FROM (TABLE noted EXCEPT SELECT topic, topic_id, partition, offsets, customer_id, source_id,
                                                         earliest, latest, accepted_at FROM accepted_batches WHERE lost OR disputed) n;
      INSERT INTO processing_interruptions TABLE noted_interruptions ON CONFLICT DO NOTHING;
      ```

      A dispute that was open comes back as a lost event for everybody who claimed the position. If it is
      proven which of them is stored, delete the lost row of that one, and write down the proof.

    - **For every time that the raw topic lost its log after the backup**, whether
      enrichment has found that again or not, run this with the time that you gave to
      `accept_lost_log`. If you had not accepted the loss yet, take the time of the restore:

      ```sql
      SELECT note_interruption('<time>', 'RECORDS_EXPIRED');
      ```

      Enrichment finds the loss again only if its older position is affected. Otherwise what was
      stored from the old log, after the backup and before the loss, is neither in the database
      nor on the topic. Its entry in the restored ledger goes away as soon as the new log
      passes its position. Neither file has it, because it was not lost then. No report on
      a period that begins no later than the end of that UTC day is complete then, for any customer.
    - A claim or a lost row that you had deleted because intake never accepted the event is
      back, if the backup has it. Delete it again, with the same proof.
12. **Compare the acknowledged events of the senders with stored rows, conflicts
    and `set_aside_events`.** The database alone cannot show what it lost.
    `docker/security/reconcile.mjs` has the comparison that the drill uses.
    [Put on record what is missing](PUBLICATION.md#events-that-are-found-missing-later),
    unless step 11 has done so. Then run `SELECT refresh_earliest_events();` as the owner. It finds
    out again which sources sent events from before they were enrolled, also from conflicts, from what
    was set aside and from the losses that are on record by now. A later replay does not need it again.
    Last, save what is on record, in two new files.
13. With alerting still stopped, [move its group back](PUBLICATION.md#after-restoring-a-database)
   to before the backup, minus its lag then. Check the offsets of the dry run,
   then use `--execute`. `Falling back to latest known offset` is expected for
   a partition that got nothing after that time.
14. Start alerting, ingestion and the gateway. Take a new backup as soon as alerting has caught up.

### What an owner puts on record

These acts change what a report says. The third column is what a restore to before the act
would do to that report if nobody repeated it.

| Act | Save | After a restore to before it |
| --- | --- | --- |
| None: a dispute is open | yes, as soon as the counter goes up or records expired | **can read complete** for whoever made a claim before the backup, step 11 |
| Mark or add a lost event by hand | yes | **reads complete**, step 11 |
| `note_interruption` | yes | **reads complete** for everybody, step 11 |
| `accept_lost_log`, `accept_replaced_topic` | yes, with the time you gave | **can read complete**: the events are gone from the topic. The worker always finds a replaced topic again, step 10, but a lost log only if its older position is affected. So note an interruption for each lost log, step 11 |
| `give_disputed_record` | yes, with the row's customer, source, position and event time | **can read complete** for the customer who was given the record, and for whoever else claimed the position, if their claim is newer than the backup. Step 11 |
| `forget_ledger` | yes | its notices are gone, and this restore needs its own. Steps 9 and 11 |
| Delete a claim or a lost row that is proven false | yes, with the proof | incomplete, step 11 |
| Enroll a source | list of changes | **reads complete** without it, step 6 |
| Withdraw a source or credential | list of changes | incomplete or unproven, and the source is let in again, step 5 |
| Record a refusal | quarantine file | **reads complete**, step 7 |
| Record an object receipt | no | the events of that object are set aside, so incomplete, step 8 |
| `refresh_earliest_events` | no | **can read complete**, step 12 |
| Replay a customer | no | incomplete until enrichment has read the topic again. What expired there concerns everybody |
| Set `log_lost_at` on receipts of alerting | no | no report changes. Alerting stops at the position, so do it again |
| The purge of expired events | no | the next one deletes them again |

**What customers notice.**

- Alerts recorded after the backup are recorded again under the same alert ID.
  **Their notifications go out a second time.** Warn customers before step 14.
- Reports show a `LEDGER_BEHIND` gap for each database source from the backup
  to its next confirmation, even if every event came back. Later periods can be
  complete again.
- Evidence objects from after the backup stay in the bucket. If the same events
  are stored together again, the object is the same and is referenced again.
  Otherwise they are in another object too. Both have a receipt, and only the
  second is referenced.

**Alerting does not know its position.** Unlike enrichment, it cannot tell that
the database is behind. If step 13 is skipped, the alerts between the backup
and the loss are missing and nothing reports it. The drill measures
exactly that before it moves the group back.

**Loss.** Access receipts, rule changes, approvals and grants written after the
backup, except for what you repeated from the list. They exist nowhere else.
**So do losses that were put on record after the backup and not saved.** The report of that
customer, or of all of them, then says complete where it did not. Only the comparison in
step 12 can still find those events, and only while the senders know what was acknowledged.
A refusal is lost too if the collector's quarantine file is gone. Record the period in the incident, because
the access log cannot show who read or exported data in it.

## Damaged records

A record on the raw topic can be too damaged to say whose it is. Intake put on
record which customer and source it accepted at each position before it
answered them, so enrichment looks there. The receipt then names that customer
and source, and only their report changes. **Nothing else names a customer.** The
key of the record can be damaged like the rest, so it proves nothing, even if it is
a valid customer ID.

**It matters whether the ledger reaches back to the record.**
`ledger_starts` has the first position on record in each partition.

- From there on, no entry normally means that intake told nobody that this record
  was accepted. Something other than intake wrote it, or intake could not finish and
  answered 503. No report mentions it. There are three exceptions. Enrichment can be
  faster than intake, which writes the entry after Kafka has the record. As soon as
  the entry is there, the event is pending in the report of its customer, and
  within seconds the receipt is theirs. If the entry was lost with its log, its
  customer has been told that. And a record that is read again after a lost log can
  have been stored before.
- Before that position, or in a partition without one, the record can be
  anybody's. `processing_interruptions` gets `OWNER_UNKNOWN`,
  and no report on a period that begins no later than the end of that UTC day is complete,
  [for any customer](SECURITY.md#what-a-loss-tells-other-customers). This concerns
  records from before V19, records that a restored database has forgotten, and a
  record that enrichment read before intake had written the very first entry of
  its partition. After a restore it also concerns
  [damaged records that were set aside shortly before the backup](#5-database-lost-restore-from-a-backup),
  although the ledger did reach back to them. Nothing takes the notice back, also
  not when the owner is found.
- **An entry before that position does not settle it.** The receipt goes to its customer if it is the only
  one, but everybody gets the notice too, because a restore can have forgotten another claim. The one
  exception needs no restore. When a ledger begins, two requests can finish in the other order, so an entry can
  be just below the first position. If the broker got the record within a minute of the beginning, only its
  customer hears of it.

A receipt that is already there keeps its customer when the record is read again.

A record that names its customer, but has no event ID that intake would accept, is damaged too. The
receipt goes to that customer. If the ledger does not reach the record, everybody gets the notice as well.

The ledger is about the raw topic only. A damaged record on `audit-events-enriched`
gets a receipt without a customer. Its event is stored, so no report changes, but
its rules were not checked and it cannot be replayed.

A receipt with a null `customer_id` is an alarm for the operator:

- an error in the log, `Nobody is known to have sent <topic>-<partition>@<offset>`
- the counters `auditflow.enrichment.unattributed` and
  `auditflow.alerting.unattributed`

Create alarms for both counters in the infrastructure repository. Find out who
can write to the topic. The alarm can come a moment too early, when enrichment
is faster than the ledger. Then the receipt gets its customer within seconds.
Never guess one, and do not take one from the key.

**Two entries can claim one record**, of two customers or of one, and whether the record is damaged
or not. There are two explanations:

- **The broker lost records that enrichment had not read yet, and gave their
  positions out again.** Then both claims are honest. One event is gone, and this
  dispute can be [the only sign of the loss](PUBLICATION.md#a-raw-topic-that-lost-its-log).
- **One claim is false.** A source's credential alone cannot make one, because intake
  only records positions that Kafka acknowledged for that source. It takes the login of
  ingestion or a compromised instance of it.

The receipt of a damaged record keeps the customer it has, or none, and nothing moves from
one customer to the other. A claim that does not match the receipt stays in the
ledger as `disputed`, and so do all claims on a position that has more than one, also if its record is stored.
The event is pending in the reports of whoever made the claim, unless the receipt is of that very event.
The counter `auditflow.enrichment.disputed` goes up and the log has an error.
Create an alarm for it too, and [save what is on record](#5-database-lost-restore-from-a-backup) at once.
If records expire while only one of two claims counts as stored, both become disputed without the counter.
The log then has the error `Records … expired before they were stored`. Save after that one too.

An entry that was made more than a minute after the receipt is
disputed as well. Intake needs only seconds, so the entry can be about another
record. It was stopped for that long, or its claim is false. The event stays pending
for that customer until you decide.

This lists every claim on a disputed position:

```sql
SELECT id, disputed, customer_id, source_id, topic_id, partition, offsets, earliest, latest, accepted_at
FROM accepted_batches b
WHERE NOT lost AND EXISTS (SELECT FROM accepted_batches d WHERE d.disputed AND d.topic = b.topic AND d.topic_id = b.topic_id
                           AND d.partition = b.partition AND d.offsets && b.offsets)
ORDER BY topic_id, partition, offsets, accepted_at;
```

A row that is not `disputed` yet belongs to a batch that storage has not passed. Step 3 deals with it
too. If the record can be the one of that row, or before step 4, wait until it is disputed as well. Otherwise it counts as stored later, because
the only other claim is gone.

If the topic loses its log, the dispute is about a record that is gone. When
[the owner accepts that](PUBLICATION.md#a-raw-topic-that-lost-its-log), or that the topic was
[recreated](PUBLICATION.md#a-recreated-raw-topic), the event
counts as lost for everybody who claimed it, and the rows are not disputed any more.

1. **Check the partition for a loss first**, before you withdraw a source or delete a
   row. Look in the logs of the broker for a restart, a new leader or a truncation
   between the two `accepted_at`. Compare the acknowledged events of all senders around
   that time with the stored rows and with what is on the topic. If events
   are missing, others can be lost too, also of customers without a dispute. The ledger has
   settled those claims, so nothing here shows them. [Put them on record
   again](PUBLICATION.md#events-that-are-found-missing-later).
2. Find out from the logs of intake and of both sources who sent the record that is
   on the topic now. A record that is not damaged says so itself: compare its customer, source and
   time with the disputed rows, and its event ID with the stored events. Tell neither customer about the other.
3. If the record is proven to be the one of a disputed row, run this as the
   owner, with the `id` of that row and the disputed offset. Never change the receipt by hand:

   ```sql
   SELECT give_disputed_record(:id, :offset);
   ```

   That settles the claim on that offset, and all other claims on it become lost, because the log has only
   one record there. Decide a position only once. If the record is damaged,
   its receipt then stands for the event of that customer and has its time. If another customer had the receipt, their event is
   neither stored nor on the topic. Unless their own claim is still in the ledger, the function puts
   that event on record as lost and returns the `id` of the new row. If the receipt had no
   time, that row concerns every period up to its arrival.
   If the record is from the customer who has the receipt already, and they have no disputed
   row for it, change nothing here.
   First write down the customer, source, position and time of the claim, because the row
   can be gone afterwards.
4. **Never delete a claim whose event is neither stored nor on the topic.** Nothing else
   tells its customer, and the report would read complete. If step 3 has not done it, because the record is
   from none of the disputed rows, mark each of them as lost:

   ```sql
   UPDATE accepted_batches SET lost = true, disputed = false WHERE id = :id;
   ```

   Do that for the whole row, even if only some of its `offsets` are gone. In doubt,
   treat a claim like this too. A disputed row has only the offsets in dispute. The other
   events of its batch are not in it, so if they are gone, step 1 applies to them.
5. Delete a claim, or a row that step 3 marked as lost, only if it is proven that intake never
   accepted such an event.
   Then somebody else used the login of ingestion. Replace that login and every instance,
   and distrust all that the ledger got since. No customer's source is to blame.
6. After step 3, 4 or 5, [save what is on record now](#5-database-lost-restore-from-a-backup),
   apart from the database. A restore forgets it.

## What cannot be recovered

- Activity that a source never logged, or logged in a table that was dropped
- Raw records that expired before they were stored
- Set-aside events after the dead-letter topic expired
- Alerts for events older than the retention of the enriched topic
- Access receipts and administrative changes after the last backup
- Losses that were put on record after the last backup and not saved apart from it
- The proof of a period with a gap. Replayed events are stored, and the gap stays.
- Anything after the loss of the evidence bucket and the raw topic together

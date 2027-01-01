# Publishing committed evidence

Follow the [database upgrade sequence](DATABASE.md#canonical-event-upgrade) before starting enrichment.
Keep the existing partition count and customer routing key. Drain old writers before cutover.

## Acknowledgement boundaries

1. Intake acceptance means the raw Kafka topic acknowledged a submission and the [ledger of accepted events](DATABASE.md#coverage-and-recovery-records) has it. If only the ledger fails, the source gets 503 and sends it again. The event may still be a replay or conflict.
2. Enrichment writes minimized evidence to S3 first. Each successful conditional PUT commits a separate [upload receipt](DATABASE.md#upload-receipts). An occupied key requires an exact receipt for the bucket, key and whole-object digest. PostgreSQL then commits each first version with its pending `event_publications` batch and the position completed in the raw partition, all in one transaction. After it, raw consumer offsets may advance. Retrying this step creates no second obligation for the same customer and event.
3. Two publication workers per enrichment process poll for committed work, including work left by previous processes. Each claims one customer's oldest pending batch with a lease of ten seconds. Whoever sends the batch holds its row and extends the lease to 30 seconds in the same transaction. If that worker is killed, the extension is gone with it, and another worker or copy takes over when the ten seconds are over. Locked or unexpired earlier batches block later work for that customer. Workers skip busy customers and poll again after 100 ms when idle. One worker takes the batch that has waited longest. The other serves the customers in turn, one batch each, so a few customers with a long backlog cannot keep both.
4. Each receipt must match the committed customer, event IDs, evidence keys and line digests. The publisher checks the entire JSONL batch before sending anything. Each Kafka value is the original minimized UTF-8 line without its LF. Verification uses the committed copy and requires no S3 read permission.
5. A competing claim scan can briefly lock an already leased receipt. The lease holder waits up to five seconds for the row lock, then checks expiry again using the database clock. A timeout or expired lease leaves the batch pending without a send. The worker holds the lock while it submits all lines in order, keyed by customer, and waits for all broker acknowledgements. The idempotent producer uses `acks=all`. A conditional update records `acknowledged_at` only for the current token and unexpired lease. The database clears the temporary payload and keeps the references and attempt count.

An acknowledgement confirms broker acceptance. It says nothing about alert matching, delivery to a notification provider or Kafka retention. Each active send occupies one database connection. Budget connections for the workers alongside the raw consumers, retention and probes.

## Interruptions

| Last completed step | Recovery |
| --- | --- |
| Object upload with no receipt | The record is set aside after bounded retries, with a dead letter and a durable receipt. Verify the object, record its upload and [replay the customer](DELIVERY.md#replaying-one-customer). |
| Dead letter sent, before its receipt commits | The offset stays. The record comes again and leaves a second, identical dead letter. Replay sends one of them. |
| Upload receipt committed | Retry storage with the original source identity. Reconcile any extra immutable object separately. |
| Storage commit | Start enrichment with its own runtime login. Workers read pending receipts even if the raw offset advanced. |
| Claim or partial send, and the worker was killed | The lease of the claim expires at most ten seconds after the claim, and the next worker retries the entire batch. PostgreSQL notices the end of a killed process at once. |
| Claim or partial send, and the worker or its whole host stands still or vanished | PostgreSQL ends its session, and with it the hold on the batch, 15 seconds after the last statement: `ack-timeout` and five more. The next worker then retries the entire batch. Nothing was settled. If the first worker goes on later, it sends nothing more of that batch and cannot settle it. |
| Any step of a storage transaction, and the copy stands still | PostgreSQL ends the session after 10 seconds, or another copy does after at most 15 if it stopped in the middle of sending a statement. Nothing of the transaction is stored and the raw offset has not moved, so whoever gets the partition from Kafka stores the same events. See [all these limits](DATABASE.md#a-copy-that-stands-still). |
| Any step, and the whole copy of the service was killed | Kafka gives its raw partitions to another copy ten seconds after its last sign of life. Until then their customers wait. If it is killed while the copies still share out the partitions, for example just after another one started, that can take twice as long. A consumer that has already joined the new round is kept until the round ends, and only then do its ten seconds begin. |
| A send that Kafka did not acknowledge | The batch rests for 30 seconds, because the first send may still arrive. Then the next worker retries all of it. |
| A check of the batch that failed | The database marks the batch in `refused_at`, and it is tried again every 30 seconds. See [below](#a-batch-that-fails-its-check). |
| Broker acknowledgement, before settlement commits | The same bytes may arrive again. Alerting deduplicates by customer, rule and event. After matching, it [verifies each candidate’s evidence](DELIVERY.md#following-an-alert-to-evidence) before applying a cooldown or recording the alert. |
| Settlement commit | The receipt stays acknowledged. No restart or raw replay republishes it. |

This is at-least-once delivery. Kafka producer idempotence cannot make a broker acknowledgement and a separate PostgreSQL commit atomic. A stale worker cannot clear a replacement lease. Attempts count claims, including interruptions before a send. A partial send or uncertain result can repeat individual records. Preserve source order by assigning all of a customer's raw records to the same partition.

For a missing upload receipt, stop the affected replay. A lost PUT response,
an interrupted receipt commit or a pre-upgrade key can all produce a 412.
Have an authorized verifier independently read the immutable object, confirm
its bucket, key, tenant, exact bytes, full digest and line digests against
the intended minimized batch. Preserve the original. If every check passes,
the database owner can record the verified bucket, key and object digest
in `evidence_uploads` under a reviewed recovery procedure. Then replay the
customer. On any mismatch or missing proof,
keep the record isolated and escalate for reconciliation. Never infer a
receipt from a file name or grant the worker read access.

## How much may wait

Enrichment stores faster than it can publish when many events arrive at once, or when
Kafka or a worker is slow. Before it stores a batch, it asks the database how many
stored events wait for publication. All copies ask the same table.

| Setting under `audit.enrichment.publication` | Default | Limit |
| --- | --- | --- |
| `max-waiting-per-customer` | 20,000 | Waiting events of one customer |
| `max-waiting` | 100,000 | Waiting events of all customers together. At least twice the share of one customer. |
| `max-age` | 15 seconds | Nothing more of a customer is stored behind an event that waits longer |
| `max-batches-after-failed-check` | 10,000 | Waiting batches of a customer with a batch that failed its check |
| `max-waiting-per-customer-after-failed-check` | 5,000,000 | Waiting events of such a customer |
| `max-waiting-after-failed-check` | 10,000,000 | Waiting events of all such customers together. At least twice the share of one. |

No customer gets more room than would be left for one more customer. So when several have a
backlog, each is stopped before all the room is used, and customers with nothing
waiting still get in. A customer that has more waiting than its limit, such as after a
[repair](#a-batch-that-fails-its-check), takes no more than that limit from the total. Several consumers can take the last room at the same moment, so the total can be
exceeded by one poll of each further consumer, once. A customer has one consumer, so its own limit is exact
unless its partition is moving to another one.

The first event that has no room stays on the raw topic, and so does everything after it in its
partition. The committed offset stays there too. The raw backlog of that partition then grows
up to the [budget of intake](SECURITY.md#manage-a-growing-queue), which refuses further batches with 429
before it accepts them. The source gets the same answer as when it exceeds its own rate. Nothing that was accepted is dropped. Reading goes on by itself as soon as there is
room again, usually within a second.

**Customers on the same raw partition wait together.** To store a later event of another customer first
would move the offset past the one that waits. So while a large customer is over its
limit, the others on its partition are not stored, and intake refuses their events too once the
partition has no room left. They see a delay and 429, and learn nothing about the reason. Customers on
other partitions go on, also those that the same consumer reads. The local throughput overlay has 24
partitions, so fewer customers share one.

The age is a limit for storing more, not a promise that a stored event is published in time. While Kafka
is down, what is stored already waits as long as that lasts.

If the database does not say how much waits, nothing is stored until it does.

These gauges have no customer in them. Create alarms for `held` and `unverified` and for a high `oldest`:

| Gauge | Meaning |
| --- | --- |
| `auditflow.enrichment.publication.waiting` | Stored events that wait for publication, without those of a customer with a batch that failed its check, until it caught up |
| `auditflow.enrichment.publication.oldest` | Seconds that the oldest of them has waited |
| `auditflow.enrichment.publication.blocked` | Stored events of the customers that `waiting` leaves out. Compare it with the limits after a failed check. |
| `auditflow.enrichment.publication.blocked.oldest` | Seconds that the oldest of those has waited |
| `auditflow.enrichment.publication.held` | Raw partitions of this task that wait. `kafka.consumer.fetch.manager.records.lag.max` does not see the backlog of such a partition. |
| `auditflow.enrichment.publication.unverified` | Batches that failed their check |

### A batch that fails its check

If the stored evidence of a batch no longer matches its receipt, nothing of it is sent. It stays pending
with its payload, and so does everything later of that customer, because alerts must keep their order.
The database keeps the time of the first failure in `refused_at`, also after a later settlement. Enrichment logs an
error with the ID of the publication every 30 seconds, and `publication.unverified` stays above zero.

Only a repair helps, and that can take long. So the limits above do not apply to this customer, and its events
take no room from the others. They are still stored and searchable, but cause no alerts. The gauges `blocked` and
`blocked.oldest` show how many there are and how long the first has waited.

The customers on its partition go on as usual until the first of the three limits after a failed check is reached. **From then on the
whole raw partition waits**, as described above: nothing more of any customer in it is stored, searchable or
alerted, and intake refuses their events with 429 once the partition has no room left. That lasts until the
repair. Nothing that was accepted is dropped, as long as the raw topic keeps it. Customers on other partitions are not affected, except others with a
failed batch, who share the total. As with the usual limits, no customer gets more of it than would be left for one more.

These limits protect the disk of the database, because the payload of every waiting batch is kept until it is published, and the
time that it takes to count and skip the batches. A customer with 2,000 events per second reaches 5,000,000 events
after about 40 minutes, and 10,000 batches as well if each has 500 events. Smaller batches are used up sooner. So repair a failed batch at once.

After the repair the backlog is published in order. More is stored meanwhile, so the usual limits return only when
what waits is within them again. Other customers keep their turns during all this. A copy of enrichment that
starts after the repair does not know about it. It applies the limits as soon as what
came before the repair is gone, and the partition of this customer may then wait until the rest is published.

```sql
SELECT id, customer_id, refused_at, attempts, cardinality(event_ids) FROM event_publications
 WHERE refused_at IS NOT NULL AND acknowledged_at IS NULL;
```

**A release can cause this too**, if it changes how SQL is redacted or how an event is written as JSON. Enrichment and alerting both write
each event again with the code of the running release and compare the result with the stored evidence. Enrichment then holds back an intact
batch of the other release. Alerting is worse: it raises no alert for such an event and leaves no trace of that. So never let two releases with
different forms work on the same events. Upgrade in this order:

1. Stop intake.
2. Wait until the lag of enrichment on the raw topic and the gauges `publication.waiting` and `publication.blocked` are zero. The gauges are up to 15 seconds old.
3. Wait until the lag of alerting on the enriched topic is zero.
4. Stop all copies of enrichment and alerting, and start the new ones.
5. Start intake.

To go back to the older release, follow the same steps. If the new release already holds back batches of the older one, stop intake first. Then run only the older
enrichment and alerting until what it stored is published and read. Batches that the newer release stored fail the check there, and need the newer one again.

## Resuming from storage

Everything below `processing_progress.next_offset` of a raw partition is
stored or set aside in this database. Before each batch, and about every five
seconds without traffic, the worker compares its position with that offset.
The position is committed with the events it covers. If they do not follow on
what the database holds, neither is stored and the worker goes back. So the
check also covers a database that was restored, or failed over to a replica
without the last commits, under a running worker.

| Storage compared with the consumer | Result |
| --- | --- |
| No row | Nothing is proven, whatever the consumer group has committed. The worker treats the position as 0, and the rows below apply. |
| Behind | It goes back to the stored offset. Events that are stored already count as replays. |
| Behind the earliest retained record | It marks what the ledger has of those records as lost, logs an error and goes on with the earliest record. Only the reports of their customers become incomplete. If the ledger of that partition begins after the stored offset, or was restored, it also records a `RECORDS_EXPIRED` interruption, and every report on a period that begins no later than the end of that UTC day is incomplete. |
| Ahead, within the topic | It reads the records again. |
| Of records that the topic no longer has, although they did not expire | The broker lost its log. The worker logs an error, holds every partition of the topic, stores and confirms nothing, and `auditflow.enrichment.log.lost` counts up. The database remembers it until the owner accepts the loss. See [below](#a-raw-topic-that-lost-its-log). |
| Of a topic with another ID | It holds in the same way, and `auditflow.enrichment.topic.replaced` counts up. Another topic took this name. See [below](#a-recreated-raw-topic). |

The first start on V19 finds no rows. It reads the retained raw topic once more,
up to seven days by default. Stored events count as replays, and records that
were set aside before get a second dead letter and their first receipt. If
anything in a partition has expired by then, this also records a
`RECORDS_EXPIRED` interruption, because nothing shows that it was stored or whose it was.
A record from before the ledger that nobody can read records
[`OWNER_UNKNOWN`](RECOVERY.md#damaged-records).
Reports on periods that begin no later than the end of that UTC day stay incomplete.

An unavailable database holds the offset for as long as it lasts. No event
is set aside for it, however many retries pass. Neither is one for a write
that exceeds its deadline. Any other object-store failure that outlasts the
retries still sets events aside, one after the other. Stop
enrichment during a long one, then replay what was set aside.

Every second `ProcessingConfirmer` reads the database clock and then compares
every stored position with the broker's log. It writes the time to
`processing_progress.verified_at` where the log still holds what storage was
filled from. A report counts an accepted event as stored only if its position is
below the stored one **and** was verified after the ledger entry was made. So
while the worker is stopped, holds or cannot reach the broker, new events are
pending, whatever their position is. With a working one, 60 local measurements
from sending an event to its last pending answer gave a median of 0.7 seconds
and at most 1.1.

It also reads the end of every raw partition. Once storage has reached all of those ends, that
time becomes `processing_confirmed.through`. A stopped worker, a held partition
or any failed check leaves it where it is. Compare it with the current time to
find a stalled deployment. It appears in no report. What a customer waits for
is in the ledger, which enrichment sweeps on the same schedule.

### A recreated raw topic

Every topic has an ID of its own, which a new topic of the same name does not
get. Storage knows the ID that its positions belong to. If the broker has
another one, enrichment stores nothing, confirms nothing and counts up
`auditflow.enrichment.topic.replaced`. Create an alarm for it. Intake goes on
and records events under the new ID. They stay pending until the new topic is
accepted. While intake cannot read an ID it accepts nothing and answers 503.
It does so too for a request during which the ID changed, because nobody can
say which topic has those events. The source sends them again.

1. Create the topic with six partitions and its retention, seven days by
   default, unless ingestion has done so. It declares its topics only when it
   starts, and a topic that the broker creates by itself has neither.
2. Compare the last records that you still have of the old topic with the
   stored events. Ask the sources to submit again what is missing.
3. Wait at least ten seconds after the replacement, until every ingestion
   instance has read the new ID. Then run this as the database owner, with the
   latest time at which intake can still have written to the old topic:

   ```sql
   SELECT accept_replaced_topic('audit-events', '<new topic ID>', '<time>');
   ```

   `kafka-topics.sh --describe` prints the ID. The function marks everything
   accepted on the old topic and never stored as lost and starts the new one at 0.
   The customers of those events see it. It returns how many events were lost.
   If the ledger does not reach back to what was stored in every partition, it
   also records `TOPIC_REPLACED`. Then no report on a period that begins no later
   than the end of that UTC day is complete, for any customer. A partition that never got an accepted
   event has no ledger, so this can happen on a small deployment without a loss.
   Events accepted in the last second before the replacement count as lost even if
   they were stored, because nobody verified them.
4. Run the same command again ten seconds later. It resets nothing. It only
   settles what an instance recorded late under the old ID. Then [save what is on record now](RECOVERY.md#5-database-lost-restore-from-a-backup),
   with the time you gave. A backup from before does not know these losses.
5. Wait until `processing_confirmed.through` passes the current time.

### A raw topic that lost its log

A broker can lose the log of a partition, or a part of it, and keep the topic
with its ID. New events then get offsets that storage has passed, and the log
soon ends beyond the stored position again. So each position keeps the time and
the leader epoch of its last record, and the worker reads the record at that
offset again. If it is another one, the log is another one, and
`processing_progress.broken_at` says where that begins. If the record has
expired since, the worker asks the broker whether it still knows that epoch
up to the position. The epoch alone would not do: a lone broker that restarts
without its log goes on in the same one.

Enrichment then stores nothing and counts up `auditflow.enrichment.log.lost`.
Create an alarm for it. Intake goes on, and its events stay pending.

1. Find out why the broker lost the log, and stop it from happening again. Keep
   intake running if the topic works.
2. Choose the time of the loss: after the last write to the old log and before
   the first to the new one. If you do not know it, take a later one, at most
   now. Then more events that are still on the topic are reported as lost. Never
   take an earlier one: a lost event would count as stored once storage passes
   its position again.
3. Wait at least a minute after the loss. Intake writes an entry only after Kafka
   has the event, which can take up to half a minute. Then run this as the database owner:

   ```sql
   SELECT partition, next_offset, broken_at, verified_at FROM processing_progress WHERE topic = 'audit-events';
   SELECT accept_lost_log('audit-events', '<time>');
   ```

   It takes all partitions that were found damaged. Each goes on at `broken_at`,
   so everything in the log is read, and what is stored already counts as a
   replay. What was accepted up to one minute after that time and is not known to
   be stored is marked as lost. The minute is for those late entries. So events
   that are still on the topic can be marked too: those that the new log got in
   that minute, and those in a part of the old log that is left. They are read and
   stored all the same. What had expired from the new log before anybody read it
   is also marked as lost. The customers of those events see it, and nobody else
   does. That includes the events of the last
   second before the loss, which may be stored but were not verified. It returns
   how many events were lost. If storage never got as far as the ledger of such a
   partition, nobody knows whose the missing records were. Then it also records
   `RECORDS_EXPIRED`, and no report on a period that begins no later than the end of
   that UTC day is complete, for any customer. Otherwise the ledger now reaches back to where the
   new log begins. Disputed claims on records of the old log are marked as lost,
   for everybody who made one. A repetition changes nothing.
   Then [save what is on record now](RECOVERY.md#5-database-lost-restore-from-a-backup),
   with the time you gave, also if it returned 0. A backup from before does not know these losses,
   and after a restore enrichment may not find this one again.
4. Ask the sources of the lost events to submit them again.
5. Wait until `processing_confirmed.through` passes the current time. If another
   partition is found damaged meanwhile, repeat step 3. Take a later time if the
   database refuses the first one.

What this cannot find:

- A loss of records that storage had not reached yet. If a partition is cut
  exactly at or after the stored position and grows again, everything that
  storage claims is still there, and the lost events count as stored once the
  position passes theirs. The size of that risk is the lag of enrichment. It shows only if
  the ledger still has the entry of a lost event when the one of the new event at that position is
  made. Then both are [disputed](RECOVERY.md#damaged-records).
- A new log that has a record from the same millisecond at that very offset.
- A new log in the same leader epoch, if the last stored record had expired
  before the loss and the new log also begins after it.
- A second loss right after the command above, before anything was stored again.
  Until then only the end of the topic is compared.

After such an incident stop ingestion and enrichment before more is accepted, and [put
the missing events on record](#events-that-are-found-missing-later).
A [disputed record](RECOVERY.md#damaged-records) can be the first sign of such a loss:
the broker gave the position of a lost record to another one.

#### Events that are found missing later

Once storage has passed a position, the ledger deletes the entry within seconds. So there
is often no row left to mark as lost, and the report of that customer reads complete.

1. Compare what all senders were told is accepted with the stored events,
   `set_aside_events`, `event_conflicts` and the records on the topic.
2. If a missing event still has a row in `accepted_batches` that is not `lost`, set `lost = true, disputed = false`
   on it, as the owner.
3. For every other missing event add a row, as the owner. The source says whose it is.
   `at` is the time of the event. The offset does not matter any more:

   ```sql
   INSERT INTO accepted_batches (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, lost)
   SELECT p.topic, p.topic_id, p.partition, '{0}', s.customer_id, s.source_id, :'at', :'at', true
     FROM ingestion_sources s, processing_progress p
    WHERE s.source_id = :'source' AND p.topic = 'audit-events' AND p.partition = :partition;
   ```

   It must say `INSERT 0 1`. Then run `SELECT refresh_earliest_events();`. An event from before its source was
   enrolled makes that source answer for the time in between, and a restored database may not know that.
4. If you cannot find out for certain whose events are missing, tell everybody. No report on
   a period that begins no later than the end of that UTC day is complete then, for any customer:

   ```sql
   SELECT note_interruption('<latest possible time of the loss>', 'RECORDS_EXPIRED');
   ```

5. **[Save what is on record now](RECOVERY.md#5-database-lost-restore-from-a-backup)**, apart from the database, with
   the reason. In the middle of a restore, wait until its runbook says so. After a restore from an older backup these reports read complete again
   unless somebody repeats this.

Never delete a position or lower one to silence the error alone.

### After restoring a database

[The recovery runbook](RECOVERY.md#5-database-lost-restore-from-a-backup) has the
complete order, with the roles, logins, withdrawals and losses put on record that a backup
does not carry. These are the steps that concern publication:

1. Stop enrichment, alerting and intake before the restore. Keep the topics and the
   evidence bucket as they are. Leave the consumer group of enrichment alone.
2. Restore all tables from one backup. Never restore `processing_progress`
   separately. A backup from before the first start on V19 has no positions.
   The worker then reads everything that is retained, as on that first start.
3. As the owner run `SELECT forget_ledger();`. The restored ledger does not
   know what was accepted after the backup, so it must not claim to. Everybody then
   hears of a record from before the next entry of intake that expired or
   cannot be read, and of a damaged one that was set aside shortly
   before the backup, because an entry for it may be missing. [Nobody is named](RECOVERY.md#damaged-records).
4. List the evidence objects written after the backup. Their upload receipts
   are gone. Verify each object as described above and record its receipt
   before starting enrichment. Without one, the worker cannot write the same
   object again. It retries the events of such a batch one by one under new
   keys. An event that was alone in its object is set aside, after all its
   retries. Its receipt names the customer and event, so the period is
   reported incomplete until a replay has stored it.
5. Start enrichment and watch `processing_confirmed.through` pass the time of
   the restore. Keep intake and the gateway closed until `accepted_batches` has no
   rows left except those marked `lost` or `disputed`. The restored ledger does not know what
   was accepted after the backup.
6. With the gateway still closed, put every loss on record again that somebody recorded
   after the backup: lost events, open disputes, interruptions, and what `accept_lost_log`,
   `accept_replaced_topic` and `give_disputed_record` found. Note an interruption for every
   time that the topic lost its log after the backup, because enrichment may not find that
   again. Then compare what the senders
   were told is accepted with what is stored, and [record what is
   missing](#events-that-are-found-missing-later). Last, run `SELECT refresh_earliest_events();` as the
   owner, before any report is read. Otherwise a source that sent events from before it
   was enrolled is left out, and the report on that time can say complete without proof. Steps 11 and 12 of
   [the runbook](RECOVERY.md#5-database-lost-restore-from-a-backup) say how.
7. Move alerting back before starting it, as described below.
8. Check `processing_interruptions` for records that had expired, and
   `set_aside_events` for what is left. Record the missing receipts and replay
   each affected customer.

**After a failover to a replica that lacked the last commits** the same is missing as after a
restore, only less of it. Close the gateway and intake at once. Enrichment has usually gone on
in the meantime, and what `forget_ledger()` looks for lies in the hour before the last
confirmation, which has moved on. So run this as the owner, with the time at which
the new primary took over:

```sql
SELECT forget_ledger();
SELECT note_interruption('<time of the failover>', 'OWNER_UNKNOWN');
```

No report on a period that begins no later than the end of that UTC day is complete then, for
any customer. Before you open either, do steps 5 and 6 above, and repeat the withdrawals,
enrollments and refusals that the new primary lacks, as in steps 5 to 7 of
[the runbook](RECOVERY.md#5-database-lost-restore-from-a-backup). Do steps 7 and 8 above too. Then take a
new backup, and do not use one from before that.

Alerting does not compare its position with the database. Its consumer group
is past every event it handled after the backup, but those alerts and
set-aside receipts are gone. Enrichment does not send the events again if the
backup has their publications as acknowledged. Without this step those alerts
are lost and nothing reports it.

Choose a time before the backup, earlier by at least as much as alerting
lagged behind `audit-events-enriched` then. Record that lag with every backup.
If it is unknown, use `--to-earliest` in place of `--to-datetime`. With
alerting stopped, run this with the time in UTC and check the offsets it prints.
Then repeat it with `--execute` in place of `--dry-run`:

```sh
kafka-consumer-groups.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --group alerting-service \
  --topic audit-events-enriched --reset-offsets --to-datetime 2026-09-01T12:00:00.000 --dry-run
```

An alert that the backup contains is not recorded twice. One that it lacks is
recorded again. Expect a repeated notification for it, unless its rule is in
its cooldown. Events are matched against the rules of now, so one from before
a rule existed can raise an alert too. Alerting cannot read events older than
the seven-day retention of the enriched topic. If its lag reached back
further, list that period as unresolved.

## Local verification and recovery

Use the restricted reconciliation identity described in [DATABASE.md](DATABASE.md). Inside an authorized customer transaction, bind the same verified customer in the query. Return aggregate counts only.

```sql
SELECT count(*) AS pending_batches,
       coalesce(sum(cardinality(event_ids)), 0) AS pending_events,
       coalesce(sum(attempts), 0) AS claims,
       max(now() - created_at) AS oldest_pending_age
FROM event_publications
WHERE customer_id = ? AND acknowledged_at IS NULL;
```

Monitor unsettled receipts alongside raw and enriched consumer lag and dead letters. Resolve unavailable dependencies and restart the worker. A failed validation leaves the batch pending and blocks later batches for that customer. Investigate its canonical evidence and receipts through the restricted reconciliation path. Never mark a failed batch acknowledged, rewrite immutable objects or publish quarantined input. Treat any unresolved discrepancy as a failed verification.

The Docker tests use synthetic data. `PublicationLimitsIntegrationTest` fills the backlog up to each limit. `PublicationTakeoverIntegrationTest` runs two copies as processes of their own and kills the one that is publishing. `PublicationQueueIntegrationTest` exercises rollback, competing workers, stale claims and malformed evidence. `EnrichmentPipelineIntegrationTest` interrupts the publisher before send and rejects local settlement after Kafka accepts the record. It compares deliveries with the exact evidence lines, including the physical retry.

The isolated V16 run passed 148 selected tests in 122 seconds with zero skips. The restart scenario used two customers with a shared event ID. Three canonical events produced three settled receipts and four Kafka records, including one byte-identical retry after the lease expired, which was 30 seconds then. One conflicting submission remained quarantined. No obligation remained pending. This test restarts the publication workers within a running service. Process-level recovery and downstream notification reconciliation require the separate end-to-end check.

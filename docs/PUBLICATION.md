# Publishing committed evidence

Follow the [database upgrade sequence](DATABASE.md#canonical-event-upgrade) before starting enrichment.
Keep the existing partition count and customer routing key. Drain old writers before cutover.

## Acknowledgement boundaries

1. Intake acceptance means the raw Kafka topic acknowledged a submission. The event may still be a replay or conflict.
2. Enrichment writes minimized evidence to S3 first. Each successful conditional PUT commits a separate [upload receipt](DATABASE.md#upload-receipts). An occupied key requires an exact receipt for the bucket, key and whole-object digest. PostgreSQL then commits each first version with its pending `event_publications` batch and the position completed in the raw partition, all in one transaction. After it, raw consumer offsets may advance. Retrying this step creates no second obligation for the same customer and event.
3. Two publication workers per enrichment process poll for committed work, including work left by previous processes. Each leases one customer's oldest pending batch for 30 seconds. Locked or unexpired earlier batches block later work for that customer. Workers skip busy customers and poll again after 100 ms when idle.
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
| Claim or partial send | The lease expires and the next worker retries the entire batch. A worker still holding the row lock must finish or disconnect first. |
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
| Behind the earliest retained record | It records a `RECORDS_EXPIRED` interruption, logs an error and goes on with the earliest record. Those events are lost to storage. Reports on every period up to then become incomplete. |
| Ahead, within the topic | It reads the records again. |
| Beyond the end of the topic | It logs an error, holds every partition of that consumer and confirms nothing. Another topic took this name or the broker lost data. See [below](#a-recreated-raw-topic). |

The first start on V19 finds no rows. It reads the retained raw topic once more,
up to seven days by default. Stored events count as replays, and records that
were set aside before get a second dead letter and their first receipt. If
anything in a partition has expired by then, this also records a
`RECORDS_EXPIRED` interruption, because nothing shows that it was stored.
Reports on periods up to that time stay incomplete.

An unavailable database holds the offset for as long as it lasts. No event
is set aside for it, however many retries pass. Neither is one for a write
that exceeds its deadline. Any other object-store failure that outlasts the
retries still sets events aside, one after the other. Stop
enrichment during a long one, then replay what was set aside.

Every five seconds `ProcessingConfirmer` reads the database clock and then the
end of every raw partition. Once storage has reached all of those ends, that
time becomes `processing_confirmed.through`. A stopped worker, a held partition
or any failed check leaves it where it is. Compare it with the current time to
find a stalled deployment.

### A recreated raw topic

The worker sees that a topic was recreated or truncated only while the topic ends
before the stored offset. **Once new records take it past that offset, nothing
detects it.** The worker goes on from the stored offset and skips every record
below it. Those events were accepted, and reports can still read complete.

So whenever the raw topic was recreated, truncated or restored, whatever its
end offset is now:

1. Stop ingestion and enrichment before anything else is accepted. Collectors
   hold their position and API senders must retry.
2. Compare the retained records of each partition with the stored events and
   `set_aside_events`.
3. As the database owner, set `processing_progress.next_offset` of each
   partition to its earliest offset that is not stored. For a new topic that
   is 0. Ask the sources to submit again what the old topic lost.
4. Start enrichment, wait for `processing_confirmed.through` to pass that time,
   and then start ingestion.

### After restoring a database

[The recovery runbook](RECOVERY.md#5-database-lost-restore-from-a-backup) has the
complete order, with the roles, logins and withdrawals that a backup does not
carry. These are the steps that concern publication:

1. Stop enrichment, alerting and intake before the restore. Keep the topics and the
   evidence bucket as they are. Leave the consumer group of enrichment alone.
2. Restore all tables from one backup. Never restore `processing_progress`
   separately. A backup from before the first start on V19 has no positions.
   The worker then reads everything that is retained, as on that first start.
3. List the evidence objects written after the backup. Their upload receipts
   are gone. Verify each object as described above and record its receipt
   before starting enrichment. Without one, the worker cannot write the same
   object again. It retries the events of such a batch one by one under new
   keys. An event that was alone in its object is set aside, after all its
   retries. Its receipt names the customer and event, so the period is
   reported incomplete until a replay has stored it.
4. Start enrichment and watch `processing_confirmed.through` pass the time of
   the restore.
5. Move alerting back before starting it, as described below.
6. Check `processing_interruptions` for records that had expired, and
   `set_aside_events` for what is left. Record the missing receipts and replay
   each affected customer.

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

If storage is beyond the end of a topic, find out what happened to the topic
first. If its earlier log is really gone, stop enrichment. As the database
owner call `record_processing_interruption(clock_timestamp(), 'RECORDS_EXPIRED')`
and set `next_offset` to 0 for the affected partitions. Never delete the row
or lower an offset to silence the error alone.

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

The Docker tests use synthetic data. `PublicationQueueIntegrationTest` exercises rollback, competing workers, stale claims and malformed evidence. `EnrichmentPipelineIntegrationTest` interrupts the publisher before send and rejects local settlement after Kafka accepts the record. It compares deliveries with the exact evidence lines, including the physical retry.

The isolated V16 run passed 148 selected tests in 122 seconds with zero skips. The restart scenario used two customers with a shared event ID. Three canonical events produced three settled receipts and four Kafka records, including one byte-identical retry after the 30-second lease expired. One conflicting submission remained quarantined. No obligation remained pending. This test restarts the publication workers within a running service. Process-level recovery and downstream notification reconciliation require the separate end-to-end check.

# Publishing committed evidence

Follow the [database upgrade sequence](DATABASE.md#canonical-event-upgrade) before starting enrichment.
Keep the existing partition count and customer routing key. Drain old writers before cutover.

## Acknowledgement boundaries

1. Intake acceptance means the raw Kafka topic acknowledged a submission. The event may still be a replay or conflict.
2. Enrichment writes minimized evidence to S3 first. Each successful conditional PUT commits a separate [upload receipt](DATABASE.md#upload-receipts). An occupied key requires an exact receipt for the bucket, key and whole-object digest. PostgreSQL then commits each first version with its pending `event_publications` batch. The worker then stores how far it has completed each raw partition, and raw consumer offsets may advance. Retrying this step creates no second obligation for the same customer and event.
3. Two publication workers per enrichment process poll for committed work, including work left by previous processes. Each leases one customer's oldest pending batch for 30 seconds. Locked or unexpired earlier batches block later work for that customer. Workers skip busy customers and poll again after 100 ms when idle.
4. Each receipt must match the committed customer, event IDs, evidence keys and line digests. The publisher checks the entire JSONL batch before sending anything. Each Kafka value is the original minimized UTF-8 line without its LF. Verification uses the committed copy and requires no S3 read permission.
5. A competing claim scan can briefly lock an already leased receipt. The lease holder waits up to five seconds for the row lock, then checks expiry again using the database clock. A timeout or expired lease leaves the batch pending without a send. The worker holds the lock while it submits all lines in order, keyed by customer, and waits for all broker acknowledgements. The idempotent producer uses `acks=all`. A conditional update records `acknowledged_at` only for the current token and unexpired lease. The database clears the temporary payload and keeps the references and attempt count.

An acknowledgement confirms broker acceptance. It says nothing about alert matching, delivery to a notification provider or Kafka retention. Each active send occupies one database connection. Budget connections for the workers alongside the raw consumers, retention and probes.

## Interruptions

| Last completed step | Recovery |
| --- | --- |
| Object upload with no receipt | The record is set aside after bounded retries, with a dead letter and a durable receipt. Verify the object, record its upload and [replay the customer](DELIVERY.md#replaying-one-customer). |
| Storage commit, before the position is stored | The batch is processed again. No second canonical event results. |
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
The check also covers a database that was restored under a running worker.

| Storage compared with the consumer | Result |
| --- | --- |
| No row | The worker starts the row at its own position. |
| Behind | It goes back to the stored offset. Events that are stored already count as replays. |
| Behind the earliest retained record | It records a `RECORDS_EXPIRED` interruption, logs an error and goes on with the earliest record. Those events are lost to storage. Reports on every period up to then become incomplete. |
| Ahead, within the topic | It reads the records again. |
| Beyond the end of the topic | It logs an error, holds every partition of that consumer and confirms nothing. Another topic took this name or the broker lost data. |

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

### After restoring a database

1. Stop enrichment and alerting before the restore. Keep the topics, consumer
   groups and evidence bucket as they are.
2. Restore all tables from one backup. Never restore `processing_progress`
   separately. A backup from before the first start on V19 has no positions,
   and the worker would skip what that backup lost. In that case have the
   database owner insert a row with `next_offset` 0 for every raw partition.
3. List the evidence objects written after the backup. Their upload receipts
   are gone. Verify each object as described above and record its receipt
   before starting enrichment. Without one, the worker cannot write the same
   object again. It retries the events of such a batch one by one under new
   keys. An event that was alone in its object is set aside, after all its
   retries. Its receipt names the customer and event, so the period is
   reported incomplete until a replay has stored it.
4. Start enrichment and watch `processing_confirmed.through` pass the time of
   the restore. Then start alerting. Expect repeated notifications for alerts
   that the backup did not contain.
5. Check `processing_interruptions` for records that had expired, and
   `set_aside_events` for what is left. Record the missing receipts and replay
   each affected customer.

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

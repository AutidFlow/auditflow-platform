# Evidence replay and alert delivery

## Before enabling traffic

Run the schema job through V22 or later before starting the new sender.
Drain old workers first. Reconcile existing receipts and pending attempts
after migration. Start enrichment and alerting with separate runtime
logins. Only the trusted provisioning process may change destination approvals.
Keep the primary database authoritative. A replica that lags behind revocation
is unsuitable for this check.

1. Provision rules through the authorized gateway or the separate local demo
   seed. The sender no longer loads `ALERT_RULES_FILE` on startup. Verify
   the customer's enabled rules before enabling traffic.
2. Obtain customer approval for a specific Slack webhook or the complete,
   ordered list of email recipients. Bind that approval to the customer ID.
   Keep the authorization record in the restricted provisioning system.
3. Configure the per-customer entries in `ALERT_SLACK_WEBHOOKS` or
   `ALERT_EMAILS` through the secret manager. Entries use
   `customer=destination`, separated by commas. Within a customer's email
   destination, separate addresses with semicolons. Configure the verified
   sender in `ALERT_EMAIL_FROM` for email. Set `AUDIT_CONSOLE_URL` to the
   trusted HTTPS console origin, for example `https://console.example`.
   Omit credentials, paths, query strings and fragments. Verify that the
   origin belongs to this deployment before enabling delivery. Only isolated
   fixtures using the sole `test` profile default to a loopback console.
   Legacy global destinations are ignored.
4. Provision one row per approved customer and channel in
   `alert_destination_approvals`. The primary key is `(customer_id, channel)`.
   The channel is `slack` or `email`. Compute `destination_sha256` privately
   as lowercase hexadecimal SHA-256 of the exact UTF-8 destination without
   a trailing newline. For Slack, trim the configured HTTPS URI without
   rewriting it. For email, trim each address and join the ordered addresses
   with a single semicolon. A changed recipient list requires new approval.
   Send only the fingerprint to the database. Treat fingerprints as sensitive.
5. Verify one permitted and one denied route per channel with local synthetic
   fixtures. Check destination, body, customer, notified channels and delivery
   status. Stop rollout on any unexpected send, missing approval or skipped
   test. Never use a production endpoint for this check.

## Following an alert to evidence

The listener checks the Kafka customer key and minimizes each event before
matching rules. For each candidate alert it hashes the sorted UTF-8 evidence
line, excluding the line break. The database must confirm that digest for
the same customer and event ID in current or retired evidence. An unrelated
candidate creates no alert and consumes no cooldown. A replay of the same
customer, rule and event has the same alert ID. This protection applies
even when no notification succeeded.

The receipt keeps the object key and line digest through suppression,
retries, rule deletion and event retention. Notifications carry the existing
authenticated console link. The object key and digest stay behind sign-in.
If the exact event is unavailable, a notification omits its details.

Open **Alerts**, select the alert and expand **Evidence file**. Compare the
object key and SHA-256 with the original JSONL object and line. Confirm the
customer and event ID inside that line. The file digest covers the complete
object, including line breaks. The line digest covers one event without its
line break. The alert confirms a match to a committed reference. It does
not check subsequent object availability or retention policy.

**Unverified legacy evidence** means the alert predates these checks.
An event ID alone cannot identify the original evidence. V17 closes
outstanding attempts on these alerts without sending. Review the
[upgrade outcomes](DATABASE.md#alert-evidence-upgrade) with the customer.

## Revocation and failure

Delete the approval row and commit to revoke a route. Replacing a fingerprint
invalidates the old route at the same commit. Each attempt, including a retry,
checks the primary database for that exact customer, channel and destination.
The check precedes the network call. A request that already passed the check
can still finish. For a hard cutover stop dispatchers, wait for in-flight
requests, revoke, change configuration and restart with the approved mapping.

No configured or approved destination means no send. The dispatcher records
`FAILED` when no channel has a confirmed receipt and `PARTIAL` when only
some channels have receipts. The alert list and details show unconfirmed
channels separately. The API field `undeliveredChannels` means configured
channels without a recorded success. A missing receipt cannot prove that
the provider rejected or missed a message.
An unavailable, recovering or read-only approval store prevents sending
and uses bounded retries. The primary check and approval lookup share
one SQL statement. A missing approval is a refusal, so correcting a route
does not automatically resend a settled alert.
`audit.alerting.log-only=true` suppresses outbound calls and records
non-delivery. It cannot serve as evidence that a recipient was told.
Review `notified_channels` before any recovery action. Each attempt locks
one pending alert and the turn of its customer during a single channel's
approval check and send. A competing worker skips them even after lease expiry.
The lookup has a two-second statement timeout and each outbound call a
five-second timeout. Budget one database connection per active sender plus
room for claims, recording and rule refresh.

A successful channel commits before the next channel starts. Remaining work
gets a fresh lease. A replacement worker checks the attempt number and sends
only outstanding channels. V14 prevents the runtime from erasing completed
channels or reopening `SENT`, `PARTIAL`, `FAILED` and `SUPPRESSED` rows.
After a worker failure the lease has to expire. PostgreSQL ends the session of
an instance that vanished or stands still after 10 seconds. A crash or lost database session after remote acceptance and before
the channel commit can still produce a duplicate. So can an answer that is
lost or takes longer than the timeout, because the channel is then tried
again. `alert_history.failures` has the reason for every further attempt, in the
order of the attempts: what each channel answered, such as `slack: HTTP 503`, or
`interrupted` if the attempt left no result. `not recorded` stands for
attempts from before V22. Reconcile uncertain sends
with receiver records before any manual recovery.

## Fairness between customers

A customer has one alert on its way at a time, in all instances of the alerting
service together. `alert_turns` has one row for each customer that ever had an
alert to send. It names the alert on its way and the time from which the next one may
be claimed. Whoever has waited longest since its last turn is next, however
many alerts the others have.

| What happens to an alert | How long the customer's other alerts wait for it |
| --- | --- |
| The receiver refuses it or answers with an error | No longer than the attempt. The alert itself is tried again later, at most six times in about half an hour. |
| The receiver hangs or approvals cannot be read | At most 7 seconds for each channel of the alert: 2 for the approval and 5 for the answer |
| The instance dies or stands still | At most 27 seconds: an attempt for a first channel, the lease of 15 seconds and the poll interval of 5 |
| The receiver answers 429 with `Retry-After` | As long as it asked for, at most 10 minutes, in all instances |

A dead instance also leaves behind the partitions of the enriched topic that it read.
Kafka gives them to another instance after 15 seconds without a heartbeat. Until then
nobody records new alerts for the customers in them, whatever their receivers do.
An instance that stands still while it records alerts also has the rules of those customers locked.
PostgreSQL ends its session after 10 seconds, or another instance does after at most 15 if it stopped in the middle
of sending a statement. So the next reader of the partition finds the rules free, and records the same alerts
once. A change of one of these rules waits as long, and fails if that takes more than 10 seconds.
The other way round, a gateway that stands still while it changes a rule holds up the alerts of
that partition for at most 10 seconds.

The lease and the poll interval are `audit.alerting.delivery.lease` and
`poll-interval`. A longer lease makes customers wait longer after a crash. It does
not protect an active send, because the lock does that.

A customer whose last attempt kept a worker for more than a second counts as slow.
All slow customers together get at most half of the workers of each instance,
4 of 8 by default. The rest is left to the others, however many receivers hang.
The next quick answer ends that, whether it is a success or an error.

Among the slow customers, those whose receiver answered late take turns with those whose
receiver gave no answer at all. So a receiver that works but was late once does not wait
for all that hang. Its next alert is claimed when one or two of the workers for slow
customers are free again, usually within 10 seconds.

An instance with a single worker gives slow customers half of its time instead. After each
of their attempts the worker is free for the others for as long as the attempt took.

Three limits follow from this:

- A receiver that begins to hang holds a normal worker once, for up to 7 seconds for each
  channel. If many begin at the same moment, the others wait for that first round. With 8 workers
  in each of two instances and 48 such receivers with one channel, that is about 15 seconds.
- Customers whose receivers hang wait for each other. That also holds for a working receiver
  that missed a single answer. A round takes 5 seconds for each of these customers, divided by the workers
  for slow customers in all instances: 30 seconds for 48 of them and 8 such workers. It takes up to
  twice as long while receivers that answer late have alerts too.
- Customers whose receivers always answer late wait for each other as well, and for every second
  turn of those that hang.

### Are alerts late?

Two gauges of the alerting service say so, for all customers together and without naming one. Every instance reports the same value.

| Gauge | Meaning |
| --- | --- |
| `auditflow.alerting.pending` | Alerts that are not settled, also those that will be tried again later |
| `auditflow.alerting.oldest` | Seconds since the oldest alert that waits was recorded. Left out are alerts whose next attempt is planned for later, and those of a receiver that asked us to wait. |

Create an alarm for an `oldest` above 30 seconds for longer than a minute. A retry that is due counts again with the full age of its
alert until the attempt is over, so a receiver that fails causes short peaks. If the value stays high, look for the customers,
as the database owner:

```sql
SELECT h.customer_id, count(*), min(h.triggered_at)
  FROM alert_history h JOIN alert_turns t ON t.customer_id = h.customer_id
 WHERE h.delivery = 'PENDING' AND h.evidence_sha256 IS NOT NULL AND h.customer_id <> ''
   AND (h.alert_id = t.alert_id OR h.next_attempt_at <= now() AND (t.alert_id IS NOT NULL OR t.free_at <= now()))
 GROUP BY 1 ORDER BY 3 LIMIT 20;
```

It counts the same alerts as the gauge: also the one that is on its way, and none of a receiver that asked us to wait.

A few customers mean receivers that hang or answer slowly, and [only they wait](#fairness-between-customers). Many mean that
the service itself is behind. The gauge begins when an alert is recorded. What waits before that shows up in the
[raw stage](RECOVERY.md#first-checks-in-any-incident), in the [queue for publication](PUBLICATION.md#how-much-may-wait) and in the consumer lag of the enriched topic.

## Dead letters and legacy evidence

Monitor both `audit-events.DLT` and `audit-events-enriched.DLT`. Restrict
access to the appropriate recovery staff. Use the original topic, partition
and offset headers to locate failures. Do not paste payloads into tickets.

- Either consumer writes a receipt to `set_aside_events` in the transaction
  that also sends the dead letter, before the offset passes. It names the
  record's position and, if the record proves them, its customer, event and
  source. For a damaged raw record [the ledger](RECOVERY.md#damaged-records)
  names the customer and source, or nobody. For a damaged enriched one nobody does.
  The dead letter of a record without a customer has no key. If the receipt at a position is already there,
  but of another event, the consumer logs an error and holds the offset. Both
  topics' receipts carry the topic ID, so a topic that was created again
  does not cause this. An enriched topic that lost its log and kept its ID does.
  Then, as the database owner, set `log_lost_at = now()` on the receipts with
  `consumer = 'alerting'` and `log_lost_at = 'infinity'` that were recorded before
  the loss. A receipt outlives the dead letter, which Kafka drops after seven days by
  default. Replay before then.
- An event in the raw dead-letter topic is missing from storage. Fix the cause,
  then [replay the customer](#replaying-one-customer). The receipt stays and
  counts as resolved once an event with the same content is stored or retired.
  A different event under the same ID does not resolve it. If that one was first,
  the replayed event becomes a conflict, and the report counts it as one.
- An event in the enriched dead-letter topic is stored already. Only its rules
  were not checked. Fix the cause and [replay it](#replaying-one-customer) with
  `--consumer=alerting`. The alert ID comes from the rule and the event, so
  nothing is alerted twice. Alerting still checks the digest against the stored
  event, and an event that does not match raises no alert. The receipt stays,
  because it only says that alerting gave up once. Rules apply as they are now.
- A marker with `replayable` set to `false` contains no original payload.
  Resolve it with the source owner. Obtain a fresh authorized submission after
  fixing the issue. Never infer a tenant from the marker or republish it.
- Treat pre-upgrade queues and dead letters as sensitive. Keep them restricted.
  Do not bulk-forward them or copy their headers. Reconcile unverified records
  with the source owner. Legacy events can have no source ID. Leave historical
  evidence intact and never invent provenance.

Both consumers remove raw log content and redact SQL literals on replay.
New evidence digests describe the minimized bytes. The recovery path builds
new dead letters with only the three source coordinates as headers. Existing
immutable objects and previously written Kafka records remain unchanged.

## Replaying one customer

[The runbook](RECOVERY.md#4-events-set-aside) says when to replay and what to check afterwards.

The command is in the enrichment image and runs once. It needs
`KAFKA_BOOTSTRAP_SERVERS`, and `SPRING_PROFILES_ACTIVE=aws` where Kafka uses
IAM. Give it an identity of its own that can read `audit-events.DLT` and
write `audit-events`. For `--consumer=alerting` it needs the same on
`audit-events-enriched.DLT` and `audit-events-enriched`. It uses no database
and no consumer group. Without `--consumer` it replays for enrichment.

```sh
java -cp /app/app.jar com.auditflow.enrichment.Replay --customer=helios-payments
java -cp /app/app.jar com.auditflow.enrichment.Replay --customer=helios-payments --execute
java -cp /app/app.jar com.auditflow.enrichment.Replay --customer=helios-payments --consumer=alerting
```

Locally, with the demo running:

```sh
docker compose -p auditflow-demo --profile demo run --rm --no-deps --entrypoint java enrichment-service \
  -cp /app/app.jar com.auditflow.enrichment.Replay --customer=helios-payments
```

1. Get authorization for this customer. Fix what kept the events from being
   stored, or they are set aside again.
2. Run it without `--execute`. It sends nothing and prints how many events it
   would republish and how many dead letters under this customer's key it
   refuses. It never mentions other customers.
3. Run it with `--execute`. It reads up to the end that the topic had when it
   started and republishes each distinct event unchanged under the customer's
   key. It refuses markers, unreadable or unminimized events, another payload
   customer, invalid IDs, and letters without exactly the three coordinates of
   the topic that the consumer reads.
4. After any failure run the same command again. Storage recognizes an event
   that it already has by its customer, ID and source digest. That holds for
   events that intake stamped with their arrival time too.
5. Confirm that the events are stored and published, or that their alerts
   exist. Take refused letters to the source owner.

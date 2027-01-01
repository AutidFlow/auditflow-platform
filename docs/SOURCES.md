# Enroll and operate event sources

Use one permanent source ID per customer integration. A source ID and a MySQL server UUID each belong to one enrollment for their lifetime. A customer's separate integrations need separate credentials. The customer and event ID still form the event identity, so API integrations must coordinate their event ID namespaces.

## Before accepting events

1. Pause intake and stop collectors. Preserve checkpoints and quarantine files. Apply the shared migrations, including V11 for enrollment and V12 for event attribution, with the migration identity. Verify the source registry exists on the writable primary.
2. Provision a restricted login with only the `auditflow_ingestion` workload role. Supply `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME` and `SPRING_DATASOURCE_PASSWORD` to ingestion through the deployment secret store. Use the PostgreSQL primary endpoint with authenticated TLS. Do not use a replica or an eventually consistent routing layer.
3. Verify ownership using the approved source inventory. For MySQL, compare `SELECT @@global.server_uuid` against the inventory. Verify that **every schema and every principal** on the server belongs to the same customer or an authorized system service. The general log spans the whole server. A database name or server UUID alone cannot prove sole tenancy. Refuse shared or unverified servers. Recheck this fact before any tenancy change, restore or replacement. Cloned instances must have distinct UUIDs.
4. As the trusted provisioning identity, insert one row into `ingestion_sources` with `source_id`, `customer_id`, `kind` and a non-sensitive approval reference in `approval_ref`. For an API use `kind = 'api'`. For an approved MySQL source use `kind = 'mysql'`, `dedicated = true` and its verified UUID in `mysql_instance`. The ingestion login has no direct access to these rows. Customers can read the ID, kind and enrollment dates of their own sources, never the approval reference or server UUID. A provisioning login that does not own the table needs [its own row policy](DATABASE.md#coverage-and-recovery-records). Then add the source ID, customer, kind, instance, approval reference and the exact `enrolled_at` to [the list of changes](RECOVERY.md#5-database-lost-restore-from-a-backup). After a restore from an older backup nothing else says that this source exists, and a report can read complete without it.
5. Call `issue_ingestion_credential(source_id, 0)` from a trusted provisioning transaction. Store the returned credential ID for revocation. Deliver the token directly to the source secret store using a secure client with result logging disabled. Never copy tokens to terminal output, tickets, repository files, diagnostics or general-purpose logs. The registry persists only a SHA-256 verifier. A lost token requires replacement.
6. Start ingestion with the default secure mode. Confirm readiness and make one synthetic request through each replica before enabling traffic. Check event attribution, rejected foreign claims and redaction. Stop if any check fails. After upgrading, verify no old instances accepting static credentials remain reachable.

## Synthetic intake

The local Docker demo uses the explicit `local` Spring profile with public synthetic credentials and isolated storage. Static token maps are confined to that mode. Open intake additionally requires `audit.ingestion.allow-open=true`. Never point these modes at real infrastructure. Do not mix the local profile with another profile.

Start a fresh [Compose project](../docker-compose.yml) with its own Kafka volume. Keep the default `audit-events` topic, leave MSK IAM disabled and use a single broker at `kafka:19092` inside Compose or `localhost:9092` on the host. Testcontainers may advertise a mapped port on `localhost`, `127.0.0.1` or `host.docker.internal`. Before creating the topic or producer, ingestion checks that the broker advertises that exact endpoint and the dedicated demo KRaft cluster ID. The [signed test stack](../docker/stress/compose.yml) has a different ID.

Stop intake if the broker is unavailable at startup or verification fails. Check the selected profile, listener, project and volume. Older Kafka volumes retain their original IDs. Preserve them and start a separate fresh project for synthetic data. Never relabel, reformat or delete an existing volume to pass the check. The ID is public and guards against configuration mistakes. Isolate the network and downstream services, prevent listener replacement and restart ingestion after any broker change to repeat verification.

The demo also provisions a read-only marker for the collector in `auditflow_fixture.synthetic_source` on its disposable MySQL server. Each local page requires exactly one row with the configured synthetic customer and that server's UUID on the same connection used to read the general log. The local intake URL must use a loopback address or the isolated Compose service `http://ingestion-service:8081`. The marker guards against configuration mistakes. Never grant the collector or demo shop account permission to change it. If it is missing or mismatched, preserve the existing volume and start a fresh, isolated demo. Never mark an ordinary source for local collection.

## MySQL collector

Set `AGENT_CUSTOMER_ID`, `AGENT_SOURCE_ID` and `AGENT_MYSQL_INSTANCE` from the enrollment. Supply `AGENT_INGESTION_TOKEN` and the read-only MySQL account through the secret store. Use an authenticated HTTPS ingestion URL and a verified TLS MySQL connection. Enrolled collectors require HTTPS even on loopback. Grant the database account only the read access needed for the general log. Use a private, persistent volume per enrollment for `AGENT_CHECKPOINT_FILE` and its adjacent quarantine.

The collector preflights the binding at `GET /api/v1/source/verify`. A 204 confirms the credential, customer, source and instance. It verifies the server on the session used to read the log. Ingestion checks the binding again on every publish. The collector rechecks approval before moving the checkpoint, even on an empty page. A refusal or registry outage holds the cursor for retry. See [coverage](#coverage) for what else must succeed first. A server identity mismatch stops collection.

The token goes in `X-Audit-Token`. MySQL requests also send `X-Audit-Customer`, `X-Audit-Source` and `X-Audit-Instance`. The verified enrollment determines the recorded source ID. A conflicting customer or source rejects the entire batch with 403. Nonempty `rawLog` is a field validation error for that item. New source clients should omit it. SQL literal redaction runs before publication. Approved identifiers, resource names and other permitted fields can still contain personal data. Apply source-side minimization.

Before you enroll a source, compare the rows that it logs per second with what one collector can read. Each poll reads up to 20 pages of `agent.batch-size` rows and then waits for `agent.poll-ms`. With 500 rows and 15 seconds that is less than 667 rows per second, and it gets less as the log grows. See the [local measurement](../docker/stress/README.md#measure-the-enrolled-mysql-collector) and how to repeat it. The agreed rate is [250 rows per second for one collector](CAPACITY.md#one-mysql-collector).

## Coverage

An enrolled collector confirms each period it has delivered, so that a report can tell missing activity from no activity. Ingestion takes the customer and source from the credential. The binding headers must match, and a claim has only `from`, `to` and `reason`. Any other field is refused.

`GET /api/v1/source/coverage` returns the credential's own `confirmedThrough`, or an explicit null when nothing was ever recorded. `POST` records a claim of at most 1 KiB and returns the resulting time. One that does not arrive within 20 seconds is a 408 and can be sent again. A refusal is 403, an invalid period or reason is 400 and a registry outage is 503. API sources get 403. Coverage has two database connections of its own beside the eight for events. Each source can have one such request in progress, and ten per second with a burst of 100. Beyond that the answer is 429 with `Retry-After`, and the collector repeats the page after that time. The local synthetic profile claims nothing.

For each page the collector delivers the events, records the coverage, checks the enrollment again and only then saves the checkpoint. A failure anywhere repeats the page with the same event IDs and the same claims, after the usual backoff. An event ID always stands for the same content. Whether a login is one event or two depends on where a page ended: with its first use on the same page it is one `LOGIN_SUCCESS`, otherwise a `LOGIN_ATTEMPT` and, once a later page shows that use, a separate `LOGIN_SUCCESS`. A session that is refused a database right after it connects is a `LOGIN_FAILURE`. If it goes on, it was logged in after all, and a separate `LOGIN_SUCCESS` follows, also on the same page. That one, and a success on a later page, is reported only if the server says when it started. Otherwise the session could be another one with the same number. All these IDs differ, so reading the log again in other pages can add the others for the same login. All times are from the clock of the source database.

A claim continues the previous one from the saved checkpoint. These breaks leave a gap instead:

| Reason | When | The gap ends |
| --- | --- | --- |
| `CHECKPOINT_LOST` | There is no checkpoint, but the registry has coverage. Rows still in the log are replayed from 28 hours before the last confirmed time. | When the collector started again. The replay cannot show that the log is whole. |
| `LOG_REPLACED` | The last row read is no longer where it was. The new log is read from its start. | When that was noticed. |
| `RECORDING_OFF` | The log was off or unreadable, or [a session may have left it](#sessions-outside-the-log). A logging setting that changed between two polls counts too, and so does every restart of the server, because the log can have been off in between. A restart clears the record of earlier changes. | When the log was first seen working again. Until then the gap shows as the last proven moment and nothing more is claimed. |
| `EVENTS_REFUSED` | Ingestion permanently refused an event, which is now only in quarantine. | At the time of the event. Several on one page give one gap that encloses all of them. |
| `TIMES_UNCERTAIN` | A row of the log is dated [with another time than when it was written](#rows-with-another-time), or can be, after a silence in the log. | When its page was read. It starts at the last confirmed time. |

Coverage starts at enrollment, once the first page is read. Events that `AGENT_STARTUP_LOOKBACK` finds from before are delivered, but that time stays unproven, and reports on it list the source. A first page with a refused event starts with `EVENTS_REFUSED` and can be followed by `LEDGER_BEHIND` up to the enrollment. `LEDGER_BEHIND` later on means that the registry has less than the collector confirmed, for example after restoring it from a backup. It reaches up to the checkpoint, and another break that is found at the same time gets its own gap after it. If the source was enrolled after that backup, its first span starts with this reason.

If the collector stops after recording a break and before saving its checkpoint, the next start finds the break again and records a second gap next to the first. It never shows less than was lost. For a first enrollment this reads as a lost checkpoint and replays up to 28 hours from before it. Repeated gaps with the same reason that touch become one, also when gaps with other reasons touch them.

The registry keeps up to 240 breaks per source and hour one by one, one for each page at the default `agent.poll-ms` of 15 seconds. A source that breaks more often gets wider gaps for the rest of that hour. They take in the short periods that were proven between the breaks. Every reason stays listed and no gap is left out, but where exactly each of them began and ended is lost. A collector that catches up on a log full of refused events can get there too. Find out why they are refused.

Keep the clock of the source database right. The registry refuses a claim that ends more than five minutes ahead of its own clock, and the collector holds the checkpoint until that time has come. A session can date its log rows in a time zone of its own. A refused event that seems to come from the future counts at the time its page was read.

### Rows with another time

**Use one fixed time zone for the server and all its sessions, preferably UTC.** MySQL writes `event_time` into the log table as text, in the time zone of the session. After `SET time_zone` a row can be up to 28 hours off. A daylight saving change does the same to everybody once a year, when an hour repeats. The event keeps the time that the log gives it, so it is listed in a report on another period.

The rows are in the order in which they were written. The collector compares each with the latest time before it, also across pages and restarts. A row that is more than 30 seconds behind that, or more than 30 seconds after its page was read, is misdated. The true time can only be between the last confirmed time and the reading of the page, so all of that becomes a `TIMES_UNCERTAIN` gap, whether the event was accepted or refused. A clock of the server that jumps looks the same and gets the same gap. After a jump back, it grows until the clock has caught up. Two time zones are at least a minute apart, and rows of busy sessions are out of order only by the moment that they wait for each other.

To end these gaps, find the account in the misdated events and the client that sets `time_zone`. Remove that setting, for example `forceConnectionTimeZoneToSession` or an initial statement of a connection pool. Set `default_time_zone = '+00:00'` on the server, and reconnect all clients including the collector. Gaps that are there already stay.

**The order alone cannot show every shift.** A row looks right if nothing else was logged for as long as it is off. While the collector reads, its own queries are in the log every 15 seconds, so there is no such silence. It reads nothing while it is stopped, and also while ingestion is unavailable or a delivery waits for its next attempt. After more than 30 seconds without any row, a session with a time zone of its own can have written one that looks right. The collector therefore remembers whether a statement that names `time_zone` and has the word `SET` was logged since the server started. It searches the whole statement, and one that only looks like it, such as an `UPDATE` of a column with that name, counts too. Once there was one, each such silence becomes a `TIMES_UNCERTAIN` gap, whether or not a row was misdated. A quiet server on which nobody set a time zone gets no gap. An `agent.poll-ms` of 30 seconds or more makes every pause between two readings such a silence.

A restart of the server ends this, except after a `CREATE` or `ALTER` of a routine, trigger or event with such a statement in it. Whoever calls it has that time zone afterwards, and MySQL logs only the call. So each such silence becomes a gap for the rest of the enrollment, also after the object is dropped. It cannot be seen that a session has another time zone if

- the statement is older than the oldest row that is still in the log at enrollment, or was lost with a replaced log or while the log was off
- the session calls a routine that sets it, and the routine is older than the oldest row that was in the log at enrollment or puts the statement together from parts. MySQL logs the `CALL` and not what the routine does. Search `information_schema.routines` for `time_zone` and for `PREPARE`.

MySQL 9 does log the statement that `init_connect` runs, at each login and also after a restart, and the final text of a prepared one. After `SET PERSIST time_zone` and a restart all sessions have the same zone again. A `SET_VAR` hint does not change how rows are dated.

If the clock was ahead and steps back, the period confirmed last can end up to five minutes in the future. A break found before that time has come gets a gap that also reaches back over those five minutes. A break found only after it cannot be told from one that happened later, so its gap starts where that period ended. Correct a clock gradually, and check the logging settings after any step.

### Sessions outside the log

`sql_log_off` takes a session out of the general log. MySQL logs the statement that sets it and nothing that the session does afterwards, and a connection pool can keep such a session for days. The collector goes on delivering what is logged, but it claims nothing more in these cases:

| Seen in the log or the server's settings | Coverage starts again |
| --- | --- |
| Somebody set `sql_log_off` globally, or a session set its own | After a restart of the server, which ends those sessions |
| Any other statement that names it, unless [it is certain that it cannot set it](#statements-that-only-mention-it). It counts although it failed, because MySQL logs a refused attempt just like a successful one. Any account that can log in can therefore end coverage. | After a restart of the server |
| A statement that is longer than the collector reads and names `sql_log_off` anywhere, also in its data. The collector reads a sixteenth of its memory at most. MySQL searches the rest, so other long statements, such as a large `INSERT`, end nothing. | After a restart of the server |
| Any statement of 16 MB or more. The log itself cuts it there, so nobody can say what followed. | After a restart of the server |
| Any statement of 16 MB or more that starts with `CREATE` or `ALTER` and does not show that it is about something else, such as a `TABLE`, or that is cut before it shows what it does. One with a comment that only some servers run, `/*! ... */` or `/*M! ... */`, does not show it either. With `log_raw` the same goes for each statement in it. | Never for this enrollment, as below |
| One of these long ones that also has the word `CREATE` or `ALTER`, and `PROCEDURE`, `FUNCTION`, `TRIGGER`, `EVENT` or `LIBRARY`. With `log_raw` a routine can stand behind a harmless first statement. | Never for this enrollment, as below |
| `CREATE` or `ALTER` of a routine, trigger, event or library whose text names `sql_log_off`, also inside of a `PREPARE`. What it does later is not logged, and a restart does not remove it. | Never for this enrollment. A server UUID has one enrollment for its lifetime, so it takes a new server with its own UUID, without that object. |

A statement that the collector has all of is delivered as an `AUDIT_CONFIG_CHANGE`, a longer one can have its own verb. Both name the account that sent it. Restrict who may set `sql_log_off` and who may create routines.

Rows are dated in the time zone of the session that wrote them, up to 28 hours from what the server would write. A statement dated less than that before the last restart counts as one from after it, and then takes another restart.

The collector also claims nothing while it cannot read when the server started and what was changed since. Both come from `performance_schema`, which every account can read from MySQL 8 on. Older servers deliver events without coverage. The tests run on MySQL 9.

At the first enrollment, without a checkpoint and after an upgrade the collector searches the rows that are still in the log for such statements before it claims anything. **It cannot see these:**

- A session that left the log before the oldest row that is still there. MySQL 9 records a change of the setting in `performance_schema.variables_info`, so there this shows until the next restart. Restart an older server right before enrolling it.
- A routine, trigger or event that existed before the oldest row, or that builds the statement from parts or reads it from a table, so that its text does not name `sql_log_off`. Search `information_schema.routines`, `triggers` and `events` before enrollment, and restrict `CREATE ROUTINE`, `TRIGGER` and `EVENT` afterwards.
- With `log_raw`, a routine, trigger or event behind another statement, if the words that define it come after the 16 MB that the log keeps or after what the collector can read with certainty. Such a statement ends coverage, but only until the next restart. Search again before that restart.
- A name with an accent, such as `sql_lög_off`, in a statement that is longer than the collector reads and not valid UTF-8, if it comes after the part that the collector reads and that part is harmless. A large picture looks the same.

[The runbooks](RECOVERY.md) say what to do about each of these gaps. None of them closes one.

#### Statements that only mention it

What an application stores, searches for or reads ends nothing, whatever its users typed:

- `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `SHOW` and other statements that neither set a variable nor run their data
- `CREATE` and `ALTER` of something that does not act later, such as a `TABLE`, `VIEW` or `USER`.

That holds only if it is certain how MySQL reads the statement and if no procedure can get the text from it. These end coverage if they name the setting, even in a string:

- `CALL`, as in `CALL add_note('...')`. A procedure can run the text that it is given, as `sys.execute_prepared_stmt` does, and MySQL logs only the call. Store what users type with an `INSERT` instead.
- one that has a user variable in it, as in `SET @note = '...'`, `SELECT ... INTO @note` or `@note := ...`. A procedure can run what the variable holds.
- one with a comment that only some servers run, `/*! ... */` or `/*M! ... */`, outside of strings
- one that is a `SET`, `CREATE` or `ALTER`, or has an `@` or a semicolon that something follows, also in a string, if the end of a string or name depends on the session: a backslash before a quote, or a character that is not ASCII before a backtick or before a backslash and a quote. If an application writes a quote as `\'`, a user who types a quote, a semicolon or `@`, and the name of the setting can therefore end coverage. Let the driver send parameters or double the quotes.

MySQL ignores accents in the name, so `sql_lög_off` counts as well. In a statement that is longer than the collector reads and not valid UTF-8, nobody can search for such a spelling. It ends coverage unless the part that the collector reads consists of harmless statements, such as an `INSERT` with a picture. If the end of a string in that part depends on the session, only `INSERT`, `REPLACE` and `UPDATE` count as harmless.

## Check event attribution

Open the event or its linked alert in the console and compare **Source ID** with the enrollment. The detail APIs return it as `context.sourceId`. A rule such as `sourceId == 'mysql-eu'` uses the recorded source in both previews and live matching. Evidence reports have a `source_id` column in CSV and show `source=` before the evidence pointer in text.

Older events without attribution keep a null source. The console displays **Not recorded**, the CSV cell is empty and the text report shows `source=-`. Do not infer historical ownership from a current credential.

## Rotation and withdrawal

- Credentials expire after 90 days. Rotate early. Call `issue_ingestion_credential(source_id, overlap_seconds)` again with a short overlap between 0 and 86400 seconds. Only the immediately preceding active credential may overlap. Both credentials share one source and the customer's existing per-replica quota.
- Deploy the replacement to the source and verify receipt. Revoke the previous credential by setting its `revoked_at` to the current timestamp using its credential ID. For urgent revocation, skip overlap. Disable the entire source by setting its `retired_at` timestamp before any ownership change. Retirement is permanent. Add every withdrawal to [the list of changes](RECOVERY.md#5-database-lost-restore-from-a-backup) with its exact time, or a restore undoes it.
- Acknowledge changes only after the provisioning transaction commits on the primary. Subsequent requests resolve grants directly there. Requests already authorized may complete. Verify withdrawal on every replica. Record commit time, first denial per replica and upstream administrative delay separately. Unknown, withdrawn and expired credentials receive 401. A registry outage returns 503. Pause traffic if replicas disagree.

## Checkpoint migration and recovery

Upgrade ingestion before the collectors. A collector of this release holds its checkpoint until ingestion records coverage. A bound checkpoint from the previous release stays valid, and delivery goes on from its position. Coverage starts at the upgrade, because that release did not record replaced logs or restarts as gaps. If the registry already has coverage, for example after a rollback, the upgrade reads as a lost checkpoint.

Do not silently reuse an old or unbound checkpoint. The collector now binds the cursor to the customer, source and actual MySQL server. Event IDs include the source and instance to avoid collisions. This changes the ID namespace for rows replayed from a previous release.

Before upgrading, drain the old collector, pause writes at a verified boundary and preserve its final receipt, checkpoint and log. Start the newly enrolled collector with a **fresh checkpoint path** only after verifying that boundary. With writes still paused, confirm the first durable checkpoint and then resume writes. If the boundary cannot be established, hold the collector. Reconcile the retained log and evidence, agree on a replay window and account for any duplicates before resuming. A changed or damaged checkpoint requires the same process. Never delete prior evidence or silently discard a backlog.

On rollback, stop the affected source, revoke its credentials and preserve both old and new checkpoints. Keep migrations and evidence intact. Restore only a compatible secure build, then revalidate enrollment and replay boundaries. An older release keeps no ledger of accepted events, so [make the ledger forget where it began](RECOVERY.md#rollout-order) before this release starts again. Never re-enable static tokens or open intake to restore availability.

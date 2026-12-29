# Sourced by run.sh. Each drill opens a period, breaks something, recovers it
# and compares what senders were told with what is stored and what each
# customer sees. Wait for conditions, never for a fixed time.
moment() { db -qtA -c "SELECT to_char((clock_timestamp() + interval '${1:-0}') AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')"; }
scalar() { db -qtA -c "SELECT $1"; }

mysql_owner() {
  compose exec -T "$1" sh -ec 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysql -h127.0.0.1 -uroot -N -B mysql'
}

# What each customer's database was told to do, as customer:alias, and what of
# it no collector could get. The ledger of the collectors has only what they
# sent. It cannot show a row that one of them read and lost.
issued='' lost=''
# Receipts that each consumer has to have left by now, and stored events
# without the alert that they should have raised
alerting=0 enrichment=0 unalerted=0

# One statement per customer. The alias survives redaction and identifies it.
activity() {
  collector_sql demo-mysql <<< "UPDATE orders AS $1_a SET status='synthetic' WHERE id=0;"
  collector_sql mysql-load-02 <<< "UPDATE orders AS $1_b SET status='synthetic' WHERE id=0;"
  issued+=" load-01:$1_a load-02:$1_b"
}
# Each one has to be stored once, for its own customer, unless it is known to be lost
unexplained_statements() {
  db -qtA -v issued="$issued" -v lost="$lost" <<'SQL'
SELECT count(*) FROM regexp_split_to_table(trim(:'issued'), ' ') each
  CROSS JOIN LATERAL (SELECT count(*) AS stored, count(*) FILTER (WHERE customer_id = split_part(each, ':', 1)) AS own
      FROM audit_events WHERE strpos(query, split_part(each, ':', 2)) > 0) e
  WHERE stored <> own OR own <> CASE WHEN each = ANY(string_to_array(trim(:'lost'), ' ')) THEN 0 ELSE 1 END
SQL
}
stored_statement() { scalar "count(*) FROM audit_events WHERE customer_id='$1' AND strpos(query, '$2')>0"; }

# Two dedicated servers, one rule each. Forget what they logged while starting.
enroll_databases() {
  local server customer instance
  db -q -c "DELETE FROM alert_rules WHERE rule_id='rule-mysql'"
  close_sources # Every drill enrolls its own
  for server in demo-mysql:load-01 mysql-load-02:load-02; do
    customer=${server#*:}
    mysql_owner "${server%:*}" <<< 'TRUNCATE general_log;'
    instance=$(collector_sql "${server%:*}" <<< 'SELECT @@global.server_uuid;')
    db -q -v instance="$instance" -v customer="$customer" <<'SQL'
INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)
VALUES ('mysql-' || :'customer', :'customer', 'mysql', :'instance', true, 'recovery-drill');
INSERT INTO alert_rules(rule_id, customer_id, name, event_type, condition_expression, notification_channels)
VALUES ('rule-mysql-' || :'customer', :'customer', :'customer' || ' database', 'DATABASE_QUERY',
        $$sourceId == 'mysql-$$ || :'customer' || $$' && action == 'UPDATE'$$, 'slack,email');
SQL
  done
}

# A source that pushes cannot prove that it sent everything, so no period in
# which one was enrolled, or that it sent events from, is complete. Only a
# customer without one here can have a complete period.
open_sources() {
  db -q -v phase="$1" -v customers="${*:2}" <<'SQL'
INSERT INTO ingestion_sources(source_id, customer_id, kind, approval_ref)
SELECT 'api-' || :'phase' || '-' || customer, customer, 'api', 'recovery-drill'
FROM unnest(string_to_array(:'customers', ' ')) customer;
SQL
  db -qtA -c "SELECT json_object_agg(s.source_id, c.token) FROM ingestion_sources s
    CROSS JOIN LATERAL issue_ingestion_credential(s.source_id) c WHERE s.source_id LIKE 'api-$1-%'" | loader drill.mjs enroll
}
close_sources() {
  db -q -c "UPDATE ingestion_sources SET retired_at=clock_timestamp() WHERE kind='api' AND retired_at IS NULL"
}

observe() {
  snapshot | compose exec -T loader sh -c 'cat > /tmp/snapshot.json'
  compose exec -T collector-tls node receivers.mjs proxy-ledger | compose exec -T loader sh -c 'cat > /tmp/collector.json'
  compose exec -T receivers node receivers.mjs receipts | compose exec -T loader sh -c 'cat > /tmp/receipts.json'
}

# Not before everything acknowledged and everything logged is accounted for,
# with nothing left over
settle() {
  local deadline=$((SECONDS+150)) statements
  while ((SECONDS < deadline)); do
    observe
    if [[ $(unexplained_statements) == 0 ]] && loader drill.mjs settled "$1" $alerting $enrichment $unalerted >/dev/null 2>&1; then
      loader drill.mjs show
      return
    fi
    sleep 1
  done
  observe
  loader drill.mjs settled "$1" $alerting $enrichment $unalerted
  statements=$(unexplained_statements)
  echo "$1: $statements logged statements are missing, stored twice or not where they belong" >&2
  return 1
}

covered_past() {
  wait_for_state 'collector coverage' "count(DISTINCT source_id)=2 FROM source_coverage WHERE covered_to >= '$1'"
}

drill_stop() {
  local from at to held started early_from early_at early_to
  echo 'Drill 1. Enrichment stops while accepted traffic goes on.'
  early_from=$(moment)
  activity early
  early_at=$(moment)
  early_to=$(moment)
  covered_past "$early_to"
  loader drill.mjs wait "$early_from" "$early_to" load-01=COMPLETE load-02=COMPLETE load-03=UNVERIFIED
  loader drill.mjs keep early "$early_from" "$early_to" load-01 load-03
  compose stop enrichment-service
  held=$(scalar 'through FROM processing_confirmed')
  from=$(moment)
  activity stop_1
  at=$(moment)
  activity stop_2
  to=$(moment)
  open_sources stop load-02 load-03
  loader drill.mjs send stop shared-stop "$at" load-02 retry change
  loader drill.mjs send stop shared-stop "$at" load-03 retry
  loader drill.mjs send stop shared-late "$early_at" load-02
  covered_past "$to"
  [[ $(scalar 'through FROM processing_confirmed') == "$held" ]]
  [[ $(scalar "count(*) FROM audit_events WHERE occurred_at >= '$from' OR event_id='shared-late'") == 0 ]]
  loader drill.mjs wait "$from" "$to" load-01=UNVERIFIED:pending load-02=UNVERIFIED:pending load-03=UNVERIFIED:pending
  # The late event is from a period that was complete. Only its own customer's report changes.
  loader drill.mjs wait "$early_from" "$early_to" load-01=COMPLETE load-02=UNVERIFIED:pending load-03=UNVERIFIED
  loader drill.mjs same early "$early_from" "$early_to" load-01 load-03
  started=$SECONDS
  compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 enrichment-service
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=INCOMPLETE:conflicts=1 load-03=UNVERIFIED
  settle 'Stopped worker'
  loader drill.mjs measured stop $((SECONDS-started))
  loader drill.mjs pairs stop "$from" "$to" load-01=COMPLETE load-02=INCOMPLETE:conflicts=1 load-03=UNVERIFIED
  loader drill.mjs pairs late "$early_from" "$early_to" load-01=COMPLETE load-02=UNVERIFIED load-03=UNVERIFIED
  loader drill.mjs same early "$early_from" "$early_to" load-01 load-03
  close_sources
}

# A period that is complete for load-02. Drill 5 sends an event from it.
quiet_from='' quiet_at='' quiet_to=''
drill_checkpoint() {
  local from closed at to started missing
  echo 'Drill 2. One customer loses the checkpoint of its collector.'
  from=$(moment)
  loader drill.mjs remember
  compose stop collector-agent
  activity checkpoint_1
  # The gap will reach into this period. For the other two it is closed and settled before the loss.
  closed=$(moment)
  loader drill.mjs wait "$from" "$closed" load-01=UNVERIFIED load-02=COMPLETE load-03=UNVERIFIED
  loader drill.mjs keep checkpoint "$from" "$closed" load-02 load-03
  at=$(moment)
  compose run --rm --no-deps -T --entrypoint rm collector-agent /data/enrolled.checkpoint
  started=$SECONDS
  collector_start collector-agent mysql-load-01
  activity checkpoint_2
  to=$(moment)
  covered_past "$to"
  quiet_from=$from quiet_at=$at quiet_to=$to
  loader drill.mjs wait "$from" "$closed" load-01=INCOMPLETE:CHECKPOINT_LOST load-02=COMPLETE load-03=UNVERIFIED
  open_sources checkpoint load-01 load-03
  loader drill.mjs send checkpoint shared-checkpoint "$at" load-01 load-03
  loader drill.mjs wait "$from" "$to" load-01=INCOMPLETE:CHECKPOINT_LOST load-02=COMPLETE load-03=UNVERIFIED
  settle 'Lost checkpoint'
  missing=$((2-$(stored_statement load-01 checkpoint_1_a)-$(stored_statement load-01 checkpoint_2_a)))
  ((missing == 0))
  loader drill.mjs measured checkpoint $((SECONDS-started)) "$missing of 2 logged statements lost"
  loader drill.mjs replayed load-01
  loader drill.mjs pairs checkpoint "$from" "$to" load-01=INCOMPLETE:CHECKPOINT_LOST load-02=COMPLETE load-03=UNVERIFIED
  loader drill.mjs same checkpoint "$from" "$closed" load-02 load-03
  close_sources
}

drill_log() {
  local from closed at to started
  echo 'Drill 3. The log of one database is replaced.'
  from=$(moment)
  compose stop collector-load-02
  activity log_1
  lost+=' load-02:log_1_b'
  # As in drill 2
  closed=$(moment)
  loader drill.mjs wait "$from" "$closed" load-01=COMPLETE load-02=UNVERIFIED load-03=UNVERIFIED
  loader drill.mjs keep log "$from" "$closed" load-01 load-03
  mysql_owner mysql-load-02 <<'SQL'
CREATE TABLE next_general_log LIKE general_log;
RENAME TABLE general_log TO old_general_log, next_general_log TO general_log;
SQL
  at=$(moment)
  activity log_2
  started=$SECONDS
  collector_start collector-load-02 mysql-load-02
  to=$(moment)
  covered_past "$to"
  loader drill.mjs wait "$from" "$closed" load-01=COMPLETE load-02=INCOMPLETE:LOG_REPLACED load-03=UNVERIFIED
  open_sources log load-02 load-03
  loader drill.mjs send log shared-log "$at" load-02 load-03
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=INCOMPLETE:LOG_REPLACED load-03=UNVERIFIED
  settle 'Replaced log'
  loader drill.mjs measured log $((SECONDS-started)) '1 of 2 logged statements lost with the old log'
  loader drill.mjs pairs log "$from" "$to" load-01=COMPLETE load-02=INCOMPLETE:LOG_REPLACED load-03=UNVERIFIED
  loader drill.mjs same log "$from" "$closed" load-01 load-03
  close_sources
}

replay_customer() {
  compose run --rm --no-deps -T --entrypoint java enrichment-service -cp /app/app.jar com.auditflow.enrichment.Replay "$@"
}

drill_set_aside() {
  local from at to started
  echo 'Drill 4. Both consumers set an event aside.'
  from=$(moment)
  activity aside_1
  at=$(moment)
  activity aside_2
  to=$(moment)
  covered_past "$to"
  open_sources aside load-01 load-02 load-03
  loader drill.mjs wait "$from" "$to" load-02=COMPLETE
  loader drill.mjs keep unalerted "$from" "$to" load-02
  # The outbox takes no alert that Postgres refuses. Only the owner of this
  # disposable database can add another reason to refuse one.
  db -q <<'SQL'
CREATE FUNCTION drill_refusal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'refused by the drill' USING ERRCODE = '23514';
END $$;
CREATE TRIGGER drill_refusal BEFORE INSERT ON alert_history FOR EACH ROW
    WHEN (NEW.customer_id = 'load-01' AND NEW.event_id = 'shared-aside') EXECUTE FUNCTION drill_refusal();
SQL
  loader drill.mjs send aside shared-aside "$at" load-01 load-03
  wait_for_state 'alerting receipt' "count(*)=1 FROM set_aside_events
    WHERE consumer='alerting' AND customer_id='load-01' AND event_id='shared-aside'"
  db -q -c 'DROP TRIGGER drill_refusal ON alert_history; DROP FUNCTION drill_refusal()'
  alerting=1 unalerted=1
  settle 'Event without its alert'
  loader drill.mjs same unalerted "$from" "$to" load-02
  loader drill.mjs wait "$from" "$to" load-01=UNVERIFIED load-03=UNVERIFIED
  loader drill.mjs keep aside "$from" "$to" load-01 load-03
  compose stop s3
  loader drill.mjs send aside shared-aside "$at" load-02
  wait_for_state 'enrichment receipt' "count(*)=1 FROM set_aside_events
    WHERE consumer='enrichment' AND customer_id='load-02' AND event_id='shared-aside'"
  enrichment=1
  settle 'Set-aside events'
  loader drill.mjs wait "$from" "$to" load-01=UNVERIFIED load-02=INCOMPLETE:setAside=1 load-03=UNVERIFIED
  loader drill.mjs pairs set-aside "$from" "$to" load-01=UNVERIFIED load-02=INCOMPLETE:setAside=1 load-03=UNVERIFIED
  loader drill.mjs same aside "$from" "$to" load-01 load-03
  loader drill.mjs remember
  started=$SECONDS
  compose up -d --no-build --no-deps --pull never --wait --wait-timeout 60 s3
  [[ $(replay_customer --customer=load-01) == 'Dry run: replayable=0 refused=0. Add --execute to republish.' ]]
  [[ $(replay_customer --customer=load-02) == 'Dry run: replayable=1 refused=0. Add --execute to republish.' ]]
  observe
  loader drill.mjs unchanged load-01 load-02 load-03
  [[ $(replay_customer --customer=load-02 --execute) == 'republished=1 refused=0' ]]
  loader drill.mjs wait "$from" "$to" load-01=UNVERIFIED load-02=UNVERIFIED load-03=UNVERIFIED
  settle 'Replayed customer'
  loader drill.mjs unchanged load-01 load-03
  loader drill.mjs same aside "$from" "$to" load-01 load-03
  loader drill.mjs keep replayed "$from" "$to" load-02
  loader drill.mjs remember
  [[ $(replay_customer --customer=load-02 --consumer=alerting) == 'Dry run: replayable=0 refused=0. Add --execute to republish.' ]]
  [[ $(replay_customer --customer=load-01 --consumer=alerting) == 'Dry run: replayable=1 refused=0. Add --execute to republish.' ]]
  [[ $(replay_customer --customer=load-01 --consumer=alerting --execute) == 'republished=1 refused=0' ]]
  unalerted=0
  settle 'Replayed alert'
  loader drill.mjs unchanged load-02 load-03
  loader drill.mjs measured set-aside $((SECONDS-started)) '1 event stored and 1 alert raised after a replay'
  loader drill.mjs pairs replayed "$from" "$to" load-01=UNVERIFIED load-02=UNVERIFIED load-03=UNVERIFIED
  # An alert is in no report, so this holds for its own customer too
  loader drill.mjs same aside "$from" "$to" load-01 load-03
  loader drill.mjs same replayed "$from" "$to" load-02
  close_sources
}

reset_alerting() {
  kafka kafka-consumer-groups --group alerting-service --topic audit-events-enriched \
    --reset-offsets --to-datetime "$1" "$2"
}

# Refused events are only in the quarantine of their collector, with the time
# they are dated. The restored ledger can lack the gap that a claim opened there.
repeat_refusals() {
  local at
  while read -r at; do
    db -qtA -v source="$2" -v at="$at" <<'SQL' >/dev/null
WITH gaps AS (
    SELECT opened_because, least(claimed_from, lag(covered_to) OVER (ORDER BY span)) AS gap_from, covered_from AS gap_to
    FROM source_coverage WHERE source_id = :'source'
)
SELECT record_source_coverage(
    (SELECT verifier FROM ingestion_credentials WHERE source_id = :'source'
        AND revoked_at IS NULL AND expires_at > now() ORDER BY issued_at DESC LIMIT 1),
    least(:'at', now()), least(:'at', now()), 'EVENTS_REFUSED')
WHERE NOT EXISTS (SELECT FROM gaps WHERE opened_because = 'EVENTS_REFUSED' AND least(:'at', now()) BETWEEN gap_from AND gap_to);
SQL
  done < <(compose exec -T "$1" sed -n 's/.*"occurredAt":"\([^"]*\)".*/\1/p' /data/enrolled.checkpoint.quarantine.jsonl)
}

drill_restore() {
  local from at to back started downloads withdrawn records missing offsets moved repeated again
  local old_from old_to down withdrawals enrollments noted
  local columns='topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, accepted_at'
  echo 'Drill 5. The database is lost and restored from a backup.'
  from=$(moment)
  open_sources before load-01 load-02 load-03
  # Alerting lags behind this backup. Its position then is part of the backup.
  compose stop alerting-service
  back=$(scalar "to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS')")
  activity restore_1
  at=$(moment)
  loader drill.mjs send before shared-before "$at" load-01 load-02 load-03
  wait_for_state 'published events' "(SELECT count(*) FROM audit_events WHERE event_id='shared-before' OR strpos(query, 'restore_1_')>0)=5
    AND NOT EXISTS (SELECT FROM event_publications WHERE acknowledged_at IS NULL)"
  compose exec -T postgres pg_dump -U auditflow --format=custom auditflow | compose exec -T loader sh -c 'cat > /tmp/backup.dump'
  downloads=$(scalar 'count(*) FROM access_log')

  # Everything from here on is newer than the backup.
  compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 alerting-service
  loader drill.mjs send before shared-after "$at" load-01 load-02 load-03 retry change
  loader drill.mjs send before shared-before "$at" load-01 load-02 load-03 retry change
  loader drill.mjs send before shared-quiet "$quiet_at" load-02
  activity restore_2
  close_sources
  # A database whose collector never started. No period it was active in is proven.
  db -q -c "INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated, approval_ref)
    VALUES ('late-load-02', 'load-02', 'mysql', gen_random_uuid(), true, 'recovery-drill')"
  uncertain_times ''
  # Dated by its session to 13 hours ago, which intake refuses for good. Both that time and the true one are gaps
  collector_sql demo-mysql <<< "SET time_zone='-13:00'; UPDATE orders AS refused_a SET status='synthetic' WHERE id=0;"
  issued+=' load-01:refused_a'
  lost+=' load-01:refused_a'
  old_from=$(moment '-14 hours')
  old_to=$(moment '-12 hours')
  wait_for_state 'claim for the refusal' "EXISTS (SELECT FROM source_coverage
    WHERE source_id='mysql-load-01' AND opened_because='EVENTS_REFUSED')"
  settle 'Before the loss'
  loader drill.mjs remember
  loader drill.mjs wait "$old_from" "$old_to" load-01=INCOMPLETE:EVENTS_REFUSED load-02=UNVERIFIED load-03=UNVERIFIED
  to=$(moment)
  loader drill.mjs pairs before-loss "$from" "$to" load-01=INCOMPLETE:EVENTS_REFUSED,TIMES_UNCERTAIN:conflicts=2 \
    load-02=INCOMPLETE:conflicts=2 load-03=INCOMPLETE:conflicts=2
  loader drill.mjs wait "$quiet_from" "$quiet_to" load-02=UNVERIFIED load-03=UNVERIFIED
  # An event that its owner finds missing long after storage has passed it. Only this row says so
  [[ $(db -qtA -v at="$quiet_at" <<'SQL'
WITH noted AS (
    INSERT INTO accepted_batches (topic, topic_id, partition, offsets, customer_id, source_id, earliest, latest, lost)
    SELECT p.topic, p.topic_id, p.partition, '{0}', s.customer_id, s.source_id, :'at', :'at', true
      FROM ingestion_sources s, processing_progress p
     WHERE s.source_id = 'api-checkpoint-load-03' AND p.topic = 'audit-events' AND p.partition = 0 RETURNING 1)
SELECT count(*) FROM noted
SQL
  ) == 1 ]]
  loader drill.mjs wait "$quiet_from" "$quiet_to" load-02=UNVERIFIED load-03=INCOMPLETE:lost=1
  noted=$(db -q -c "COPY (SELECT $columns FROM accepted_batches WHERE lost OR disputed) TO STDOUT CSV")
  # The list of changes that the runbook asks for
  withdrawals=$(db -qtA -c "SELECT format('UPDATE ingestion_sources SET retired_at=%L WHERE source_id=%L;', retired_at, source_id)
    FROM ingestion_sources WHERE retired_at > '${back}Z'")
  enrollments=$(db -qtA -c "SELECT format('INSERT INTO ingestion_sources(source_id, customer_id, kind, mysql_instance, dedicated,
    approval_ref, enrolled_at) VALUES (%L, %L, %L, %L, %L, %L, %L);', source_id, customer_id, kind, mysql_instance, dedicated,
    approval_ref, enrolled_at) FROM ingestion_sources WHERE enrolled_at > '${back}Z'")
  downloads=$(($(scalar 'count(*) FROM access_log')-downloads))

  started=$SECONDS
  compose stop enrichment-service alerting-service ingestion-service api-gateway-service
  down=$(moment)
  compose rm --stop --force postgres
  docker volume rm "${project}_auditflow-postgres-data" >/dev/null
  activity restore_3 # Nobody can accept this yet
  compose up -d --no-build --no-deps --pull never --wait --wait-timeout 90 postgres
  # Roles belong to the cluster and are not in the backup. The migrations
  # create them, so let them run once in a database that is dropped again.
  db -q -c 'CREATE DATABASE roles_only'
  compose run --rm --no-deps -T -e MIGRATION_JDBC_URL=jdbc:postgresql://postgres:5432/roles_only migrate
  db -q -c 'DROP DATABASE roles_only'
  compose exec -T loader cat /tmp/backup.dump |
    compose exec -T postgres pg_restore -U auditflow --exit-on-error --single-transaction --dbname=auditflow
  compose run --rm --no-deps -T migrate
  compose run --rm --no-deps -T local-logins
  # The backup does not know what was withdrawn, enrolled or refused after it.
  withdrawn=$(scalar "count(*) FROM ingestion_sources WHERE kind='api' AND retired_at IS NULL")
  [[ "$withdrawn" == 3 ]]
  [[ $(scalar "count(*) FROM ingestion_sources WHERE source_id='late-load-02'") == 0 ]]
  [[ $(scalar "count(*) FROM source_coverage WHERE opened_because='EVENTS_REFUSED'") == 0 ]]
  db -q <<< "$withdrawals"$'\n'"$enrollments"
  repeat_refusals collector-agent mysql-load-01
  # Nor what was accepted after it. What expires before it is read again can be anybody's.
  [[ $(scalar 'count(*)>0 FROM ledger_starts') == t ]]
  db -q -c 'DO $$ BEGIN PERFORM forget_ledger(); END $$'
  [[ $(scalar 'count(*) FROM ledger_starts') == 0 && $(scalar 'count(*) FROM processing_interruptions') == 0 ]]
  [[ $(scalar "count(*) FROM ingestion_sources WHERE kind='api' AND retired_at IS NULL") == 0 ]]

  observe
  loader drill.mjs objects | db -q -c '\copy evidence_uploads(bucket, evidence_key, object_sha256) FROM STDIN CSV'
  records=$(compose exec -T loader node -p 'JSON.parse(fs.readFileSync("/tmp/superseded.json")).length')
  ((records > 0))
  at=$(moment)
  compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 enrichment-service
  wait_for_state 'storage past the restore' "through > '$at' FROM processing_confirmed"
  # Intake is still closed, so this also covers what the restored ledger does not know
  wait_for_state 'events that a customer waits for' "NOT EXISTS (SELECT FROM accepted_batches)"
  wait_for_state 'publication drain' "NOT EXISTS (SELECT FROM event_publications WHERE acknowledged_at IS NULL)"
  [[ $(scalar 'count(*) FROM ledger_starts') == 0 ]] # Until intake opens
  # Nor which losses somebody has put on record since. Before anybody reads a report
  [[ $(scalar 'count(*) FROM accepted_batches') == 0 ]]
  db -q -c "CREATE TABLE noted AS SELECT $columns FROM accepted_batches WHERE false"
  db -q -c 'COPY noted FROM STDIN CSV' <<< "$noted"
  db -q -c "INSERT INTO accepted_batches ($columns, lost)
    SELECT n.*, true FROM (TABLE noted EXCEPT SELECT $columns FROM accepted_batches WHERE lost OR disputed) n; DROP TABLE noted"
  [[ $(scalar "string_agg(customer_id, ' ') FROM accepted_batches WHERE lost") == load-03 ]]
  # Nor which sources sent events from before they were enrolled
  [[ $(scalar "earliest_event_at IS NULL FROM ingestion_sources WHERE source_id='api-before-load-02'") == t ]]
  db -q -c 'DO $$ BEGIN PERFORM refresh_earliest_events(); END $$'
  [[ $(scalar "earliest_event_at = '$quiet_at' FROM ingestion_sources WHERE source_id='api-before-load-02'") == t ]]
  compose stop enrichment-service # Hold still for one comparison
  observe
  missing=$(loader drill.mjs alerts-missing)
  compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 enrichment-service
  offsets=$(reset_alerting "$back" --dry-run)
  moved=$(reset_alerting "$back" --execute)
  if [[ $(grep -c '^alerting-service ' <<< "$offsets") != 6 ||
      $(grep '^alerting-service ' <<< "$offsets" | sort) != $(grep '^alerting-service ' <<< "$moved" | sort) ]]; then
    printf 'The reset did not do what its dry run said.\n%s\n%s\n' "$offsets" "$moved" >&2
    return 1
  fi
  echo "  $(grep -c 'Falling back' <<< "$offsets" || true) of 6 partitions had nothing to read again"
  compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 alerting-service ingestion-service api-gateway-service
  to=$(moment)
  covered_past "$to"
  # Nobody read the log of load-01 during the restore, and one of its sessions has set a time zone
  loader drill.mjs wait "$from" "$to" load-01=INCOMPLETE:EVENTS_REFUSED,LEDGER_BEHIND,TIMES_UNCERTAIN:conflicts=2 \
    load-02=INCOMPLETE:LEDGER_BEHIND:conflicts=2 load-03=INCOMPLETE:conflicts=2
  settle 'Restored database'
  again=$(loader drill.mjs alerts-again "$missing")
  # The refusal is known again, and so is the source that was enrolled after the backup
  loader drill.mjs wait "$old_from" "$old_to" load-01=INCOMPLETE:EVENTS_REFUSED load-02=UNVERIFIED load-03=UNVERIFIED
  loader drill.mjs wait "$quiet_from" "$quiet_to" load-02=UNVERIFIED load-03=INCOMPLETE:lost=1
  loader drill.mjs wait "$down" "$to" load-01=INCOMPLETE:TIMES_UNCERTAIN load-02=UNVERIFIED load-03=UNVERIFIED
  repeated=$(compose exec -T loader node -p 'JSON.parse(fs.readFileSync("/tmp/counts.json")).repeatedNotifications')
  ((repeated > 0))
  loader drill.mjs measured restore $((SECONDS-started)) "$again alerts recorded again" "$repeated notifications repeated" \
    "$downloads access receipts lost" "$withdrawn withdrawals, 1 enrollment, 1 refusal and 1 lost event repeated by hand" "$records object receipts recorded by hand"
  loader drill.mjs pairs restore "$from" "$to" load-01=INCOMPLETE:EVENTS_REFUSED,LEDGER_BEHIND,TIMES_UNCERTAIN:conflicts=2 \
    load-02=INCOMPLETE:LEDGER_BEHIND:conflicts=2 load-03=INCOMPLETE:conflicts=2

  db -q -c "UPDATE ingestion_sources SET retired_at=clock_timestamp() WHERE source_id='late-load-02'"
  from=$(moment)
  activity restored
  to=$(moment)
  covered_past "$to"
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=COMPLETE load-03=UNVERIFIED
  settle 'After the restore'
  echo '  A period after the restore is complete again'
}

# The only sources with such a gap. Without a session that set a time zone, neither polling, backlogs,
# a silence, restarts of the collector nor a replay look like one.
uncertain_times() {
  [[ $(scalar "string_agg(DISTINCT source_id, ' ' ORDER BY source_id) FROM source_coverage WHERE opened_because='TIMES_UNCERTAIN'") == "$1" ]]
}

# Bytes that nobody can read, at a position that intake gave to a customer
# and at one that it never gave out.
damaged_records() {
  local from at to partition offset more
  echo 'Two damaged records. One was accepted from a customer, nobody sent the other.'
  from=$(moment)
  activity damaged
  at=$(moment)
  to=$(moment)
  covered_past "$to"
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=COMPLETE load-03=UNVERIFIED
  loader drill.mjs keep damaged "$from" "$to" load-01 load-03
  compose stop enrichment-service
  # Its key is damaged too and names somebody else. Only the ledger says whose it is.
  kafka kafka-console-producer --topic audit-events --property parse.key=true --property key.separator='|' <<< 'load-03|not-an-event'
  read -r partition offset more < <(kafka kafka-console-consumer --topic audit-events --from-beginning --timeout-ms 10000 \
    --property print.partition=true --property print.offset=true --property print.key=true 2>/dev/null |
    sed -n 's/^Partition:\([0-9]*\)\tOffset:\([0-9]*\)\tload-03\tnot-an-event$/\1 \2/p' | tr '\n' ' ') || true
  [[ "$partition" =~ ^[0-5]$ && "$offset" =~ ^[0-9]+$ && -z "$more" ]]
  db -q -v partition="$partition" -v offset="$offset" -v at="$at" <<'SQL' >/dev/null
SELECT record_accepted_batch(verifier, 'audit-events', (SELECT DISTINCT topic_id FROM processing_progress WHERE topic='audit-events'),
                             :partition, ARRAY[:offset]::bigint[], :'at', :'at')
FROM ingestion_credentials WHERE source_id='mysql-load-02' AND revoked_at IS NULL AND expires_at > now()
ORDER BY issued_at DESC LIMIT 1;
SQL
  # The ledger reaches back to it, because load-01 has events in this partition. Elsewhere it would concern
  # everybody. Its key is one that nobody may believe, so load-01 must not hear of it.
  kafka kafka-console-producer --topic audit-events --property parse.key=true --property key.separator='|' <<< 'load-01|not-an-event'
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=UNVERIFIED:pending load-03=UNVERIFIED
  compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 enrichment-service
  wait_for_state 'both receipts' "count(*) FILTER (WHERE customer_id='load-02' AND source_id='mysql-load-02')=1
    AND count(*) FILTER (WHERE customer_id IS NULL)=1 AND count(*)=2 FROM set_aside_events WHERE event_id IS NULL"
  # The alarm of the operator, and of nobody else
  [[ $(compose logs --no-color enrichment-service | grep -c 'Nobody is known to have sent audit-events-') == 1 ]]
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=INCOMPLETE:setAside=1 load-03=UNVERIFIED
  enrichment=3
  settle 'Damaged records'
  loader drill.mjs pairs damaged "$from" "$to" load-01=COMPLETE load-02=INCOMPLETE:setAside=1 load-03=UNVERIFIED
  loader drill.mjs same damaged "$from" "$to" load-01 load-03
}

# Only its owner hears of it. The ledger knows everything that was accepted
# since intake opened again.
drill_expiry() {
  local from at to started partition end
  echo 'Drill 6. The queue drops records of one customer before they are stored.'
  from=$(moment)
  activity expiry
  at=$(moment)
  to=$(moment)
  covered_past "$to"
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=COMPLETE load-03=UNVERIFIED
  settle 'Before the expiry'
  loader drill.mjs keep expiry "$from" "$to" load-01 load-03
  compose stop enrichment-service
  open_sources expiry load-02
  loader drill.mjs send expiry shared-expired "$at" load-02
  loader drill.mjs lost load-02/shared-expired
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=UNVERIFIED:pending load-03=UNVERIFIED
  IFS='|' read -r partition end < <(scalar "partition, max(last_offset)+1 FROM accepted_batches
    WHERE customer_id='load-02' AND NOT lost GROUP BY partition")
  [[ "$partition" =~ ^[0-5]$ && "$end" =~ ^[0-9]+$ ]]
  kafka kafka-delete-records --offset-json-file /dev/stdin >/dev/null \
    <<< '{"version":1,"partitions":[{"topic":"audit-events","partition":'"$partition"',"offset":'"$end"'}]}'
  started=$SECONDS
  compose up -d --no-build --no-deps --pull never --wait --wait-timeout 150 enrichment-service
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=INCOMPLETE:lost=1 load-03=UNVERIFIED
  [[ $(scalar 'count(*) FROM processing_interruptions') == 0 ]]
  settle 'Expired records'
  loader drill.mjs measured expiry $((SECONDS-started)) 'apart from the 1 that the queue dropped'
  loader drill.mjs pairs expiry "$from" "$to" load-01=COMPLETE load-02=INCOMPLETE:lost=1 load-03=UNVERIFIED
  loader drill.mjs same expiry "$from" "$to" load-01 load-03
}

# MySQL dates a row in the time zone of its session, so this event is listed
# where its customer did nothing. The period it belongs to has to say so.
drill_zone() {
  local from at to started old_from old_to
  echo 'Drill 7. A session dates its activity in another time zone.'
  close_sources
  uncertain_times mysql-load-01
  old_from=$(moment '-6 hours')
  old_to=$(moment '-4 hours')
  from=$(moment)
  activity ordinary
  to=$(moment)
  covered_past "$to"
  settle 'One time zone'
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=COMPLETE load-03=UNVERIFIED
  loader drill.mjs keep listed "$old_from" "$old_to" load-01 load-03
  from=$(moment)
  activity zone
  collector_sql mysql-load-02 <<< "SET time_zone='-05:00'; UPDATE orders AS elsewhere_b SET status='synthetic' WHERE id=0;"
  issued+=' load-02:elsewhere_b'
  to=$(moment)
  started=$SECONDS
  covered_past "$to"
  settle 'Another time zone'
  loader drill.mjs measured zone $((SECONDS-started)) '1 event listed five hours early'
  loader drill.mjs pairs zone "$from" "$to" load-01=COMPLETE load-02=INCOMPLETE:TIMES_UNCERTAIN load-03=UNVERIFIED
  # The refusal of drill 5 left a gap from 13 hours ago until then
  loader drill.mjs wait "$old_from" "$old_to" load-01=INCOMPLETE:EVENTS_REFUSED load-02=UNVERIFIED load-03=UNVERIFIED
  loader drill.mjs pairs listed "$old_from" "$old_to" load-01=INCOMPLETE:EVENTS_REFUSED load-02=UNVERIFIED load-03=UNVERIFIED
  loader drill.mjs same listed "$old_from" "$old_to" load-01 load-03
  uncertain_times 'mysql-load-01 mysql-load-02'
  from=$(moment)
  activity zone_over
  to=$(moment)
  covered_past "$to"
  settle 'One time zone again'
  loader drill.mjs wait "$from" "$to" load-01=COMPLETE load-02=COMPLETE load-03=UNVERIFIED
}

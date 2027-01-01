# Local multi-customer stress test

Run from the repository root with Bash, a local Docker engine and modern
Docker Compose supporting `!reset` and `--wait`. Git Bash works on Windows.
The default run writes several GB including Kafka logs, database indexes,
evidence and temporary verification tables. Leave additional free space for
the build. On a 4 GB Docker engine, run the workload separately from
builds and the full development demo to avoid timeouts.

| Run from Bash | Customers | Unique events | Extra replays |
| --- | ---: | ---: | ---: |
| `bash docker/stress/run.sh --10m-100` | 100 | 10,000,000 | 50,000 |
| `bash docker/stress/run.sh --10m` | 32 | 10,000,000 | 16,000 |
| `bash docker/stress/run.sh` | 16 | 2,375,016 | 8,000 |
| `PER_TENANT=53000 bash docker/stress/run.sh` | 16 | 1,007,016 | 8,000 |
| `TENANTS=16 PER_TENANT=52630 EXTRA_EVENTS=14 bash docker/stress/run.sh` | 16 | 1,000,000 | 8,000 |
| `TENANTS=16 PER_TENANT=50000 EXTRA_EVENTS=0 bash docker/stress/run.sh` | 16 | 950,016 | 8,000 |
| `PER_TENANT=500 bash docker/stress/run.sh` | 16 | 9,516 | 8,000 |

The last command skips the expensive 50,000-candidate preview bursts.
The live read lasts a minute even on the smallest run. A
[measured run](#measure-how-long-each-customer-waits) reports the waiting
time of each customer instead. For custom sizes of the runs above,
set `TENANTS` to 16–100, `PER_TENANT` to 500–500,000 and `EXTRA_EVENTS`
to 0–42. The `--10m` preset uses 32, 285713 and 13 respectively.
The `--10m-100` preset uses 100, 97086 and 42. Customer IDs run from
`load-01` through `load-100`. In particular, `load-10` and `load-100`
have distinct credentials, alert rules and evidence folders.

**[Supported load](../../docs/CAPACITY.md) has the results for the agreed load**, its limits, and what was not tested.
This page explains the tests.

[run.sh](run.sh) creates a fresh Compose project, runs the checks and
removes its test volumes on exit. Build dependencies may require downloads.
At runtime both Docker networks are internal. There are no published ports.
No application connects to AWS, a hosted identity provider, SMTP or Slack.
The test profile accepts the loader's local key endpoint. The loader's
private key and database-issued synthetic source credentials stay on its
private tmpfs. No production credentials are used. The default ingestion
profile checks the primary registry. Never attach this overlay to a shared
environment.

## Canonical publication and alert evidence

The 950,016-event run is the smallest 16-customer run that exercises both
preview bursts. Expect 958,016 raw Kafka records, 950,016 acknowledged
event references, 950,016 enriched records, 9,516 alerts and 950,016 SOC 2
rows. The extra 8,000 raw records are deliberate retries. This run injects
no worker failures. Any extra publication claim, duplicate enriched record,
conflict, retired identity or successful delivery fails verification.

Use the [migration sequence](../../docs/DATABASE.md#canonical-event-upgrade)
and [publication guide](../../docs/PUBLICATION.md) for recovery procedures.
This disposable workload always starts with empty storage. It checks the
normal path with no approved destinations. A measured run can
[deliver alerts](#measure-alert-delivery) to a receiver of its own. Separate
interruption tests cover physical retransmission.

## What the test checks

1. [Configure](compose.yml) enforced gateway authentication. Run the
   dedicated migration and login jobs. Seed current grants, enrollment
   records and one export rule per customer in an empty database. Start the alert
   consumer before the service that declares its topic. Require assignment of
   all 24 intake partitions and six enriched partitions before writing.
   [Check withdrawal](security.mjs) with the same token before and after
   the primary commit. Require the withdrawn user and source to lose access
   while an independent user keeps access. Reject raw logs and source mismatches.
2. [Send](write.mjs) one concurrent HTTP stream per customer in batches of
   up to 500. The first customer sends four times the ordinary volume plus
   `EXTRA_EVENTS`. Everyone reuses IDs like `evt-0` and gets one private ID.
   The total is `(TENANTS + 3) * PER_TENANT + EXTRA_EVENTS + TENANTS`.
   Replay the first 500 per customer. Require 403 with a generic message
   on a mixed batch for every ordered pair. A valid first event in such a
   batch must stay out of Kafka, the database and evidence. Respect
   Retry-After with jitter and a two-minute limit per batch. Count
   consecutive retries separately for each customer.
3. [Read](read.mjs) through the signed gateway during ingestion. After the
   pipeline drains, check every ordered pair using private events, alerts,
   rules and foreign paging cursors. Verify ownership first so a missing
   fixture cannot pass as an access denial. Sign read and pair checks as
   Auditors, preview and export as Analysts, and try changing and deleting
   another customer's rule as an Admin. Verify that dev headers cannot
   elevate a signed Auditor. Check operator reasons and customer-visible
   access records. Deny exports and edits when an Admin with operator access
   acts as another customer. Verify source IDs in event and alert details
   and run a preview filtered by source. Compare every alert's verified
   key and digest with its [committed event](references.sql). Compare the
   private alert detail with the list, event and context. Stream every SOC 2
   CSV. Require its first line to call the period unverified with nothing
   pending, lost or left out, and every ID once with the expected source. Hash each ordered
   group of event IDs, keys and line digests sharing a timestamp and require
   the corresponding PostgreSQL digest. Only the loader's private tmpfs
   holds these expectations.
   Above 40 customers, ten separate Docker clients split the caller roster.
   Each client checks every other customer for each caller it owns. Each
   stays under the gateway's 20 requests/s per IP and receives only its
   own synthetic caller tokens via stdin. It can write nothing except a
   private temporary folder of 1 MB. For runs of at least ten million
   events with more than 40 customers, start an additional sweep once a
   quarter of the events and every private alert are visible. Check the
   targets as their owners first. Fail if the live sweep never starts.
4. [Overload previews](pressure.mjs) with every customer and then eight
   requests from one customer. Verify the reason for 429, stable sample order,
   the 50,000-event cutoff and recovery after each burst. Use groups of
   at most 40 customers to stay within the IP burst allowance. Admission
   counts depend on overlap.
5. [Read each evidence object](evidence.mjs) from a read-only volume. Check
   tenant markers, redacted queries, UTC dates, content hashes and replays.
   [Reconcile](verify.sql) every database pointer and line digest, all dashboard
   buckets, publication receipts in source order, alert links and rule owners.
   Require an empty ledger of accepted events.
   Attempt a mismatched reference inside a rolled-back transaction. A replay
   may reuse the exact object or repeat a line in it. A different object
   must have an `event_replays` entry pointing to its canonical reference.
   Every pointer must resolve, and unaccounted evidence fails the run.
   The database must contain exactly one event per customer and ID.
6. Fail if sampled intake lag exceeds 48,000 or the sampler yields no
   positive measurement on a run of 950,016 events or more. Wait for all
   publication acknowledgements and terminal alert outcomes before checking
   final consumer lag and dead-letter records. Both must be zero. Check for restarts
   and out-of-memory kills. The runner exits nonzero on failed checks.
   Keep the terminal output for timing and latency percentiles. The runner
   removes its containers and volumes by default. For diagnosis only,
   `KEEP_ON_FAILURE=1` retains a failed test's isolated project. Remove
   only that project's resources after investigation.

## Measure how long each customer waits

The default run answers whether a volume gets through intact. It sends the
next batch only after the previous one was accepted, so a slow platform also
receives less load. A measured run sends on a fixed schedule and reports the
waiting time of every customer. It uses the same isolated stack.

```bash
RATE=1000 LARGEST_PERCENT=40 bash docker/stress/run.sh --measured
```

[schedule.mjs](schedule.mjs) fixes when each batch is due before the load
starts. [measure.mjs](measure.mjs) gives each customer one sender that keeps
its events in order. A batch that is refused, slow or lost is tried again
until the drain deadline, respecting Retry-After, and the customer's later
batches wait behind it. The schedule does not wait. `PER_TENANT` and
`EXTRA_EVENTS` do not apply, because the schedule sets the volumes.

| Setting | Default | Meaning |
| --- | ---: | --- |
| `RATE` | 1000 | Events per second for all customers together |
| `TENANTS` | 16 | Customers, 16 to 100 |
| `LARGEST_PERCENT` | four times each other customer | Share of `load-01`. The others split the rest equally. |
| `WARMUP_SECONDS` | 60 | Load before the scored time, reported separately. The default keeps the first minute on an empty database out of the score. |
| `MEASURE_SECONDS` | 60 | Scored steady load |
| `BURST_RATE`, `BURST_SECONDS` | none | A burst that follows the scored time, reported separately. The rate is the total of all customers during the burst, so it includes the steady load. |
| `AFTER_BURST_SECONDS` | 0 | How long the steady load goes on after the burst. With 0 the load ends with the burst, and the queues drain without new events. |
| `BATCH` | 100 | Events per request. Must divide 500. |
| `DRAIN_SECONDS` | 300 | Time after the last scheduled event before the run gives up |
| `ACCEPT_LIMIT_MS`, `SEARCH_LIMIT_MS` | 2000, 10000 | Limits for 95% of each customer's events from the first attempt |
| `SCHEDULE_LIMIT_MS` | 2000 | Limit for the time from the schedule to the first attempt, for 95% of each customer's events |
| `EMPTY_LIMIT_SECONDS` | 300 | Limit for empty queues after the last scheduled event |
| `CLOCK_LIMIT_MS`, `OWN_DELAY_LIMIT_MS`, `OTHER_CPU_LIMIT_PERCENT` | 250, 250, 10 | When a run is unfit to score |
| `INTAKE_COPIES` | 1 | Copies of the ingestion service, 1 to 3 |
| `ENRICHMENT_COPIES`, `GATEWAY_COPIES`, `ALERTING_COPIES` | 1, 1, 1 | Copies of these services, 1 or 2 each. See [below](#run-several-copies). |
| `LOSE`, `LOST_SECONDS` | none, 30 | Copies that are lost on purpose and for how long, see [below](#lose-a-copy) |
| `LOSS_RULE` | relaxed | Which limits hold while a copy is lost: `strict` or `relaxed`, see [below](#lose-a-copy) |
| `DATABASE_MEMORY_MB` | 384 | Memory of the database container, 384 or 1536. See [what it changes](../../docs/DATABASE.md#memory). |
| `CUSTOMER_RATE_LIMIT`, `CUSTOMER_BURST` | 6000, 20000 | Events per second that intake allows one customer, and how many at once |
| `QUALIFICATION` | 0 | 1 also judges the burst, the first alerts and repeated attempts, and refuses other limits than those of the qualification and settings that would take a check away, see [below](#qualify-a-build) |
| `LIVE_READER` | warmup | When the live reader runs: `off`, `warmup` or `scored`. It takes the whole warm-up or the whole scored time. |
| `AUDITORS` | 0 | 1 lets [auditors](auditors.mjs) work during the load, see [below](#let-auditors-work-during-the-load) |
| `HOLD_REPORT` | 0 | The second of the load at which one slow download begins, at least 65 before its end, see [below](#hold-a-report). 0 for none. |
| `DIAGNOSE` | 0 | 1 explains [the publication queue](#explain-the-publication-queue) and [the delivery of alerts](#explain-the-delivery-of-alerts). This costs time. |
| `ANALYZE_AT`, `ANALYZE_TABLES` | none, both tables | Refresh the statistics of `event_publications`, `audit_events` or both with `ANALYZE`, this many seconds after the load began |
| `PAUSE_STAGE`, `PAUSE_AT`, `PAUSE_SECONDS` | none | Stop `storage` or `publication` on purpose, this long after the load began. Zero seconds, the default, lasts until the result is taken. |
| `RESULTS` | `target/stress/<project>` | Folder for the full result. Git ignores the default, and `mvn clean` removes it. |

The warm-up must be long enough for the smallest customer to send its first
500 events and repeat them. The runner refuses a shorter one. With less than
60 seconds the summary says that part of the first minute was scored. The live
reader also needs time to find its first events, 10 seconds with 16 customers and
15 with 100. The runner refuses a shorter phase for it. A larger `RATE`
needs a larger `BATCH`, because all senders share the request limit of one address.

The verdict depends on `LOSS_RULE`, `DATABASE_MEMORY_MB`, the limits for one customer and
`QUALIFICATION`. The summary, `result.json` under `rules` and the table of a series
always name all of them. Quote them together with a verdict. `AUDITORS` and `HOLD_REPORT` are load on the database.
They are among the settings of the result and in a note, so runs with and without them are never one configuration.

A backlog from the first minute can last longer than the default warm-up. The scored
time then begins with it. The result [says so for each customer](#read-the-result).
A longer warm-up, such as `WARMUP_SECONDS=120`, leaves more time to clear it.

### The settings under test

Every run of `run.sh` uses the [throughput overlay](../throughput.yml), also without
`--measured`. Its results hold for these settings and not for the defaults of the product.

| Setting | Product default | Overlay |
| --- | ---: | ---: |
| Partitions of the intake topic and of its dead-letter topic | 6 | 24 |
| Waiting records that intake allows for each partition | 8,000 | 2,000 |
| Time between two readings of these records | 250 ms | 100 ms |
| Sustained events per second for one customer | 2,000 | 6,000 |
| Consumers in one copy of enrichment | 2 | 8 |
| Records that one consumer takes at once | 500 | 1,000 |

All partitions together still allow 48,000 waiting records, and a customer's burst stays
at 20,000 events. A measured run can set a customer's sustained events with `CUSTOMER_RATE_LIMIT` and
the burst with `CUSTOMER_BURST`. Enriched topics keep six partitions. The local
`docker-compose.yml` alone sets six consumers. With the default rate for one customer, a share
of 40% would already exceed that customer's own limit at a total above 5,000 events per second.

### Read the result

The runner prints a summary and writes `result.json`. `batches.json` has one
record per batch with its schedule, first attempt, acceptance, attempts and
the kinds of refusal. `lookups.json` has every request of the look-ups, with
its times, its answer and the copy of the gateway, but nothing that the answer contained.
The other files are the samples and records behind the result. The runner saves those of the loader first, so
they are there even if a later check fails. `run.json` has the batches, the look-ups and the use of the machine,
`clock-before.json` and `clock-after.json` the comparisons with the clock of the database, `reader.json` the live
reader and `scoring.env` the settings. They contain no token and no content of an event.

With them a run can be scored again, for example after a change of the scoring. The saved files stay as they are, and
the exit code is the verdict on the limits alone. It says nothing about the checks for isolation, evidence and order, because
their failures are not in these files. For them the exit code of the run itself counts. A series saves it in `exit`. After a single run, note it yourself. `run` is the folder of the run. `scoring.env` holds the rule of that run, if one was given. Add `-e LOSS_RULE=relaxed` or `-e LOSS_RULE=strict` before the name of the image to choose one.

```bash
docker build --tag auditflow-stress-score docker/stress
tar -C "$run" -c . | docker run --rm -i --network none --env-file "$run/scoring.env" auditflow-stress-score \
  sh -c 'mkdir /tmp/run && tar -x -C /tmp/run && node report.mjs /tmp/run'
docker rmi auditflow-stress-score
```

| Exit code | Meaning |
| ---: | --- |
| 0 | All limits were met and all other checks passed |
| 1 | A check failed, for example for isolation, evidence or the destination of an alert. This comes before any verdict. A failure in the last checks is also 1, even if a limit was missed before. |
| 2 | Invalid settings, or no Docker for a new project. Nothing was measured. A tool that fails with 2 later in the run counts as 1. |
| 3 | A limit was missed |
| 4 | The run cannot be scored |

- **Accepted** ends when the loader has the successful answer. **Searchable**
  ends when the event is committed. PostgreSQL records commit times in this
  stack only. The default time in a row is the start of its transaction and
  would hide the storage time. Look-ups through the gateway follow a few
  batches from missing to found and must [agree with the commit times](#check-the-commit-times),
  or the run is unfit. An event can become visible later than its commit time, so the
  summary also shows the 95% at the latest. That can decide the verdict.
  If the gateway answers with errors or so slowly that a visible event is not
  found within 2 seconds, the limits count as missed.
- Times start at the first attempt, so they include refusals and pauses
  between attempts. The limits use these. Times from the schedule also include
  the wait behind an earlier batch of the same customer. A customer that
  cannot keep up would otherwise pass, because its waiting batches have no
  first attempt yet. `SCHEDULE_LIMIT_MS` therefore limits that wait.
- Percentiles count events. An event that never finished is slower than all
  others. `never`, or `null` in the file, means that the percentile falls on one.
- Events of a batch share its times. In a short run a small customer has few
  batches, so its high percentiles rest on one or two of them. Run longer to compare.
- **The first minute** on an empty database is a section of its own, whatever the
  length of the warm-up. In the file it is `firstMinute`, and `warmup` covers the whole warm-up.
- **When scoring began** lists every customer with a backlog at that moment. A backlog is an
  event or alert that has waited more than 2 seconds in one queue, or a batch that
  should have been sent more than 2 seconds earlier. `atStart` in the file has the
  numbers for every customer and the time until everything from before was done.
  A backlog does not change the verdict, but the summary has a note, because
  the scored times then include work from the warm-up.
  Alerts are part of this only with `DELIVERY=1`. Their queues are
  [described below](#measure-alert-delivery).
- The worst customer is the one with the slowest 95% for search in the scored
  time. The verdict checks every customer.
- **The longest run of refusals** is how often one batch was refused with 429 or 503 before it was accepted, with its
  customer. An attempt without an answer does not count and does not end the run. `longestRefusals` in the file has it for each
  customer, over the whole load. `mostAttempts` beside it counts all attempts for one batch, whatever became of them.
- Unfinished events are listed by the stage they reached: never accepted,
  accepted but not stored, stored but not published, or set aside. If there are
  any, the runner skips the final reconciliation, which needs every event.
- `queues` in the file has a sample every two seconds with the number and
  the oldest age of events waiting to be accepted, stored and published, in
  total and for the customer that waited longest. The age of an unpublished
  event counts from the start of its storage. `undelivered` counts alerts
  that were recorded and not yet settled. Only the owner of the
  disposable database reads these across customers.
- `drain` has the time each queue needed after the burst, or after the end of the load if
  there was no burst, and the customer that was last. A queue has drained when all events
  due before that moment have left it. If the load goes on, no later event may have waited more than
  2 seconds in it either. `most` and `oldestMs` cover the times of the samples since the
  burst began, or since scoring began if there was no burst. With `AFTER_BURST_SECONDS`,
  `EMPTY_LIMIT_SECONDS` applies to each queue after the burst and also to the end of the load.
- **Disk** covers the disk that holds the Docker volumes: throughput, the mean time of a read,
  a write and a flush with the slowest two-second sample, the share of time in which
  the disk was busy, and the share in which some process waited for a disk. The loader reads
  these counters of the kernel without any privilege. They include all other use of that disk, and
  a virtual disk does not show what the host does. If they cannot be read, the result gives the reason.
- A run is unfit if the clocks of loader and database moved apart, if the
  loader sent more than 1% of the scored events late for its own reasons, if
  other containers used too much of the machine, if the host withheld more than
  5% of the CPU time, or if measurements are missing. That includes a gap of
  more than 10 seconds between samples of waiting events, or 30 seconds between
  samples of hardware use, a customer that is not in the records, and a record
  without a valid value where one is needed ([records.mjs](records.mjs)). Programs outside Docker
  are visible only through the last two effects on the loader. Close them.
- The hardware lines cover the scored time and any burst. 100% is one processor.
  Several copies of a service are added together.

The same isolation, evidence and reconciliation checks as in the default run
follow. They stay exact. If a request fails after Kafka took its events, the
loader sends them again and the count of raw records no longer matches. Such
a run writes its result and then exits with 1, unless the request went to a copy that was
[lost on purpose](#lose-a-copy). So does a run in which intake
answered a valid batch with anything other than success, 429 or 503, even if
a later attempt succeeded.

To measure a burst on top of a steady load, let the load go on afterwards. The burst
adds 4,000 events per second here.

```bash
RATE=2000 BATCH=500 WARMUP_SECONDS=120 BURST_RATE=6000 BURST_SECONDS=30 AFTER_BURST_SECONDS=60 bash docker/stress/run.sh --measured
```

To see that a delay cannot pass, stop a stage on purpose. Stored events stay
readable meanwhile.

```bash
RATE=1000 PAUSE_STAGE=storage PAUSE_SECONDS=20 bash docker/stress/run.sh --measured
RATE=1000 PAUSE_STAGE=publication DRAIN_SECONDS=30 bash docker/stress/run.sh --measured
```

The calculations are tested without the stack in [schedule.test.mjs](schedule.test.mjs),
[score.test.mjs](score.test.mjs), [auditing.test.mjs](auditing.test.mjs), [auditors.test.mjs](auditors.test.mjs), [refusal.test.mjs](refusal.test.mjs),
[clock.test.mjs](clock.test.mjs), [drift.test.mjs](drift.test.mjs), [lookups.test.mjs](lookups.test.mjs),
[backlog.test.mjs](backlog.test.mjs), [exported.test.mjs](exported.test.mjs), [disk.test.mjs](disk.test.mjs), [held.test.mjs](held.test.mjs), [delivery.test.mjs](delivery.test.mjs),
[delivered.test.mjs](delivered.test.mjs), [receiver.test.mjs](receiver.test.mjs),
[copies.test.mjs](copies.test.mjs), [losses.test.mjs](losses.test.mjs), [judge.test.mjs](judge.test.mjs), [publication.test.mjs](publication.test.mjs), [claiming.test.mjs](claiming.test.mjs) and
[compare.test.mjs](compare.test.mjs).
Every run of `run.sh` starts with them, and with one of them as a separate client of the pair checks.
So do those of the [collector run](#measure-the-enrolled-mysql-collector).
Two more are for changes to the scoring. They take a few minutes, so no run starts them.
[qualified.test.mjs](qualified.test.mjs) and [qualified-collector.test.mjs](qualified-collector.test.mjs) build the records of a sound run for each line of
[qualification.list](qualification.list), break one thing at a time and expect that no run passes with it. A new field of the result, a new limit or a new value
in the records fails them until it has a case or a reason why it needs none. This runs all tests:

```bash
docker build --tag auditflow-stress-tests docker/stress
docker run --rm --network none auditflow-stress-tests sh -c 'node --test --test-reporter=dot *.test.mjs'
docker rmi auditflow-stress-tests
```

`bash docker/stress/exit-codes.test.sh` checks without Docker that a tool that fails cannot look like a verdict or like invalid settings.
`bash docker/stress/records.test.sh` checks in the same way that a run keeps everything that its score needs.

### Check the commit times

PostgreSQL notes the time of a commit, then waits until the disk has it, and only
then shows the event to others. While the disk is slow, an event can stay hidden for a
second or more after its commit time. **Searchable** can be too short by that time.
A look-up during such a pause is right not to find the event, and
[lookups.mjs](lookups.mjs) allows for it as long as nothing proves that the commit was finished.

- Two things are proof. The platform published the event, or it stored the next events of the same
  customer, which the same consumer begins only after the commit before. Commits reach the disk
  in one order, so a proof for a later commit also holds for all before it.
- A look-up that misses the event after the first proof contradicts the commit time. So does one that
  misses it more than 5 seconds after the commit, even without a proof. In 55 runs of
  December 2026 every commit was proven within 3.6 seconds, and 95% within 0.4.
- An event can never be visible before its commit time, so a look-up that finds it earlier contradicts it too.
- All three allow 25 ms, plus what the two comparisons of the clocks leave open. The engine corrects its
  time of day by a few milliseconds, and a session can need a moment to go on after its commit.
- The 2 seconds for a slow gateway count from the proof and not from the commit time.

The limit for search takes the hidden time into account. An event was visible at the
latest at its first proof, or 5 seconds after its commit if that is earlier, and not before
the last look-up that missed it. In the file, `atMost` and `atLeast` under `searchable` have
the percentiles of these two times from the first attempt.

- If the 95% is over `SEARCH_LIMIT_MS` by the commit times or by `atLeast`, the limit was missed.
- If only `atMost` is over it, the records cannot decide. The run is then unfit,
  unless it missed another limit for certain.
- In 38 runs of December 2026 `atMost` was at most 0.8 seconds over the 95% by the commit
  times. This matters only for a run close to the limit.

`lookups` in the file has the longest time that an event stayed hidden under `hidden`,
and each contradiction with its reason and times under `contradictions`.

### Let auditors work during the load

```bash
AUDITORS=1 GATEWAY_COPIES=2 bash docker/stress/run.sh --measured
```

A client with an address of its own works for all customers from second 5 of the load until
15 seconds before its end, and never stops before the end of a burst. Five customers export a report over a slow line, again and
again, and one of them always gives up on the way. Four preview a rule. The others search, and
read lists, the statistics and summaries. As the console does, it asks once more after a 429.

The score has these conditions, and [auditing.mjs](auditing.mjs) decides them:

- Searches, statistics, summaries, ordinary lists, previews and exports each need at least one answer, or the run is unfit.
  It is also unfit if no report was read to its end or none was given up, or if a gateway answered no auditor.
- If more than half of the requests of a kind were still refused after their one repeat, the limits count as missed. This is a
  working value that nobody has agreed to yet.

The summary has a line for each kind with the requests that were answered, the refusals, the requests that were still refused
after the repeat, and the 95% time. It counts from the attempt that was answered. For an export it covers
only reports that were read to their end, and most of it is the slow line. **Only the time of ordinary lists has a limit. The times
of all other kinds are reported and not judged**, because no limit for them was agreed.

The run fails if an ordinary list is refused or 95% of them take longer than 2 seconds, if the lines of a report
disagree with its totals, or if an answer names another customer. That includes every line of a report, also in the part
that was read of one that was given up. `auditors.json` has the numbers.
How often a request was refused at first is only reported. That depends on how many are under way at the same time.
Such a run can miss the limit for the start of sending, because
[the database has little memory](../../docs/DATABASE.md#memory) here. Repeat it before you compare two builds.

**How long a report may take.** An auditor reads 2 MB per second. At the end of `complete` in [the qualification](#qualify-a-build) the
largest customer has about 1.2 million events. Its report then has about 400 MB and takes more than three minutes. The gateway allows 10 minutes,
and ends a report earlier if it can send nothing for 20 seconds. [The longest one so far](../../docs/CAPACITY.md#results-without-a-lost-copy) was read in 137 seconds. The client waits longer than that, so that it does
not end what the gateway still sends: 120 seconds for the beginning of an answer, 60 seconds for
the next part of a report and 11 minutes for a whole one ([patience.mjs](patience.mjs)). Everything except a report has to be complete within the 120 seconds.
If the client has waited in vain, it ends the request and says so. `endedByClient` counts these by kind, apart from
the connections that the gateway broke. Any that a lost copy does not explain fails the run too.
A report that is still under way 30 seconds after the auditors stopped is given up, which frees its place at the gateway.
`cutAtEnd` counts these, and `abandoned` the ones that were given up on purpose. `longestExport` is the report that took longest to read to its end.

With more than one gateway each request goes to the next copy. If one of them is [lost](#lose-a-copy), the auditors
ask the other one again. `broken` in the file counts the requests without an answer. Any that a lost copy does not
explain fails the run. A searcher then waits twice as long between requests, because
one gateway alone allows an address 20 requests per second.

### Hold a report

```bash
RATE=5000 LARGEST_PERCENT=40 BATCH=500 HOLD_REPORT=180 MEASURE_SECONDS=780 bash docker/stress/run.sh --measured
```

A download reads from one snapshot of the database. While it lasts, PostgreSQL cannot remove the older versions of any row,
also not of the few rows that change with every batch. This option lets one auditor read a report of the largest
customer at 160 KB per second, until the gateway cuts it after `audit.database.report-timeout`, 10 minutes, or the load ends.
`held.json` and `heldReport` in the result say how long that was planned and how long it was. The run fails if the download ended
more than 10 seconds too early, because it then shows little of what a long one costs. Give the report time to grow first.
It needs about 100 MB for ten minutes.
Compare the result with that of a run without it.

### Run several copies

```bash
RATE=1000 INTAKE_COPIES=3 ENRICHMENT_COPIES=2 GATEWAY_COPIES=2 ALERTING_COPIES=2 bash docker/stress/run.sh --measured
```

The name of a service leads to any of its copies, and an open connection stays
with one of them. The loader therefore calls each copy by the name of its container.

- **Intake.** Successive batches of a customer take the copies in turn, so each
  copy gets an equal share of every customer. After a refusal or a lost answer the
  next attempt goes to the next copy, as it can behind a load balancer. The
  customer's one sender still waits for each answer before its next batch.
  That keeps its events in order, and the final checks verify the order.
- **Gateway.** The live reader, the look-ups and the final reads each take the
  copies in turn. The withdrawal of access is checked at every copy.
- The result lists the share, answers, refusals and accepted events of each copy.
  A run is unfit if a copy of intake accepted nothing in the scored time while
  another one did, or if its share of the events, first sent or accepted, is more
  than 10 percentage points away from an equal one. Otherwise a copy that refuses
  everything would stay hidden, because the next copy accepts its batches.
  A copy of the gateway must have given useful answers. Refusals and errors do not count.
- The other checks follow the settings. All partitions must be assigned, and each
  copy of enrichment and alerting must have some, before the load and at the end.
  The number of containers must be exact, and none may have restarted.
- Copies of intake share their limits for customers and partitions, but not the one for addresses. Copies
  of the gateway share the limits for reports, previews and look-ups. The
  limit of 48,000 waiting raw records is the same for any number of copies.
  A run that exceeds it writes its result and then exits with 1.

### Lose a copy

```bash
RATE=1000 INTAKE_COPIES=3 ENRICHMENT_COPIES=2 LOSE="intake=2@70 enrichment=1@160" MEASURE_SECONDS=200 bash docker/stress/run.sh --measured
```

`LOSE` names a service, one of its copies and a second of the load. The services are `intake`,
`enrichment`, `alerting` and `gateway`. The runner ends the copy with `docker kill`, as a
crash would, and starts it again after `LOST_SECONDS`. The service needs a second copy.
From the loss until a minute after the return has to be scored time, and
the next loss comes after that. The engine says when the copy ended and started.

- **The loader is the load balancer.** It asks each copy of intake or of the gateway for its health every second.
  After two failures in a row, of a check or of a request, the copy gets nothing more. After two good
  checks in a row it gets its share again. The summary says when both happened. This is so only for a
  service that loses a copy. Otherwise every copy keeps its share, so that a failure stays visible.
- **The time of a loss** is the minute after it. The events and alerts that were due in it, or
  were still under way when the copy went, are judged by themselves for each customer. In a long run the
  95% of the whole steady load would hide them.
- **`LOSS_RULE=relaxed`** is the default and [the agreed rule](../../docs/CAPACITY.md#the-agreed-load-and-its-limits). It allows 30 seconds for search and for the start of sending during that minute.
  The limits for acceptance, 2 seconds, and for alerts, 30 seconds, stay the same.
  The rest of the steady load is judged without that time and keeps all limits.
- **`LOSS_RULE=strict`** is for comparison. All limits hold during a loss too, and in the steady load with it.
- **One run answers for both rules.** The summary, and `lossRules` in the file, state the outcome and its reasons with each of them,
  from the same measurements. The verdict and the exit code follow the chosen rule. The checks after the verdict are the same for both.
- **Nothing may be lost** with either rule. All events and alerts have to arrive, and the final checks stay
  exact except for what a loss explains:

| Lost copy | What may have happened twice | Bound |
| --- | --- | --- |
| Intake | A batch is in the raw topic twice, and its events were read again | Only batches whose request to that copy got no answer |
| Enrichment | A publication was claimed again and is in the enriched topic twice | Two for each loss, claimed before it and acknowledged after it. The [order of the whole topic](order.awk) is checked then. |
| Enrichment | Events were uploaded or read again | Only what was under way in the 15 seconds before, with the same content |
| Alerting | An alert was attempted again | Each further attempt has a recorded reason. This is checked in every run with delivery. |
| Gateway | A look-up or a request of an auditor got no answer | Only at the lost copy. A look-up counts as `interrupted`. |

- A run is unfit if a loss did not go as planned, if the loader went on sending to a lost copy, or if a
  copy of intake or of the gateway did no work after its return. The final checks see that every copy of
  enrichment and alerting has partitions again. The shares of the copies of intake are compared only outside the losses.
- A copy that the balancer takes out of service without a loss gets a note. It was too slow for two checks.
- How often a sender may be refused during a loss has not been agreed. The attempts and [the longest run of refusals](#read-the-result) are only reported.
- A request breaks a moment before the engine notes the end of its copy. The runner therefore also notes when it was about to
  end the copy, `askedAt`. From then on the loss explains a request without an answer. The minute of a loss counts from the end of the copy.

`losses.txt` has the times of the engine. In `result.json` they are under `losses`, and `judged` has the slowest customer
of each part of the run. `bash docker/stress/order.test.sh` checks the check of the order without Docker.

### Switch the live reader off

The live reader checks isolation through the gateway during the load, with about
15 requests per second. That is also load on the database. To see its influence, compare
`LIVE_READER=off` with `LIVE_READER=scored`. Without it the isolation checks
after the drain still run. A run is unfit if the reader of the warm-up ran more
than 5 seconds into the scored time, or if the reader of the scored time covered
less than 90% of it.

### Explain the publication queue

```bash
RATE=8000 BATCH=500 DIAGNOSE=1 bash docker/stress/run.sh --measured
RATE=8000 BATCH=500 DIAGNOSE=1 ANALYZE_AT=20 bash docker/stress/run.sh --measured
```

[diagnosis.yml](diagnosis.yml) lets the disposable database count what each
statement costs and explain one in 20 statements of enrichment and alerting as they really ran.
[diagnosis.sql](diagnosis.sql) takes a sample every second as its owner, and
[publication.mjs](publication.mjs) puts both together. Do not use the times of such a
run as a baseline.

- **Time by stage** is split into time with a backlog and without. A backlog is at least
  ten waiting batches for each publishing thread. `claim` finds the next batch,
  `check` compares it with the stored events, `extend` extends its lease before it is sent, and `settle` records the acknowledgement.
  `workerPercent` is the share of the time of the threads that had a customer to
  work for. The rest is what the database does not see: checking digests, sending,
  waiting for Kafka, commits and the way to the database. `enqueue` belongs to storage.
- **Plans** are grouped by shape, with their times, the blocks they read, when they
  were used and how many batches waited then. `generic` counts plans that were made
  once for all values. The slowest plan of each group is in `result.json`.
- **Statistics** of both tables are shown for the largest backlog, and all
  automatic vacuums and analyzes are listed with their time.
- **Sessions** are the mean number of sessions of the services in each state, and what
  they waited for. `idle in transaction` after `check` is a thread that checks digests, sends or waits for Kafka.

`diagnosis.txt` and `plans.txt` hold the samples and plans, without values from
the statements. `ANALYZE_AT` also works without `DIAGNOSE`. The product never
refreshes statistics itself, so the summary says when a run did.

### Explain the delivery of alerts

A run with `DIAGNOSE=1` also explains the alerting service, best together with
[`DELIVERY=1`](#measure-alert-delivery). One thread in each copy claims the next alerts for all
workers, at most one for each customer. While its statement is slow, every customer waits.
[claiming.mjs](claiming.mjs) shows what it does.

- **Statements** of alerting are split into time in which an alert had been due for more than 2 seconds
  and time in which none had. `claim alerts` takes the next alerts, `hold alert` keeps one
  during its delivery, `settle alert` records the outcome and `record alerts` stores new ones.
  `claimerPercent` is the share of the time in which the claiming thread waited for its statement.
  An alert behind another one of the same customer is due too, also at a receiver that is faulty on purpose.
- **Plans** of the claim are grouped by shape, as above. `due` is how many alerts waited then, and
  `alertsRead` is how many the statement read. Its time is split by step. `waiting` looks for the
  customers that have a waiting alert, `drawn` locks the turns of some of them and finds their oldest
  alerts, `claimed` marks both, `suppressed` counts the alerts that were kept back, and `rest` reads
  and checks their events. `runs` says how often a step ran. `waiting` should read one alert
  for each customer. More of them mean that the cost grows with the backlog.
- **Refreshes** are the automatic vacuums and analyzes of `alert_history` with their time.
  A session can keep a plan until the next one.

### Compare configurations

[series.sh](series.sh) runs a list of configurations and compares their saved results.
Each line of the list is a name, a colon and settings. Quote a value that has spaces.

```text
# reader.list
reader-off: RATE=1000 LIVE_READER=off
reader-scored: RATE=1000 LIVE_READER=scored
```

```bash
REPEATS=3 bash docker/stress/series.sh reader.list target/stress/reader
bash docker/stress/series.sh --table target/stress/reader
```

Every configuration runs once before any runs again, so that a slow change of the
machine affects all of them. Each run has its own folder with `run.log`,
`exit` and its results. Run the same command again to continue an interrupted series.
Runs that have finished are kept, and an interrupted one starts over. The series stops when less than
`MIN_FREE_GB` (25) are free. Settings in the environment apply to every line that does not set them,
except to [a qualification](#qualify-a-build), which refuses them.
Only the settings in the tables for measured runs and alert delivery are accepted, except `RESULTS`.
A line with `COLLECTOR=1` is a [run of the collector](#measure-the-enrolled-mysql-collector) and takes the settings in the table there.
Each run keeps its settings in `settings`. If they changed since a finished run, the series
stops before its first run. Take another name or folder then. A run with invalid settings ends the series and is not kept as finished.

The table shows the median and the range. Times are those of the slowest customer. Only runs
with exit code 0 or 3 count. The others are listed below the table with the reason. So is a run whose exit code
and result contradict each other, for example a pass with alerts that never arrived.
An event that never finished counts as `never`, which is slower than any time.
A configuration whose runs used different settings gets no figures, and the exit code is 1.
Two configurations with the same settings are pointed out. For runs that lost a copy a line below the table says
how many met all limits [with either rule](#lose-a-copy). It includes runs that one of the rules left undecided.
Runs of the collector have a table of their own.

`bash docker/stress/series.test.sh` checks without Docker which lists are refused.

### Qualify a build

[qualification.list](qualification.list) has all runs for the agreed load: 5,000 events per second in total and
2,000 from the largest customer, three copies of intake and two of each other service. It also has the run for one
MySQL collector with 250 rows per second, which was agreed separately.

| Configuration | What it adds | Minutes for one run |
| --- | --- | ---: |
| `agreed` | A burst of 10,000 per second for 30 seconds, and auditors at work until the end of the burst or later | 9 |
| `complete` | The same, with the loss of a copy of each service | 15 |
| `customers-100` | 100 customers, without auditors | 12 |
| `collector` | One collector at 250 rows per second in a stack of its own, stopped for 30 seconds and started again. It has to keep up, to catch up and to store 95% of the rows within 10 seconds of their acceptance. | 7 |
| `headroom` | 6,500 events per second, without auditors. This load is a working value that nobody has agreed to yet. | 7 |
| `hanging` | 40 customers. 20 receivers never answer and one is slow. Without auditors. | 14 |

```bash
LOSS_RULE=relaxed DATABASE_MEMORY_MB=1536 REPEATS=3 bash docker/stress/series.sh docker/stress/qualification.list target/stress/qualification
```

These are the times on the PC of [the last qualification](../../docs/CAPACITY.md#where-and-how-it-was-measured), with the layers of the build already in the cache.
Three repeats take more than three hours. Close other programs, and keep the PC awake. Every run builds the checkout as it is then, so do not change it before the series ends. Two rules are not in the list,
because they decide what a pass means: the limits [during a loss](#lose-a-copy) and the
[memory of the database](../../docs/DATABASE.md#memory). Without them the runs use the relaxed rule and 384 MB.
Take another folder for other rules. A build is qualified only for the rules that the table names, and
only if every run of every configuration has met its limits, the collector included. The rule for a loss decides only about `complete`,
and the output [answers for both](#lose-a-copy), so one series is enough for either. The memory needs a series for each value.
A build has to pass with 1,536 MB, which the supported load [requires](../../docs/CAPACITY.md#what-this-load-needs). While a copy is lost it has to meet the relaxed rule.
Neither rule applies to the collector. Its stack has one copy each of ingestion, enrichment and the gateway, 384 MB for the database and the default rate and burst of a customer.

The runs use `QUALIFICATION=1`. For a line with it `series.sh` takes only `LOSS_RULE` and `DATABASE_MEMORY_MB` from the environment.
Any other setting that is still in the shell and not in the line ends the series before its first run, so
it cannot relax the result. The run itself accepts no other limits than those of the qualification and needs alert delivery without a cooldown.
It also refuses what would take a check away: another drain deadline, another time for which a copy is lost,
no live reader, refreshed statistics, or a load that ends before repeated attempts count. The table names faulty
receivers beside the rules, because their alerts are not judged. It also names the working values, because a pass then rests on limits that nobody has agreed to yet. `QUALIFICATION=1` adds limits that a run otherwise only reports:

- **The burst and the time after it** have the same limits as the steady load. Until its queue is empty, the largest
  customer may be 30 seconds behind the schedule.
- **The first alerts** of the new deployment, those of the warm-up and of the first minute, have the limit for alerts.
- **Repeated attempts** count from two minutes after the start, apart from losses. In steady load a customer may need 1% more
  attempts than it has batches, in the burst 5%. What the largest customer sends after the burst belongs to the burst until its queue
  is empty. The rest is steady load again. No batch may be accepted later than 10 seconds after its first
  attempt. These are working values, and a miss says so. A small customer has few batches, so a single refusal can be more than 1%.
  A run is unfit if a customer has no batch that counts.
- **The loader itself** may not be late in the burst and after it either.

Acceptance, search and the start of sending in the first minutes are reported and not judged.

## Measure alert delivery

A measured run normally approves no destination, and any delivery fails it.
With `DELIVERY=1` every customer has a webhook on [one local receiver](receiver.mjs),
and the run also reports how long each customer waits for its alerts.

```bash
DELIVERY=1 RATE=1000 LARGEST_PERCENT=40 bash docker/stress/run.sh --measured
DELIVERY=1 RATE=1000 RECEIVERS="hang=3,4 refuse=5 fail=6 slow=7 partial=8" bash docker/stress/run.sh --measured
```

The receiver uses TLS with a certificate made for the run. [approvals.sql](approvals.sql)
approves each address in the same table as in production. `load-02` is the
exception in every run. Its webhook is configured, but the approval is for another address.

| Setting | Default | Meaning |
| --- | ---: | --- |
| `DELIVERY` | 0 | 1 delivers alerts |
| `DELIVERY_LIMIT_MS` | 30000 | Limit for 95% of each customer's required alerts, from the first attempt to send the event |
| `RECEIVERS` | none | Receivers that are faulty on purpose, by customer number, such as `hang=3-11 refuse=12,13` |
| `RECEIVER_SLOW_MS` | 2000 | How long a `slow` receiver takes to confirm. The sender waits 5 seconds. |
| `RECEIVER_RETRY_AFTER_SECONDS` | 5 | What a `refuse` receiver asks for with every 429 |
| `COOLDOWN_SECONDS` | 0 | How long a rule stays quiet after an alert |

A `fail` receiver answers 503 and a `hang` receiver never answers. A `partial`
customer has a rule for Slack and e-mail, and its e-mail address is not approved.
Workers, attempts and waits between attempts are those of the product.

- **Required** is an alert that is not suppressed and whose customer has an
  approved destination. One event in 100 raises an alert. The runner refuses
  a scored time in which a customer would have fewer than 20, because a 95%
  figure would then be only the slowest one. If a cooldown leaves fewer,
  the run is unfit. It is also unfit if a customer has none in a part of the run that is judged by itself.
- **Every alert has to be recorded**, also for the customer without approval and for faulty receivers. Otherwise the limits count as missed.
- **Delivered** ends when the receiver confirmed the alert and the platform
  recorded it. The time starts at the first attempt to send the event.
- Failed, partly delivered and waiting alerts, and alerts that were never
  recorded, count as misses. One of them at a healthy receiver, at any time
  in the run, fails the run.
- An alert waits in two queues. In `unrecorded` it waits from the publication of its event until the
  alerting service has recorded it, whatever receiver its customer has. If a batch was
  published in parts, the last part counts. In `undelivered` it waits from then until its
  receiver confirmed it. `atStart` and `drain` take both from the records of the alerts.
  They leave alerts of slow, refusing, failing and hanging receivers out of `undelivered`,
  because the run does not wait for them. The samples in `queues` count those too and have no `unrecorded`.
- Only healthy receivers are judged. Customers with a faulty receiver are
  listed with the same figures, and their undelivered alerts are counted as
  not judged. The run does not wait for alerts of slow, refusing, failing
  and hanging receivers, so some are still waiting when the result is taken.
  Their attempts go on during the last checks.
- Suppressed alerts are counted and not required. A cooldown can hide a delay,
  because alerts that arrive together after it are suppressed. The default is therefore none.
- A suppressed alert must have been recorded within the cooldown of an alert of
  the same customer that was not suppressed. Any other one is listed as
  `wronglySuppressed` and is a miss, whatever receiver its customer has.
  The final checks repeat this in the database. Without a cooldown it applies
  to every suppressed alert.
- An alert at another customer's address, any request for `load-02`, any e-mail,
  a delivery without a confirmation or a confirmation without a recorded attempt
  is a failed check. The run then exits with 1, whatever it measured. A request
  for `load-02` or an e-mail counts even if it is cut off.
- The time of each confirmation is compared with `delivered_at`. A run is unfit
  if a delivery was recorded before its confirmation, beyond the uncertainty of the clocks.
  `settledLate` counts deliveries recorded more than 2 seconds after their confirmation.
- The engine corrects its time of day in small steps, and the receiver's clock does not follow.
  The runner therefore compares both clocks about once a second for the whole run. A
  delivery is judged by the two samples around it. Between them the distance can have had
  any value from one to the other, plus the uncertainty of each. The same rule
  decides whether a request came before the reading of the database. If there are no samples
  around a request, it counts as earlier only if the nearest one says so with 5 seconds to spare.
  An alert that is missing from the database is then still a failed check.
  `clock` in the file has the range and the changes of the distance. A change is listed when no
  single distance fits all samples since the last one, so a step smaller than
  the uncertainty of two samples is not. Two steps between two samples that cancel out are not seen.
- A run is unfit if the clocks were not compared for more than 5 seconds, if the samples do not
  reach from the first alert to the reading of the database, if a sample is broken, or if
  a delivery has a step so near that the uncertainty is above 25 ms. A sample
  with an uncertainty above 5 ms is left out and leaves a gap.

The receiver keeps one small record for each alert, for at most 100,000
alerts, and never what a request contained. `alerts.txt` and `receipts.txt`
beside the result hold customers, event and alert IDs, states and times.
`receiver-clock.txt` holds the samples of the clocks.

One copy of the alerting service has 8 workers. This runs more hanging
receivers than that against two copies:

```bash
DELIVERY=1 RATE=1000 ALERTING_COPIES=2 RECEIVERS="hang=3-11" bash docker/stress/run.sh --measured
```

## Measure the enrolled MySQL collector

A collector reads its source at intervals, so it has a limit of its own.
This run enrolls the packaged agent against a dedicated MySQL server that
writes its general log to a table, as the [security gate](../security/README.md)
and the recovery drills do. A separate client logs one synthetic statement
after another at a fixed rate. The stack is isolated like the others and has
no approved notification destination.

```bash
RATE=300 bash docker/stress/collector.sh
```

By default the load runs for three and a half minutes. After a warm-up and the
scored time, the runner stops the collector for 30 seconds while the load goes
on, starts it again and lets it catch up. Then it waits for the rows that are left.

| Setting | Default | Meaning |
| --- | ---: | --- |
| `RATE` | 300 | Rows per second that the client logs, 1 to 5000 |
| `WARMUP_SECONDS`, `MEASURE_SECONDS` | 30, 60 | Load before the scored time, and the scored time. That needs at least two pauses of the collector. |
| `STOP_SECONDS`, `CATCH_UP_SECONDS` | 30, 60 | How long the collector is stopped, and the load after its restart. Zero for the first leaves both out. |
| `DRAIN_SECONDS` | 300 | Time after the last row before the run gives up |
| `REFUSED_ROWS` | 5 | Rows at the very end that a session dates 13 hours back, so that intake refuses them |
| `HISTORY_ROWS` | 0 | Rows that are in the log before the collector is enrolled, up to 1,000,000 |
| `COLLECTOR_POLL_MS`, `COLLECTOR_BATCH_SIZE` | 15000, 500 | The settings `agent.poll-ms` and `agent.batch-size`. The defaults are what the agent ships with. |
| `SEARCH_LIMIT_MS` | 10000 | Limit for the time from acceptance to search, for 95% of the scored rows |
| `CLOCK_LIMIT_MS`, `LATE_LIMIT_MS`, `OTHER_CPU_LIMIT_PERCENT` | 250, 1000, 10 | When a run is unfit to score |
| `QUALIFICATION` | 0 | 1 refuses other limits, other settings of the collector, and another stop, load after it, drain deadline or number of refused rows than the defaults. The rate is still yours to set. |
| `RESULTS` | `target/stress/<project>` | Folder for the full result and the records behind it |

The agreed rate is 250 rows per second. [The qualification of a build](#qualify-a-build) includes it, and
`RATE=250 QUALIFICATION=1 MEASURE_SECONDS=120 bash docker/stress/collector.sh` runs it alone.
See [its results](../../docs/CAPACITY.md#one-mysql-collector).

Settings of measured runs that are still in the shell do not apply here, and intake has the limits that it
ships with. `bash docker/stress/collector-settings.test.sh` checks both without starting anything.

The exit codes are those of a measured run. 3 means that the collector fell
behind in the scored time or did not catch up after its restart, that rows were
left at the drain deadline, or that the scored rows took longer than
`SEARCH_LIMIT_MS` from acceptance to search. With `QUALIFICATION=1` that limit
also holds for the rows from just before the stop, during it and after the restart. A failed check is 1 and comes first.

- **Times** start at the time of the source row. **Accepted** ends when intake
  has answered with success, as the TLS endpoint in front of it sees it.
  **Searchable** ends when the event is committed, as in a measured run. Look-ups
  through the gateway must agree with the commit times.
- The limit for search counts from acceptance and not from the source row, because
  the pause of the collector alone can take longer. Without `QUALIFICATION=1` the times of the
  rows after the scored time are reported and have no limit except the drain deadline.
  A qualification judges them too, as the last point of this list says.
- A **cycle** is what the collector does between two pauses. It reads up to 20
  pages. If rows are left then, it has fallen behind. The report lists the
  cycles with their length, pages and rows. The rate that was measured comes from
  cycles that stopped at the limit of pages with rows left, and includes the pause.
- **Checkpoint age** is the time since the moment up to which the saved
  checkpoint proves coverage. It does not advance while rows are left.
- **Every row is accounted for.** The alias of a statement survives redaction and
  tells it from all others. Generated rows must equal the rows in the log, and
  each has to be accepted, refused or waiting. Waiting means that it comes after the
  saved position. A row before that position without a receipt is lost and fails
  the run. The same account is made while the collector is stopped.
  Refused rows must be in its quarantine, and every accepted row must be stored once.
- **Coverage must not run ahead.** No claim of the collector may include a row
  that it had not delivered. No report of the customer may confirm a time
  before which a row was not stored. The runner asks for that report about every
  two seconds. After the drain it has to be complete for the whole load, and to
  name a gap once rows were refused.
- **Nothing unexpected may pass the TLS endpoint.** One request with an unredacted
  value, a token in its body, another customer or an unknown route fails the run,
  even if a later attempt succeeds. So does a token or an unredacted value in an
  answer of intake. A request that breaks off when the collector is stopped does not.
- Rows from other sessions, including those of the collector, count for the
  length of the log and not for any other number. Nothing asks the source
  for a figure during the load, because the question would be another row.
- If the collector is behind when it is stopped, the times of the scored rows
  include the stop. To search for a rate, use `STOP_SECONDS=0`.
- A run is unfit for the reasons of a measured run that apply here, and if the
  collector was not stopped, or was stopped or started again more than 11 seconds after the scheduled time.
- `QUALIFICATION=1` also applies the limit for search to the rows from just before the stop, during it and after the restart, each part by itself.
  In each of them the client has to keep the rate.

### What one collector sustained on 29 December 2026

One PC with Docker Desktop, eight CPUs and 16 GB of memory for Docker, one
short statement per row from one client, one customer, revisions `264180c` and
`c7e492e`, which do not differ for a new log. The agent had its shipped settings and
256 MB of memory. The first run and the one at 800 had the default times. The others
had 90 scored seconds and no stop. These are observations and not a guarantee. They show where this collector reached its limit.
The agreed rate is lower, 250 rows per second.

20 pages of 500 rows and a pause of 15 seconds allow 666.7 rows per second if
reading took no time. It does take time, and the time grows with the log. MySQL has
no index on the log, so each page passes all rows that were read before.

| Rate offered | Rows in the log at the end | Result | Time to acceptance, p50 / p95 / p99 | Rows per second in full cycles |
| ---: | ---: | --- | ---: | ---: |
| 300 | 65,879 | Kept up | 7.2 / 14.2 / 15.0 s | 564.6 after the stop |
| 550 | 68,976 | Kept up | 8.1 / 14.3 / 15.0 s | not reached |
| 600 | 75,186 | Fell behind | 9.9 / 16.4 / 17.7 s | 580.6 |
| 800 | 175,352 | Fell behind | includes a stop | 560.2 |
| 300 | 1,037,632 | Kept up | 7.8 / 15.1 / 16.0 s | not reached |
| 400 | 1,050,115 | Fell behind | 16.8 / 25.4 / 27.0 s | 347.4 |

- With up to about 70,000 rows in the log, one collector kept up with **550 rows
  per second**, and 600 was too much. With a million rows it kept up with **300**,
  and 400 was too much. Each of these runs lasted two minutes.
- A cycle of 20 pages took 1.8 seconds at 20,000 rows, 3.6 seconds at 172,000
  and about 14 seconds at a million. No rate is sustained forever while the log
  keeps growing. At 300 rows per second a million rows take less than an hour.
  The collector never shortens the log, and replacing it is a
  [gap in coverage](../../docs/SOURCES.md#coverage).
- Search followed acceptance by less than a second at the 95th percentile. The
  pause decides how long a row waits. With 15 seconds it cannot be searchable
  within 10 seconds of the source row.
- At 300 rows per second the collector needed 38 seconds after a stop of 30
  seconds to catch up. At 800 the backlog reached 66,876 rows and the checkpoint
  an age of 322 seconds. It caught up 184 seconds after the restart, 124 seconds
  after the load ended.
- All rows were accounted for in every scored run, and no claim or report covered a
  row that still waited. With a drain of one second, 72,000 generated rows were
  59,041 accepted and 12,959 waiting.

Not tested: several sessions at once, long statements, other settings of the
collector, a network with delay, and more than one collector.

## Interpreting the measurements

- The loader measures time until Kafka acknowledges successful batches.
  Percentiles include server-side waits. Rejected attempts and client sleeps
  affect the total duration. The two-second wait protects the broker at the
  cost of higher latency when many customers share one partition.
- The progress lines compare unique receipts with committed dashboard
  totals. The loader snapshots receipts every second and Postgres is queried
  slightly later. The reported gap is an estimate clamped at zero.
  Each sample also reports committed events waiting for publication.
  Their raw consumer offsets can already have advanced.
- The ingestion service samples broker offsets independently. Its
  `peakTotal` includes replays and observes only the raw topic. Final
  verification requires zero lag on both topics across all 30 assigned
  partitions. Only canonical events reach the enriched topic. An unused
  partition can have no commit only when its end offset is zero.
- The storage span measures the interval between the first and last
  `recorded_at` timestamps in Postgres. It excludes startup and subsequent
  evidence, signed read and export checks.
- Kafka routes by customer. As lightly loaded partitions drain, fewer workers
  can contribute. A large customer's final batches still face the configured
  per-customer quota. Expect overall throughput to drop toward the end.

## Historical runs before canonical publication

The measurements below predate V16 and V17. The earlier pipeline published
replays to the enriched topic and recorded no durable publication receipts
or alert evidence snapshots. Those counts describe earlier builds only.
Their rates are how fast a fixed volume got through while senders waited for each answer. They say nothing about
how long a customer waits and are not the [supported load](../../docs/CAPACITY.md).

### Customer role checks, 26 December 2026 UTC

The one-million-event run above exercised the signed customer roles. The
first attempt timed out during concurrent development and test activity.
The rerun used a fresh project with the private demo services paused
except for Postgres. It kept the same timeouts and assertions.

- All 1,008,000 Kafka records reached enrichment. Both consumer groups
  drained, with no dead-letter records. The measured enrichment backlog
  peaked at 26,000. Storage contained 1,000,000 events and 10,027 alerts.
- During intake, 930 read checks included 154 expected denials. After
  intake, 1,560 requests included 994 expected denials. Neither phase
  retried. All 240 directed customer pairs passed. The Analyst CSV files
  reconciled exactly 1,000,000 rows. No foreign customer markers were
  detected in the checked responses, exports or stored evidence.
- Four of 16 simultaneous Analyst previews completed across customers.
  One of eight completed in the single-customer burst. Others received
  the expected 429 responses. Both recovery checks passed.

### Ten million events for 100 customers, 25 December 2026

The same throughput settings used for the 16-customer repeat handled
100 simultaneous synthetic senders. They reused event IDs and timestamps.
The largest sender produced 388,387 unique events. Each of the others
produced 97,087. Docker exposed no ports on this test stack. The local
demo kept receiving its own events in a separate project.

| Measurement | 100 customers |
| --- | ---: |
| Accepted events / replays | 10,000,000 / 50,000 |
| Successful batches / HTTP 429 / HTTP 503 | 20,282 / 33,823 / 113 |
| Time to acknowledge / unique events per second | 904.704 s / 11,053 |
| Batch p50 / p95 / p99 in ms | 582 / 1,857 / 2,003 |
| Time from first to last row in Postgres | **903.386 s** |
| Largest sampled intake lag / final lag in both groups | 48,000 / 0 |
| Largest observed gap between receipts and rows | 46,000 |
| Raw / enriched records | 10,050,000 / 10,050,000 |
| Dead-letter records | 0 |
| Alerts recorded / suppressed | 100,113 / 99,846 |
| Evidence files / lines checked | 19,318 / 10,033,500 |
| SOC 2 rows / uncompressed bytes | 10,000,000 / 2,766,046,171 |
| Mixed-customer batches refused | 9,900 of 9,900 |

**Retry cost.** The intake response counts above cover valid batches
including replays. The server also returned ten temporary 503 responses
during mixed-write checks. All 123 reported that the request capacity
was full. No retry reported a failed Kafka write. Every mixed batch
ultimately returned 403. The longest consecutive refusal streak on one
batch was 66. The median customer saw a worst streak of 20. The queue
gives admitted waiters a turn, but a request refused before joining it
must compete again. The first customer finished at 146.1 seconds and the
last at 904.7 seconds. The busiest partition took 780,696 records and
the lightest took 97,587. Watch client retry age as well as broker lag.

**Isolation during writes.** The first minute included 912 signed and
anonymous checks, with 137 expected denials. A separate live sweep
verified each owner's private event, alert and rule, then checked all
9,900 ordered pairs while events were still arriving. The ten readers
made 39,600 requests without a retry. All 29,700 foreign object reads
returned 404 and all 9,900 foreign cursors returned empty pages.
The runner now launches that extra sweep automatically.

**After intake.** The same 39,600 checks passed a second time without
retries. Each customer's signed report included every expected event
exactly once. The 100 owner checks covered 100,113 alerts, rule edits,
operator access and dashboard totals. The owner and report phases each
retried one request. The evidence files contained 10,000,000 unique
events and 33,500 replayed lines. The remaining 16,500 replays reused
existing evidence. Both Kafka topics counted all 50,000 replays.
The database checks reported zero violations across all 107 counts,
including the customer-by-customer digest and file comparisons. All
eight services stayed up with no restarts or out-of-memory kills.

**Preview overload.** Three successive bursts of 34, 33 and 33 callers
from distinct customers admitted four requests apiece and returned 429
to the remaining 88. A burst of eight for one customer admitted one
request. Each accepted request scanned 50,000 candidates, returned the
expected five samples and reported truncation. A fresh request succeeded
after each burst.

### Getting below 252 seconds on 25 December 2026

The matched workload kept the same 16 customers, 2,375,016 unique events,
8,000 retries of already accepted events, 500-event HTTP batches, 23,766
expected alerts and the original ID collisions. Each run started with an
empty database and broker. The [interactive timeline](../../docs/auditflow.html#load)
uses [aggregate counts](../../docs/stress-samples.json) from verified runs.

| Measurement | Prior run | Partition trial | Throughput profile |
| --- | ---: | ---: | ---: |
| Intake partitions / workers | 6 / 6 | 24 / 8 | 24 / 8 |
| Backlog target per partition | 8,000 | 2,000 | 2,000 |
| Delay between offset checks | 250 ms | 100 ms | 100 ms |
| Maximum events per consumer poll | 500 | 500 | 1,000 |
| Sustained limit per customer per second | 2,000 | 2,000 | 6,000 |
| First to last row in Postgres | 319.775 s | 324.631 s | **233.660 s** |
| Time to acknowledge | 319.7 s | 325.7 s | 235.3 s |
| Largest sampled intake lag | 47,953 | 26,000 | 26,000 |
| Largest sampled gap between receipts and storage | 37,190 | 21,546 | 19,165 |
| Batch p50 / p95 / p99 in ms | 259 / 802 / 1,546 | 217 / 1,330 / 1,865 | 205 / 1,406 / 1,925 |
| HTTP 429 / HTTP 5xx at intake | 183 / 0 | 291 / 0 | 242 / 0 |

Redistributing work alone missed the target. With 24 partitions the
largest customer shared its partition with one other customer, down from
five. The 2,000/s quota still limited progress while other workers were
idle. The final trial raised the sustained limit for every customer in the
[throughput overlay](../throughput.yml) and let enrichment write larger
batches. The burst allowance stayed at 20,000. Keep the base configuration
where the original rate is a contractual limit. Both settings were changed
together, so this comparison cannot assign a speedup to either alone.

The last customer finished 51.2 seconds after the other 15. Time to store
the full workload fell by 86.115 seconds. The p95 acknowledgement took
604 ms longer than before. Both new trials passed the 240 directed pairs,
every signed export, the evidence checks and the final zero-lag checks.
The 233.660-second trial checked 3,780 evidence files, all 2,383,016 lines
and 657,664,993 uncompressed CSV bytes. The local demo ran alongside these
tests. The first trial's verification overlapped the next run's startup.
Timings are observations from this machine, not a production guarantee.

### Ten million events on 24 December 2026

[Explore the timeline](../../docs/auditflow.html#load) or inspect the
[aggregate samples](../../docs/stress-samples.json). The chart uses paired
readings of receipts and stored rows. At 65 seconds the loader had
1,144,532 unique receipts and Postgres had 1,113,032 rows. The largest
observed difference was 47,500 at 149 and 162 seconds. The broker's
independent peak reading was 48,343 records across six intake partitions.
Both consumer groups caught up. There were no failed records in either
dead-letter topic.

| Measurement | 32 customers |
| --- | ---: |
| Unique events / replays | 10,000,000 / 16,000 |
| Largest customer / each other customer | 1,142,866 / 285,714 |
| Accepted batches / HTTP 429 / HTTP 5xx | 20,082 / 2,046 / 0 |
| Longest sequence of throttled attempts on one batch | 3 |
| Time to acknowledge / unique events per second | 1,220.9 s / 8,191 |
| Successful batch latency p50 / p95 / p99 | 762 / 1,537 / 2,004 ms |
| Time between first and last event stored | 1,220.2 s |
| Kafka input / enriched messages | 10,016,000 / 10,016,000 |
| Alerts recorded / notifications suppressed | 100,059 / 99,975 |
| Evidence objects / lines checked | 31,147 / 10,015,994 |
| SOC 2 rows / uncompressed bytes | 10,000,000 / 2,813,080,555 |
| Final gateway requests / expected denials / retries | 5,316 / 3,362 / 0 |

**Customer boundaries.** Four live read passes made 3,400 requests, with
552 expected denials. The loader first tried 32 mixed batches. A separate
`node write.mjs pairs` pass in the loader exercised all 992 ordered pairs
while intake was still active. Each returned 403 with a generic error.
The full pair check now runs automatically. No rejected event reached
storage. The evidence scan found every unique event, plus 15,994 extra
copies. Six replayed lines reused content-addressed evidence. The Kafka
offsets counted all 16,000 replays. The 84 alerts marked sent used local
logging. No webhook or mail server was configured.

All 992 directed read checks passed for events, alerts, rules and foreign
paging cursors. Every database reference and digest matched the evidence
for its own customer. No unexpected cross-customer data appeared in the
signed responses or exports. All eight containers stayed up without a
restart or memory kill. Four of 32 simultaneous previews completed across
customers and one of eight completed for a single customer. The others
returned the expected 429. Both follow-up requests succeeded.

**Where the time went.** The busiest partition received 3,433,078
messages, six times the load on either of the quietest two. The first
31 customers finished in 807.5 seconds. The largest then ran alone at its
2,000-event/s limit for almost seven minutes. Bounded waiting moves some
of the delay to the sender. A client must retain unacknowledged batches
and retry with stable IDs. These numbers describe one local broker and
one instance per service on Docker Desktop with eight CPUs and 8 GiB of
memory. The demo and parts of the Maven suite also ran on this machine.

**What changed.** An initial attempt stopped after a customer on the
busiest partition received 30 consecutive refusals. It is excluded from
the results. Ingestion now gives waiting customers a turn in arrival order
on each partition. The loader uses a two-minute retry deadline per batch.
Compose runs one enrichment worker per partition, the evidence writers
share serialization within a batch, and V8 groups counter updates by hour
before expanding controls. The customer routing key, quotas and write
order are unchanged. See [queue controls](../../docs/SECURITY.md#manage-a-growing-queue).

### Repeat with the original 16 customers

The 10-million run used the partition queue, six enrichment workers,
shared evidence and V8. While it ran, testing exposed an overlap between
offset sampling and a publish still awaiting acknowledgement. The final
build holds that reservation until a sample starts after the send finishes.
It also accounts for expired Kafka offsets and bounds the request memory
used by waiting batches. This repeat used that build, the original
2,375,016 unique events and 8,000 replays. It also included all 240 mixed
write checks. Background activity and request timing differed.

| Measurement | Original | Final build |
| --- | ---: | ---: |
| Unique receipts around the first minute | 2,010,516 | 1,200,516 |
| Stored at about 65 s | 630,014 | 1,193,016 |
| Estimated gap at that point | 1,380,502 | 7,500 |
| Largest paired gap observed during the run | Unmeasured | 37,190 |
| Largest sampled Kafka lag across intake partitions | Unmeasured | 47,953 |
| Intake duration | 241.9 s | 319.7 s |
| Time between first and last event stored | 252.3 s | 319.8 s |
| Successful batch latency p50 / p95 / p99 | 16 / 168 / 285 ms | 259 / 802 / 1,546 ms |
| Unique receipts per second | 9,818 | 7,429 |
| HTTP 429 / HTTP 5xx during intake | 835 / 0 | 183 / 0 |
| Alerts recorded | 23,766 | 23,766 |

The original 1.38 million was a rough estimate from readings several
seconds apart. The repeat paired readings more closely. Neither gap is a
broker offset. At about 65 seconds, Postgres had committed 563,002 more
events. Completing the workload took longer. The busiest partition still
carried 47.3% of the messages, and the largest customer shared the queue
with five others before spending the last 176 seconds sending alone.

All 240 ordered pairs passed the mixed write and foreign read checks.
The final signed pass made 1,537 requests with 914 expected denials and
no retries. All 2,375,016 CSV rows and 8,447 evidence files reconciled.
Both Kafka groups reached zero lag with 2,383,016 messages on each
topic, including replays. There were no dead letters, restarts or
unexpected customer markers.

### Earlier baseline on 24 December 2026

Two complete runs verified 3,382,032 synthetic events and 33,852 alerts.
All 240 customer pairs passed. We found zero unauthorized cross-customer
responses, missing events, duplicate alert rows or mismatched evidence
references. Both pipelines drained with no dead-letter records.

Local Docker Desktop had eight CPUs and 8 GiB of memory. One instance of
each service ran with the repository's default capacity limits. The local
demo also ran during testing. Maven integration tests overlapped the repeat
run. The two workloads and background activity differed, so the timings
describe each run individually.

| Metric | Large run | Cold start with fixes |
| --- | ---: | ---: |
| Unique events / intentional replays | 2,375,016 / 8,000 | 1,007,016 / 8,000 |
| Events for the largest customer | 500,001 | 212,001 |
| Successful batches / HTTP 429 / HTTP 5xx | 4,782 / 835 / 0 | 2,046 / 162 / 0 |
| Time to acknowledge / unique events per second | 241.9 s / 9,818 | 98.3 s / 10,240 |
| Successful batch latency p50 / p95 / p99 | 16 / 168 / 285 ms | 70 / 267 / 515 ms |
| Time between first and last event stored | 252.3 s | 126.8 s |
| Alerts recorded | 23,766 | 10,086 |
| SOC 2 rows / uncompressed bytes | 2,375,016 / 657,664,993 | 1,007,016 / 278,534,674 |
| Evidence files / lines checked | 7,677 / 2,383,016 | 3,849 / 1,014,930 |
| Dead-letter records | 0 | 0 |

The cold-start repeat acknowledged all 8,000 replays. The evidence volume
had 7,914 additional copies of event lines. Content-addressed objects can
be reused when the entire batch is identical. Every unique ID was present.
The final signed read made 1,480 requests with 914 expected denials. Coverage
expanded on the repeat to include all 240 foreign alert lookups and 96
attempts to edit or delete a different customer's rule.

**The backlog was the first limit.** Ingestion acknowledged 2,010,516
unique events in roughly a minute. Around 65 seconds, Postgres held 630,014.
One of six partitions carried 47.3% of the messages. The larger customer
took 242 seconds to submit its events, while the other 15 finished in about
54 seconds. The per-customer limit is 2,000 events/s after a burst of
20,000. Acknowledgement means Kafka accepted a batch. Watch consumer lag,
assignment and time to visibility before raising intake quotas.

**The gateway limited expensive queries.** Four of 16 simultaneous previews
completed across customers, then one of eight for a single customer. The
rest returned 429 and a fresh preview succeeded after each burst. A preview
with 50,001 events sharing timestamps at the cutoff initially claimed one
more event than it evaluated. Stable ordering and a corrected count fixed it.

**The large run also exercised a V6 to V7 upgrade.** The old database accepted
an alert linked to a different customer's rule in a rolled-back test. No
unauthorized API read succeeded. V7 rejected the same insert
on the populated database. The post-upgrade signed read made 1,217 requests
with 594 expected denials. See [upgrade checks](../../docs/SECURITY.md#check-ownership-before-upgrading-to-v7).

**A separate cold start exposed a delay.** Kafka created the enriched topic
with a single partition before enrichment declared six. Only 4,776 of 10,086
alerts were visible even though the assigned partition showed zero lag.
The other five partitions joined at the five-minute metadata refresh and all
10,086 alerts arrived. Editing the runner during that diagnostic run
interrupted its final checks. Its events are excluded from the fully checked
totals. Consumer auto-creation and local broker auto-creation are now off.
Starting the subscriber first on the corrected stack gave it all six
partitions before intake. All 16 customers had alerts within the first
minute. The first and last alerts were 126.7 seconds apart.

## Boundaries

This workload exercises the authenticated HTTP ingestion path, Kafka, the
Postgres application schema, the S3-compatible volume and signed gateway
routes. It does not certify isolation for every input or deployment. Cloud
permissions, real notification destinations, provider configuration
and browser history need separate checks. So does the behavior of several copies
beyond a [measured run with copies](#run-several-copies). [Supported load](../../docs/CAPACITY.md#not-tested) lists what was not tested. The
[collector run](#measure-the-enrolled-mysql-collector) covers one MySQL collector.
Use a dedicated MySQL instance for each collector customer because
the general log spans the server. The [interactive guide](../../docs/auditflow.html)
includes a tour of these checks and their source files.

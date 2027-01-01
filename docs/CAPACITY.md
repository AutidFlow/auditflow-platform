# Supported load

AuditFlow is built and tested for the load on this page. It was measured on 31 December 2026 on
**one PC that also produced the load**. The numbers describe that PC, those settings and small synthetic events.
They are no promise for other hardware, for a cloud or for a longer time. Before you rely on them elsewhere,
[repeat the measurement](#repeat-the-measurement) there.

- **While every copy of every service runs**, all agreed limits held for every customer in every valid run.
- **While a copy is lost**, no event was lost or stored twice, but after the loss of a copy of enrichment some
  customers wait for 10 to 15 seconds. So [two limits are wider](#while-a-copy-is-lost) for a minute, and all runs met them.
- **The database needs at least 1.5 GB of memory (1,536 MB)** for this load. The separate runs of the collector had 384 MB.

## The agreed load and its limits

The maintainer set this load on 30 December 2026, before the runs on this page.

| Load | Together | Largest customer |
| --- | ---: | ---: |
| Steady | 5,000 events per second | 2,000 per second, 40% |
| Burst of 30 seconds on a settled system | 10,000 events per second | 4,000 per second |
| One MySQL collector | 250 rows per second | |

The limits hold for 95% of the events of each customer separately. Times start at the first attempt to send an event, so they
include refusals and the pauses before another attempt.

| What | Limit |
| --- | --- |
| Accepted by intake | 2 seconds |
| Searchable through the gateway | 10 seconds |
| Required alert confirmed by its receiver, also in the first minutes of a new deployment | 30 seconds |
| First attempt behind the schedule of the sender | 2 seconds. 30 for the largest customer in a burst and until its queue is empty. |
| Every queue empty after a burst | 5 minutes |

**In the minute after the loss of a copy** of a service, search and the first attempt may take 30 seconds for every customer. The maintainer
decided that on 1 January 2027, after the runs on this page. All other limits stay.

A sender that waits for refused or slow batches falls behind its schedule. Without the limit for the first attempt that wait would stay hidden.

## What this load needs

The defaults of the product are for less. The measurement had these settings, and the results hold only with them:

| Setting | Default | Measured |
| --- | ---: | ---: |
| Copies of ingestion / enrichment / alerting / gateway | 1 each | 3 / 2 / 2 / 2 |
| `audit.ingestion.tenant-rate-limit.events-per-second` | 2,000 | 3,000 |
| `audit.ingestion.tenant-rate-limit.burst` | 20,000 | 60,000 |
| `audit.ingestion.topic-partitions` and `audit.enrichment.dead-letter-topic-partitions` | 6 | 24 |
| `audit.ingestion.backlog.enabled` | `false` | `true` |
| `audit.ingestion.backlog.max-per-partition` | 8,000 | 2,000 |
| `audit.ingestion.backlog.sample-ms` | 250 | 100 |
| `audit.enrichment.concurrency` for each copy | 2 | 8 |
| `audit.enrichment.max-poll-records` | 500 | 1,000 |
| `audit.alerting.cooldown` | 5 minutes | 0, so that every required alert is sent |
| Memory of the database | 384 MB in the local Compose file | 1,536 MB |

- **The rate for one customer** holds for all copies and every customer. The default refuses
  [the burst of the largest one](SECURITY.md#limits-that-copies-of-intake-share).
- **Set 24 partitions only on a fresh broker.** On a topic in use this can change the order of a customer's events. See
  [how to manage a growing queue](SECURITY.md#manage-a-growing-queue).
- **These copies need 97 connections**, which is all that PostgreSQL offers by default. See [the budget](DATABASE.md#connections).
- **1.5 GB of memory for the database is a requirement.** The maintainer decided that on 1 January 2027. Less was tried only in shorter runs of earlier builds. With 384 MB and auditors at work
  [2 of 10 missed a limit](DATABASE.md#memory).
- All other settings of the services were the defaults, such as
  [three downloads and dry runs at a time](SECURITY.md#verification-and-incident-response) and
  [what may wait for publication](PUBLICATION.md#how-much-may-wait).

More copies than these have not been tested. A further copy does not raise
[the limits that copies share](SECURITY.md#limits-that-copies-of-intake-share).

## Where and how it was measured

- **Machine:** one PC with Docker Desktop, eight CPUs and 16 GB of memory for Docker. The platform, the sender, the receiver of the alerts and the
  auditors shared it. It was about 50% busy with auditors and 27 to 34% without.
- **Platform:** one Kafka broker without replicas, one PostgreSQL 16 and one local object store. Each copy of a service
  had at most 512 MB of memory and Kafka 640 MB. There was no limit for CPU time. The network was inside one machine.
- **Load:** synthetic events of about 320 bytes as a CSV line, 500 in a request, one request of a customer at a time.
  There were 16 customers unless a row says otherwise. One event in 100 raised an alert, without a cooldown.
  One customer had no approved destination on purpose, and none of its alerts was sent.
- **Auditors** at work searched, listed, previewed and exported for several customers during the load.
- **Builds:** `47b58b2` and `4430a97`. They differ only in the test tool. All runs of `complete` and the fourth of `agreed` are of `4430a97`.
- **Length:** each run lasted minutes on an empty database. The longest load was 580 seconds with 3,050,016 events.

[The stress test](../docker/stress/README.md#qualify-a-build) explains the configurations and when a run counts.

## Results without a lost copy

Each value is the 95% of the slowest customer in the worst run. Times are in seconds.

| Steady load | Runs within all limits | Accepted | Searchable | Alert | Behind schedule | Alert, first minutes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| **Limit** | | **2** | **10** | **30** | **2** | **30** |
| `agreed`: 5,000 per second, auditors | 4 of 4 | 0.63 | 1.15 | 1.39 | 0.01 | 3.55 |
| `customers-100`: 5,000 per second from 100 customers | 3 of 3 | 0.83 | 1.59 | 1.70 | 0.01 | 6.85 |
| `hanging`: 40 customers, 20 receivers never answer and one is slow | 3 of 3 | 0.54 | 0.91 | 1.12 | under 0.01 | 6.00 |
| `headroom`: 6,500 per second | 3 of 3 | 0.27 | 0.87 | 0.96 | 0.23 | 3.77 |

In `hanging` only the alerts of the 18 customers with a healthy receiver are judged. All of them arrived. `headroom` is no part of the agreed load.
See [what is not decided](#not-decided-yet).

**The burst** was measured in `agreed`, in all four runs:

| | Accepted | Searchable | Alert | Behind schedule |
| --- | ---: | ---: | ---: | ---: |
| During the burst | 1.09 | 1.99 | 2.08 | 13.64, the largest customer |
| After it | 0.67 | 1.17 | 1.30 | 0.28 |

All queues were empty 25 to 33 seconds after the burst. So the largest customer has to keep its events for some seconds in a burst.
Any other customer stayed within 2 seconds of its schedule.

**In the first minutes** of a new deployment only alerts have a limit. Other times were longer there than later. In the worst run 95% of the slowest
customer's events were accepted within 4.5 seconds and searchable within 7.1, and the largest customer was 10.1 seconds behind its schedule.

**Auditors** got 95% of their ordinary lists within about 0.03 seconds. The limit is 2. The gateway refuses downloads and previews while others use
their places. After one more attempt 5 to 8% of the previews and 4 to 7% of the exports were still refused in `agreed`, and 15 to 20% and 14 to 24% in `complete`.
The longest report had 868,289 events and took 137 seconds over a line of 2 MB per second.

**An exception to the times.** Events of a customer with [a batch that failed its check](PUBLICATION.md#a-batch-that-fails-its-check) can wait for publication, and so for
their alerts, until the batch is repaired. Only their number has a limit, and not their age. An age limit would stop the customers on the same partition too. The maintainer agreed to that on 1 January 2027.

**Customers on the same raw partition wait together.** One of the 16 shared its partition with the largest customer, and it
was often the slowest. See [how much may wait](PUBLICATION.md#how-much-may-wait).

After every run, also with lost copies, all accepted events were stored and published once, and all required alerts of healthy receivers were delivered.
The digests and the order of the events were right. No event was left over or set aside, and the checks found nothing of one customer in an answer, an
export or an alert of another.

## While a copy is lost

In `complete` one copy of each service was killed during the steady load, one after the other, and started again after 30 seconds. It was healthy
again 36 to 40 seconds after its loss. Auditors worked and the burst followed. There are four valid runs.

| Lost copy | What happened |
| --- | --- |
| Ingestion, one of three | The sender stopped using it within 0.3 seconds. One request in each run got no answer, was sent again and was accepted 1.1 to 1.2 seconds after its first attempt. |
| Enrichment, one of two | The 7 to 9 customers whose partitions it had stood still for 10.2 to 14.5 seconds. Nothing of theirs was stored, and intake refused more once their partition had no room. Kafka waits [ten seconds after the last sign of life](PUBLICATION.md#interruptions) before it gives the partitions to the other copy. |
| Alerting, one of two | 7 to 9 customers got no alerts for 16.2 to 17.2 seconds. Kafka waits 15 seconds here. Their events were stored and searchable as usual. |
| Gateway, one of two | It got no more requests after 0.4 to 1.3 seconds. Two to four requests of auditors broke in each run and had to be sent again. |

The sender in this test was also the load balancer, and asked each copy for its health every second. One that
asks less often goes on sending to a lost copy for longer.

These are the slowest 95% of any customer in the minute after each loss, over all four runs, in seconds:

| Lost copy | Accepted | Searchable | Alert | Behind schedule |
| --- | ---: | ---: | ---: | ---: |
| Ingestion | 0.51 | 1.00 | 1.07 | 0.03 |
| Enrichment | 1.49 | **10.89** | 11.21 | **13.07** |
| Alerting | 0.80 | 1.33 | 14.97 | 0.37 |
| Gateway | 0.56 | 1.25 | 1.38 | 0.39 |

The two bold values are over the usual limits and within those for the minute after a loss. The test can apply two rules to the same measurements. `relaxed` is the agreed one:

| Rule | Limits in the minute after a loss | Runs within all limits |
| --- | --- | --- |
| `relaxed`, agreed | 30 seconds for search and for the time behind the schedule. 2 seconds for acceptance and 30 for alerts stay. | **4 of 4** |
| `strict`, for comparison | The same as always, apart from the working values below | **0 of 4** |

**Single requests waited longer.** The table shows 95% of the events. After the loss of the copy of enrichment the slowest request took 6.2 to 13.6 seconds until it was accepted, and in
three of the four runs two requests took more than 10 seconds, one of the largest customer and one of a small one. That small customer needed up to 16.7% more attempts
in this minute. Both rules leave requests that a loss affected out of [the working values](#not-decided-yet) for repeated attempts and the latest acceptance, so none of this counts as a miss.

Under `strict` all misses of these four runs come from the loss of the copy of enrichment. The time behind the schedule was over 2 seconds in all four runs, and search was
over 10 seconds in two. In two runs the whole steady load of the largest customer was over the limit too, with 4.78 and 5.90 seconds,
because this rule counts the minute of the loss there as well. The losses of the three other services met the strict limits in every run.

The burst came after all copies were back. In these runs the largest customer was up to 16.94 seconds behind its schedule in it, and all queues were empty 26 to 47 seconds after it.

Six earlier attempts of `complete` do not count, because the client of the auditors ended its own long downloads. The tool is corrected.
Five of them left enough records to compare. None missed a limit of `relaxed`, and four missed limits of `strict`. One of these was also 9.45 seconds
behind its schedule after the loss of a copy of ingestion, which happened in no valid run.

## One MySQL collector

One collector at 250 rows per second met its limits in three of three runs. It had a stack of its own with one copy each of ingestion, enrichment and the gateway, without alerting, 384 MB for the database and
the default rate and burst of a customer. Intake checked its backlog as in the local Compose file and took events of at most 12 hours, and enrichment had six consumers. Each run logged 67,505 rows and stopped the collector for 30 seconds.

- 95% of the rows were searchable 0.72 seconds after their acceptance. The limit is 10 seconds.
- Counted from the source row it took 14.4 seconds, because the collector pauses for 15 seconds between two readings. No limit applies to that.
- After the stop it had caught up within 4.6, 5.1 and 21.6 seconds.
- Every row was accounted for: 67,500 accepted and 5 refused on purpose.

**The rate falls as the log of MySQL grows**, and the collector never shortens that log. Each run had only about 70,000 rows in it. See
[what one collector sustained with a longer log](../docker/stress/README.md#what-one-collector-sustained-on-29-december-2026).

## Not decided yet

These are working values, with which the runs were judged. Nobody has agreed to any of them.

| Question | State |
| --- | --- |
| How often may a sender be refused? | Working value: at most 1% more attempts for each customer in steady load and 5% in a burst, and no batch accepted later than 10 seconds after its first attempt. Counted from two minutes after the start and without requests that a loss affected. How long a single request may take [after a loss](#while-a-copy-is-lost) has no limit. Otherwise the most was 4.17% in a burst, which was a single refusal of a small customer, and the slowest batch took 3.2 seconds. |
| How much headroom must a build have? | Working value: 6,500 events per second, 30% above the steady load. |
| How often may an auditor be refused? | Working value: at most half of the requests of a kind after one more attempt. |

## Not tested

- Other hardware, a cloud, a managed database, several brokers, or a network between the services.
- The loss of Kafka, PostgreSQL or the object store under this load. [The recovery drills](RECOVERY.md) cover such failures without it.
- The loss of two copies at once, or of any copy during a burst.
- A copy of enrichment that dies while it publishes a batch, under this load. That happened in none of the four runs.
  [A test without this load](../services/enrichment-service/src/test/java/com/auditflow/enrichment/PublicationTakeoverIntegrationTest.java) covers it.
- The 5,000 events per second on these builds with less than 1,536 MB for the database. Only earlier builds had [shorter runs with 384 MB](DATABASE.md#memory).
- Lost copies, auditors or a burst together with 100 customers, with hanging receivers or with 6,500 events per second.
- More than 100 customers, or more copies than in the table above.
- Larger events, smaller requests, or more than one alert in 100 events.
- Hours or days of load, and a database that is already large.
- Limits for the time of searches, statistics, summaries, previews and exports. They were measured, but no limit was agreed.
- More than one collector, several sessions in its source, long statements, or a collector together with the steady load.

## Repeat the measurement

```bash
LOSS_RULE=relaxed DATABASE_MEMORY_MB=1536 REPEATS=3 bash docker/stress/series.sh docker/stress/qualification.list target/stress/qualification
```

This takes more than three hours. Close other programs first. The output gives the result with both rules for a lost copy, and names the working values.
[Qualify a build](../docker/stress/README.md#qualify-a-build) has the details. On a running deployment,
[the reasons for refusals](SECURITY.md#limits-that-copies-of-intake-share) and [the gauges of publication](PUBLICATION.md#how-much-may-wait)
show when the load is too high.

Replace the numbers on this page when a newer build is qualified. Do not add single measurements elsewhere.

package com.auditflow.ingestion;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.auditflow.ingestion.TestEvents.event;
import static com.auditflow.ingestion.TestEvents.json;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.within;
import static org.awaitility.Awaitility.await;

/**
 * Several copies of intake have the limits of one. They run against one broker and one database, and the
 * same senders offer the same load whatever the number of copies.
 */
@Testcontainers(disabledWithoutDocker = true)
class IntakeCopiesTest {

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");
    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx256m")
            .withStartupTimeout(Duration.ofMinutes(2));

    private static final String BATCH = "/api/v1/events/batch";
    private static final int ROOM = 2_000;
    private static final AtomicInteger NAMES = new AtomicInteger();
    private static Admin kafka;

    private final List<ConfigurableApplicationContext> copies = new ArrayList<>();
    private final List<Integer> ports = new CopyOnWriteArrayList<>();
    private String topic;

    @BeforeAll
    static void start() throws SQLException {
        Flyway.configure().dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration").load().migrate();
        sql("CREATE ROLE source_reader LOGIN PASSWORD 'synthetic' IN ROLE auditflow_ingestion");
        kafka = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
    }

    @AfterAll
    static void stop() {
        if (kafka != null) kafka.close();
    }

    @AfterEach
    void stopCopies() {
        copies.forEach(ConfigurableApplicationContext::close);
    }

    /** Nothing is stored here, so what gets in stays in the partition. */
    @Test
    void copiesShareTheRoomInAPartition() throws Exception {
        for (int count = 1; count <= 3; count++) {
            startCopies(count, "--audit.ingestion.backlog.enabled=true");
            List<String> tokens = customers(4);

            AtomicLong accepted = send(tokens, 6, 100, Duration.ofSeconds(4));

            assertThat(accepted.get()).as("accepted by %d copies", count).isEqualTo(ROOM);
            assertThat(end()).as("records behind %d copies", count).isEqualTo(ROOM);
            closeCopies();
        }
    }

    @Test
    void copiesAdmitTheSameLoadWhileItIsStored() throws Exception {
        List<Long> accepted = new ArrayList<>();
        for (int count = 1; count <= 3; count++) {
            startCopies(count, "--audit.ingestion.backlog.enabled=true", "--audit.ingestion.backlog.sample-ms=100");
            List<String> tokens = customers(4);
            AtomicBoolean done = new AtomicBoolean();
            var storage = CompletableFuture.runAsync(() -> store(done));
            var largest = CompletableFuture.supplyAsync(() -> largestBacklog(done));

            accepted.add(send(tokens, 6, 100, Duration.ofSeconds(12)).get());

            done.set(true);
            storage.join();
            assertThat(largest.join()).as("records waiting behind %d copies", count).isBetween(ROOM / 2L, (long) ROOM);
            closeCopies();
        }
        System.out.println("Accepted by one, two and three copies: " + accepted);
        assertThat(accepted.get(1)).isCloseTo(accepted.get(0), within(accepted.get(0) / 10));
        assertThat(accepted.get(2)).isCloseTo(accepted.get(0), within(accepted.get(0) / 10));
    }

    @Test
    void copiesShareTheRateOfACustomer() throws Exception {
        for (int count = 1; count <= 3; count++) {
            startCopies(count, "--audit.ingestion.tenant-rate-limit.burst=1000",
                    "--audit.ingestion.tenant-rate-limit.events-per-second=500");
            List<String> tokens = customers(2);
            long start = System.nanoTime();

            AtomicLong accepted = send(tokens.subList(0, 1), 6, 100, Duration.ofSeconds(6));

            double seconds = (System.nanoTime() - start) / 1e9;
            System.out.printf("%d copies accepted %d in %.2f s%n", count, accepted.get(), seconds);
            assertThat(accepted.get()).as("accepted by %d copies", count)
                    .isBetween((long) (0.9 * (1_000 + 500 * 6)), (long) (1_000 + 500 * seconds));
            for (var copy : copies) {
                assertThat(new HttpSource(port(copy), tokens.get(1)).post(BATCH, batch(tokens.get(1), 100)).statusCode())
                        .as("another customer").isEqualTo(200);
            }
            closeCopies();
        }
    }

    /** 2,000 events a second and then 4,000 for 30 seconds, as docs/SECURITY.md promises for these settings. */
    @Test
    void threeCopiesAdmitTheLargestCustomerWithTheSettingsForIt() throws Exception {
        startCopies(3, "--audit.ingestion.tenant-rate-limit.events-per-second=3000",
                "--audit.ingestion.tenant-rate-limit.burst=60000");
        String token = customers(1).get(0);
        List<Integer> statuses = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Void>> running = new ArrayList<>();
        long start = System.nanoTime();

        for (int n = 0; n < 5 * 4 + 30 * 8; n++) {
            long due = n < 20 ? n * 250L : 5_000 + (n - 20) * 125L;
            pause(Math.max(0, due - since(start).toMillis()));
            running.add(source(n % 3, token).postLater(BATCH, bytes(token, 500)).thenAccept(answer -> statuses.add(answer.statusCode())));
        }
        running.forEach(CompletableFuture::join);

        assertThat(statuses).hasSize(260).containsOnly(200);
        // And no more than that: what is left of the burst, and what comes back meanwhile
        long more = send(List.of(token), 6, 500, Duration.ofSeconds(8)).get();
        long all = 260 * 500 + more;
        assertThat(all).isLessThanOrEqualTo((long) (60_000 + 3_000 * since(start).toMillis() / 1_000.0));
        assertThat(counted("customer_rate")).isPositive();
    }

    /** The room is for whoever waits longest, at whichever copy. */
    @Test
    void copiesKeepOneQueue() throws Exception {
        startCopies(2, "--audit.ingestion.backlog.enabled=true", "--audit.ingestion.backlog.sample-ms=100");
        List<String> tokens = customers(3);
        fill(tokens.get(0));
        HttpSource early = source(0, tokens.get(1));

        var first = early.postLater(BATCH, bytes(tokens.get(1), 500));
        pause(300);
        long asked = System.nanoTime();
        assertRefused(source(1, tokens.get(1)).post(BATCH, batch(tokens.get(1), 1)));
        assertThat(since(asked)).as("a customer has one place, at whichever copy").isLessThan(Duration.ofSeconds(1));
        var second = source(1, tokens.get(2)).postLater(BATCH, bytes(tokens.get(2), 100));
        pause(300);
        stored(499);
        pause(400);
        assertThat(first).as("there is one event too many").isNotDone();
        assertThat(second).as("it leaves the room to the first").isNotDone();
        stored(500);

        assertThat(first.join().statusCode()).isEqualTo(200);
        assertRefused(second.join());
        assertThat(end()).isEqualTo(ROOM + 500);
        stored(1_000);
        await().until(() -> source(1, tokens.get(2)).post(BATCH, batch(tokens.get(2), 100)).statusCode() == 200);
    }

    /** With these settings a copy lets five small batches of a partition wait. One customer sends six at once. */
    @Test
    void parallelBatchesOfACustomerLeaveTheWaitingPlacesToTheOthers() throws Exception {
        startCopies(1, "--audit.ingestion.backlog.enabled=true", "--audit.ingestion.backlog.sample-ms=100",
                "--audit.ingestion.max-in-flight=15", "--server.tomcat.threads.max=30");
        List<String> tokens = customers(2);
        fill(tokens.get(0));

        var answers = arriveTogether(IntStream.range(0, 7)
                .mapToObj(i -> tokens.get(i / 6)).map(token -> new Sent(token, bytes(token, 100))).toList());
        pause(300);
        assertThat(answers.get(6)).as("the other customer waits for room").isNotDone();
        stored(1_000);

        assertThat(answers.get(6).join().statusCode()).isEqualTo(200);
        assertThat(answers.subList(0, 6)).extracting(answer -> answer.join().statusCode())
                .as("one of them waited").containsExactlyInAnyOrder(200, 429, 429, 429, 429, 429);
    }

    /** Only who has to wait needs a place, however long the database takes to answer the others. */
    @Test
    void batchesThatFindRoomTakeNoWaitingPlace() throws Exception {
        startCopies(1, "--audit.ingestion.backlog.enabled=true", "--audit.ingestion.backlog.sample-ms=100",
                "--audit.ingestion.max-in-flight=15", "--server.tomcat.threads.max=30");
        List<String> tokens = customers(7);
        fill(tokens.get(0));
        stored(500);
        pause(500);

        var answers = arriveTogether(tokens.subList(1, 7).stream()
                .map(token -> new Sent(token, bytes(token, token.equals(tokens.get(6)) ? 500 : 1))).toList());
        pause(300);
        assertThat(answers.get(5)).as("there are five events too many").isNotDone();
        stored(1_000);

        assertThat(answers).extracting(answer -> answer.join().statusCode()).containsOnly(200);
    }

    /** The same under load. The partition is always full, and the second customer needs little of what gets free. */
    @Test
    void aCustomerWithManySendersDoesNotDelayAnother() throws Exception {
        startCopies(1, "--audit.ingestion.backlog.enabled=true", "--audit.ingestion.backlog.sample-ms=100");
        List<String> tokens = customers(2);
        fill(tokens.get(0));
        AtomicBoolean done = new AtomicBoolean();
        var storage = CompletableFuture.runAsync(() -> store(done));
        var many = CompletableFuture.supplyAsync(() -> send(tokens.subList(0, 1), 100, 100, Duration.ofSeconds(12)));
        pause(2_000);

        int batches = 0;
        int refused = 0;
        Duration slowest = Duration.ZERO;
        for (long start = System.nanoTime(); since(start).compareTo(Duration.ofSeconds(8)) < 0; batches++) {
            long asked = System.nanoTime();
            byte[] batch = bytes(tokens.get(1), 100);
            while (source(0, tokens.get(1)).postLater(BATCH, batch).join().statusCode() != 200) {
                refused++;
                pause(1_000);
            }
            if (since(asked).compareTo(slowest) > 0) slowest = since(asked);
        }

        long others = many.join().get();
        done.set(true);
        storage.join();
        System.out.printf("Beside 100 senders with %d events: %d batches, %d refusals, slowest %s%n", others, batches, refused, slowest);
        assertThat(refused).isZero();
        assertThat(slowest).isLessThan(Duration.ofSeconds(2));
    }

    @Test
    void aSourceCannotTellWhichLimitItMetButTheOperatorCan() throws Exception {
        startCopies(1, "--audit.ingestion.backlog.enabled=true");
        List<String> tokens = customers(2);
        fill(tokens.get(0));
        // A new copy refuses until its first reading, and the filling tries again meanwhile
        double beforeTheFirstReading = counted("no_measurement");

        // As if it had just spent everything, and for longer than this test takes
        sql("UPDATE intake_rates SET events_left = 0, measured_at = clock_timestamp() + interval '1 minute' WHERE customer_id = '"
                + customerOf.get(tokens.get(0)) + "'");
        HttpResponse<String> overItsRate = source(0, tokens.get(0)).post(BATCH, batch(tokens.get(0), 500));
        HttpResponse<String> noRoom = source(0, tokens.get(1)).post(BATCH, batch(tokens.get(1), 500));

        assertRefused(overItsRate);
        assertRefused(noRoom);
        assertThat(noRoom.body()).isEqualTo(overItsRate.body());
        assertThat(noRoom.headers().map().keySet()).isEqualTo(overItsRate.headers().map().keySet());
        assertThat(noRoom.headers().firstValue("Retry-After")).isEqualTo(overItsRate.headers().firstValue("Retry-After"));
        assertThat(counted("customer_rate")).isEqualTo(500);
        assertThat(counted("partition_room")).isEqualTo(500);
        assertThat(counted("no_measurement")).isEqualTo(beforeTheFirstReading);
        assertThat(counted("no_coordination")).isZero();
    }

    @Test
    void withoutTheSharedCountNothingIsAccepted() throws Exception {
        startCopies(2);
        String token = customers(1).get(0);
        String claims = " EXECUTE ON FUNCTION claim_intake(uuid, text, integer, double precision, double precision,"
                + " integer, bigint, timestamptz, boolean) ";
        sql("REVOKE" + claims + "FROM auditflow_ingestion");
        try {
            for (int i = 0; i < 2; i++) {
                HttpResponse<String> answer = source(i, token).post(BATCH, batch(token, 10));
                assertThat(answer.statusCode()).isEqualTo(503);
                assertThat(answer.headers().firstValue("Retry-After")).contains("5");
                assertThat(answer.body()).isEqualTo(
                        "{\"error\":\"unavailable\",\"message\":\"the events could not be stored; send the request again\"}");
            }
            assertThat(end()).isZero();
            assertThat(counted("no_coordination")).isEqualTo(10);
        } finally {
            sql("GRANT" + claims + "TO auditflow_ingestion");
        }
        assertThat(source(0, token).post(BATCH, batch(token, 10)).statusCode()).isEqualTo(200);
    }

    @Test
    void aSharedCountThatHangsRefusesInsteadOfWaiting() throws Exception {
        startCopies(2, "--audit.ingestion.backlog.enabled=true");
        String token = customers(1).get(0);
        try (var other = DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             var stmt = other.createStatement()) {
            stmt.execute("SELECT pg_advisory_lock('intake_claims'::regclass::oid::integer, 0)");
            for (int i = 0; i < 2; i++) {
                long asked = System.nanoTime();
                assertThat(source(i, token).post(BATCH, batch(token, 10)).statusCode()).isEqualTo(503);
                assertThat(since(asked)).isLessThan(Duration.ofSeconds(3));
            }
            assertThat(end()).isZero();
            assertThat(counted("no_coordination")).isEqualTo(10);
        }
        assertThat(source(0, token).post(BATCH, batch(token, 10)).statusCode()).isEqualTo(200);
    }

    @Test
    void noRuntimeLoginReadsOrChangesWhatIsCounted() throws SQLException {
        try (var reader = DriverManager.getConnection(POSTGRES.getJdbcUrl(), "source_reader", "synthetic");
             var stmt = reader.createStatement()) {
            for (String table : List.of("intake_rates", "intake_claims", "intake_waiting")) {
                for (String statement : List.of("SELECT * FROM " + table, "DELETE FROM " + table)) {
                    assertThatExceptionOfType(SQLException.class).isThrownBy(() -> stmt.execute(statement))
                            .satisfies(e -> assertThat(e.getSQLState()).isEqualTo("42501"));
                }
            }
        }
    }

    /** What it was sending may still arrive, and then it takes the room it had claimed. */
    @Test
    void aCopyThatIsKilledWhileItSendsGivesItsRoomBack() throws Exception {
        startCopies(2, "--audit.ingestion.backlog.enabled=true", "--audit.ingestion.backlog.sample-ms=100");
        List<String> tokens = customers(4);
        try (Killable third = new Killable(arguments("--audit.ingestion.backlog.enabled=true",
                "--audit.ingestion.backlog.sample-ms=100"))) {
            KAFKA.getDockerClient().pauseContainerCmd(KAFKA.getContainerId()).exec();
            try {
                for (String token : tokens.subList(0, 3)) {
                    new HttpSource(third.port, token).postLater(BATCH, bytes(token, 500));
                }
                await().until(() -> text("SELECT coalesce(sum(events), 0) FROM intake_claims WHERE finished_at = 'infinity'")
                        .equals("1500"));
                third.kill();
            } finally {
                KAFKA.getDockerClient().unpauseContainerCmd(KAFKA.getContainerId()).exec();
            }
            long killed = System.nanoTime();
            List<Duration> admitted = new CopyOnWriteArrayList<>();

            long accepted = send(tokens, 2, 100, Duration.ofSeconds(8), () -> admitted.add(since(killed))).get();

            long arrived = end() - accepted;
            Duration last = admitted.get(admitted.size() - 1);
            System.out.printf("Of 1500 events of the killed copy %d arrived. Others got in from %s to %s after it.%n",
                    arrived, admitted.get(0), last);
            assertThat(arrived).isIn(0L, 500L, 1_000L, 1_500L);
            assertThat(end()).as("not more than the room, and all of it").isEqualTo(ROOM);
            assertThat(admitted.get(0)).as("the rest of the room stays open").isLessThan(Duration.ofSeconds(2));
            assertThat(last).isLessThan(Duration.ofSeconds(5));
        }
    }

    @Test
    void aCopyThatIsKilledWhileARequestWaitsDoesNotHoldUpTheOthers() throws Exception {
        startCopies(1, "--audit.ingestion.backlog.enabled=true", "--audit.ingestion.backlog.sample-ms=100");
        List<String> tokens = customers(3);
        fill(tokens.get(0));
        try (Killable second = new Killable(arguments("--audit.ingestion.backlog.enabled=true",
                "--audit.ingestion.backlog.sample-ms=100"))) {
            new HttpSource(second.port, tokens.get(1)).postLater(BATCH, bytes(tokens.get(1), 500));
            await().until(() -> text("SELECT count(*) FROM intake_waiting").equals("1"));
            second.kill();
            stored(500);

            assertThat(source(0, tokens.get(2)).post(BATCH, batch(tokens.get(2), 500)).statusCode())
                    .as("room for one of them, and the first is gone").isEqualTo(200);
        }
    }

    @Test
    void copiesThatStartStopAndDieUnderLoadKeepTheLimit() throws Exception {
        String[] settings = {"--audit.ingestion.backlog.enabled=true", "--audit.ingestion.backlog.sample-ms=100"};
        startCopies(1, settings);
        List<String> tokens = customers(4);
        AtomicBoolean done = new AtomicBoolean();
        var storage = CompletableFuture.runAsync(() -> store(done));
        var largest = CompletableFuture.supplyAsync(() -> largestBacklog(done));
        List<Duration> admitted = new CopyOnWriteArrayList<>();
        long start = System.nanoTime();
        var load = CompletableFuture.supplyAsync(() -> send(tokens, 6, 100, Duration.ofSeconds(40),
                () -> admitted.add(since(start))));

        List<String> changes = new ArrayList<>();
        try (Killable second = new Killable(arguments(settings))) {
            ports.add(second.port);
            changes.add("one more at " + since(start));
            pause(5_000);
            second.kill();
            changes.add("killed at " + since(start));
            pause(4_000);
            ports.remove((Integer) second.port);
        }
        var third = copy(settings);
        copies.add(third);
        ports.add(port(third));
        changes.add("one more at " + since(start));
        pause(4_000);
        third.close();
        changes.add("stopped at " + since(start));

        long accepted = load.join().get();
        done.set(true);
        storage.join();
        Duration longest = Duration.ZERO;
        for (int i = 1; i < admitted.size(); i++) {
            Duration gap = admitted.get(i).minus(admitted.get(i - 1));
            if (gap.compareTo(longest) > 0) longest = gap;
        }
        System.out.printf("Accepted %d, longest time without: %s, largest backlog %d. %s%n", accepted, longest, largest.join(), changes);
        assertThat(largest.join()).isBetween(ROOM / 2L, (long) ROOM);
        assertThat(longest).isLessThan(Duration.ofSeconds(4));
    }

    // ---- the load ----

    private final Map<String, String> customerOf = new ConcurrentHashMap<>();
    private final AtomicLong eventIds = new AtomicLong();

    private record Sent(String token, byte[] batch) {
    }

    /** Nobody is told whether there is room before all of them have asked, in this order. */
    private List<CompletableFuture<HttpResponse<String>>> arriveTogether(List<Sent> batches) throws Exception {
        List<CompletableFuture<HttpResponse<String>>> answers = new ArrayList<>();
        try (var other = owner(); var stmt = other.createStatement()) {
            stmt.execute("SELECT pg_advisory_lock('intake_claims'::regclass::oid::integer, 0)");
            for (Sent sent : batches) {
                answers.add(source(0, sent.token()).postLater(BATCH, sent.batch()));
                await().pollInterval(Duration.ofMillis(10)).pollInSameThread().until(() -> {
                    try (var asking = stmt.executeQuery("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")) {
                        return asking.next() && asking.getInt(1) == answers.size();
                    }
                });
            }
        }
        return answers;
    }

    /** So many senders for each customer. Each goes to the next copy with every attempt and never waits long. */
    private AtomicLong send(List<String> tokens, int senders, int size, Duration time) {
        return send(tokens, senders, size, time, () -> { });
    }

    private AtomicLong send(List<String> tokens, int senders, int size, Duration time, Runnable admitted) {
        long end = System.nanoTime() + time.toNanos();
        AtomicLong accepted = new AtomicLong();
        List<CompletableFuture<Void>> running = new ArrayList<>();
        for (String token : tokens) {
            for (int i = 0; i < senders; i++) {
                int first = i;
                Thread sender = new Thread(() -> {
                    for (int n = first; System.nanoTime() - end < 0; n++) {
                        int status;
                        try {
                            status = new HttpSource(ports.get(n % ports.size()), token).post(BATCH, batch(token, size)).statusCode();
                        } catch (CompletionException | IndexOutOfBoundsException gone) {
                            status = 429;
                        }
                        if (status == 200) {
                            accepted.addAndGet(size);
                            admitted.run();
                        } else {
                            // A copy that stops says 503 for what it was still doing
                            assertThat(status).isIn(429, 503);
                            pause(20);
                        }
                    }
                });
                CompletableFuture<Void> over = new CompletableFuture<>();
                running.add(over);
                sender.setUncaughtExceptionHandler((thread, failure) -> over.completeExceptionally(failure));
                sender.start();
                CompletableFuture.runAsync(() -> {
                    try {
                        sender.join();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    over.complete(null);
                }, task -> new Thread(task).start());
            }
        }
        running.forEach(CompletableFuture::join);
        return accepted;
    }

    private byte[] bytes(String token, int size) {
        return batch(token, size).getBytes(StandardCharsets.UTF_8);
    }

    private HttpSource source(int copy, String token) {
        return new HttpSource(ports.get(copy), token);
    }

    /** Nothing is stored yet, so afterwards the partition is full for everybody. */
    private void fill(String token) throws Exception {
        for (int i = 0; i < ROOM / 500; i++) {
            await().until(() -> source(0, token).post(BATCH, batch(token, 500)).statusCode() == 200);
        }
        assertThat(end()).isEqualTo(ROOM);
        pause(500);
    }

    /** As if enrichment had stored everything before this position. */
    private void stored(long next) throws Exception {
        kafka.alterConsumerGroupOffsets("enrichment-service",
                Map.of(new TopicPartition(topic, 0), new OffsetAndMetadata(next))).all().get();
    }

    private static void assertRefused(HttpResponse<String> answer) {
        assertThat(answer.statusCode()).isEqualTo(429);
        assertThat(answer.headers().firstValue("Retry-After")).contains("1");
        assertThat(answer.body()).isEqualTo("{\"error\":\"rate_limited\",\"message\":\"too many events; try again in 1 s\"}");
    }

    private double counted(String limit) {
        return copies.get(0).getBean(MeterRegistry.class).get("auditflow.ingestion.refused").tag("limit", limit).counter().count();
    }

    private static Duration since(long start) {
        return Duration.ofNanos(System.nanoTime() - start);
    }

    private String batch(String token, int size) {
        return json(IntStream.range(0, size)
                .mapToObj(i -> event("e-" + eventIds.incrementAndGet(), customerOf.get(token))).toList());
    }

    /**
     * As if enrichment stored 2,000 records a second, however they arrive. It cannot make up for a time in
     * which nothing waited, so room that the copies leave empty costs them what they accept.
     */
    private void store(AtomicBoolean done) {
        long next = 0;
        long before = System.nanoTime();
        try {
            while (!done.get()) {
                pause(100);
                long waiting = end();
                long now = System.nanoTime();
                next = Math.min(waiting, next + (now - before) * 2_000 / 1_000_000_000);
                before = now;
                stored(next);
            }
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** The end first. What is stored between the two readings makes the backlog look smaller, never larger. */
    private long largestBacklog(AtomicBoolean done) {
        long largest = 0;
        try {
            while (!done.get()) {
                long end = end();
                var committed = kafka.listConsumerGroupOffsets("enrichment-service").partitionsToOffsetAndMetadata().get()
                        .get(new TopicPartition(topic, 0));
                largest = Math.max(largest, end - (committed == null ? 0 : committed.offset()));
                pause(20);
            }
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return largest;
    }

    private long end() throws Exception {
        var partition = new TopicPartition(topic, 0);
        return kafka.listOffsets(Map.of(partition, OffsetSpec.latest())).all().get().get(partition).offset();
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ---- the copies ----

    /** A copy in a process of its own, because only such a one can end without closing anything. */
    private static final class Killable implements AutoCloseable {
        private final Process process;
        private final int port;

        Killable(String[] arguments) throws Exception {
            List<String> command = new ArrayList<>(List.of(System.getProperty("java.home") + "/bin/java", "-Xmx256m", "-cp",
                    System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                    IngestionServiceApplication.class.getName()));
            command.addAll(List.of(arguments));
            process = new ProcessBuilder(command).redirectErrorStream(true).start();
            CompletableFuture<Integer> started = new CompletableFuture<>();
            Thread reader = new Thread(() -> {
                Pattern line = Pattern.compile("Tomcat started on port (\\d+)");
                try (var output = process.inputReader()) {
                    for (String text; (text = output.readLine()) != null; ) {
                        Matcher found = line.matcher(text);
                        if (found.find()) started.complete(Integer.valueOf(found.group(1)));
                    }
                } catch (IOException e) {
                    // killed
                }
                started.completeExceptionally(new IllegalStateException("It did not start"));
            });
            reader.setDaemon(true);
            reader.start();
            port = started.get(60, TimeUnit.SECONDS);
            await().until(() -> new HttpSource(port, null).get("/actuator/health/readiness").statusCode() == 200);
        }

        void kill() throws InterruptedException {
            process.destroyForcibly().waitFor();
        }

        @Override
        public void close() {
            process.destroyForcibly();
        }
    }

    private void startCopies(int count, String... settings) {
        topic = "copies-" + NAMES.incrementAndGet();
        for (int i = 0; i < count; i++) {
            copies.add(copy(settings));
            ports.add(port(copies.get(i)));
        }
    }

    private ConfigurableApplicationContext copy(String... settings) {
        var app = SpringApplication.run(IngestionServiceApplication.class, arguments(settings));
        await().until(() -> new HttpSource(port(app), null).get("/actuator/health/readiness").statusCode() == 200);
        return app;
    }

    private String[] arguments(String... settings) {
        return Stream.concat(Stream.of(
                "--server.port=0", "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                "--spring.datasource.username=source_reader", "--spring.datasource.password=synthetic",
                "--audit.ingestion.topic=" + topic, "--audit.ingestion.topic-partitions=1",
                "--audit.ingestion.backlog.max-per-partition=" + ROOM,
                // every source here is one address
                "--audit.ingestion.rate-limit.enabled=false"), Stream.of(settings)).toArray(String[]::new);
    }

    private void closeCopies() {
        copies.forEach(ConfigurableApplicationContext::close);
        copies.clear();
        ports.clear();
    }

    private static int port(ConfigurableApplicationContext app) {
        return ((WebServerApplicationContext) app).getWebServer().getPort();
    }

    /** New ones each time, with all of their rate left. */
    private List<String> customers(int count) throws SQLException {
        List<String> tokens = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String customer = "copies-" + NAMES.incrementAndGet();
            sql("INSERT INTO ingestion_sources(source_id, customer_id, kind, approval_ref) VALUES ('" + customer + "', '"
                    + customer + "', 'api', 'T')");
            String token = text("SELECT token FROM issue_ingestion_credential('" + customer + "', 0)");
            customerOf.put(token, customer);
            tokens.add(token);
        }
        return tokens;
    }

    private static Connection owner() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static void sql(String statement) throws SQLException {
        try (var owner = owner(); var stmt = owner.createStatement()) {
            stmt.execute(statement);
        }
    }

    private static String text(String query) throws SQLException {
        try (var owner = owner(); var stmt = owner.createStatement(); var rows = stmt.executeQuery(query)) {
            assertThat(rows.next()).isTrue();
            return rows.getString(1);
        }
    }
}

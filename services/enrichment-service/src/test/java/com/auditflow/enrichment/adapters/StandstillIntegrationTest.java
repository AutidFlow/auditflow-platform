package com.auditflow.enrichment.adapters;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.schema.RuntimeGuard;
import com.auditflow.common.schema.StalledSessions;
import com.auditflow.enrichment.TestDatabase;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.net.SocketFactory;
import javax.sql.DataSource;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** A writer that stands still after any byte of what it sends to the database. Then another one gets the same events. */
@Testcontainers(disabledWithoutDocker = true)
class StandstillIntegrationTest {

    private static final int STOPS = 12;

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    /** The driver makes these by name. Their connections stop sending after the bytes of the thread that opened them. */
    public static final class StoppingSockets extends SocketFactory {
        private static final ThreadLocal<AtomicLong> LEFT = new ThreadLocal<>();
        private static final CountDownLatch OVER = new CountDownLatch(1);

        @Override
        public Socket createSocket() {
            AtomicLong left = LEFT.get();
            return new Socket() {
                @Override
                public OutputStream getOutputStream() throws IOException {
                    return new FilterOutputStream(super.getOutputStream()) {
                        @Override
                        public void write(byte[] bytes, int from, int length) throws IOException {
                            int now = (int) Math.min(length, Math.max(0, left.getAndAdd(-length)));
                            out.write(bytes, from, now);
                            if (now < length) {
                                try {
                                    OVER.await();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                                throw new IOException("It stood still");
                            }
                        }
                    };
                }
            };
        }

        @Override
        public Socket createSocket(String host, int port) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Socket createSocket(String host, int port, InetAddress local, int localPort) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Socket createSocket(InetAddress host, int port) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Socket createSocket(InetAddress host, int port, InetAddress local, int localPort) {
            throw new UnsupportedOperationException();
        }
    }

    @Test
    void aWriterThatStopsAnywhereInItsTransactionLetsAnotherOneStoreTheSameEvents() throws Exception {
        JdbcTemplate owner = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
        AtomicLong left = new AtomicLong(Long.MAX_VALUE);
        StoppingSockets.LEFT.set(left);
        long size;
        try (var pool = pool()) {
            JdbcTemplate jdbc = new JdbcTemplate(pool);
            jdbc.execute("SELECT 1");
            long before = left.get();
            writer(pool).write(events("whole"));
            size = before - left.get();
        }
        assertThat(size).as("more than one packet for each stop").isGreaterThan(STOPS * 10_000);

        DataSource others = TestDatabase.writer(POSTGRES);
        var threads = Executors.newFixedThreadPool(2 * STOPS);
        try (var ignored = new StalledSessions(new JdbcTemplate(others))) {
            List<CompletableFuture<Duration>> all = IntStream.range(0, STOPS).mapToObj(stop -> CompletableFuture.supplyAsync(() -> {
                String run = "stop-" + stop;
                AtomicLong mine = new AtomicLong(Long.MAX_VALUE);
                CompletableFuture.runAsync(() -> {
                    StoppingSockets.LEFT.set(mine);
                    try (var pool = pool()) {
                        new JdbcTemplate(pool).execute("SELECT 1");
                        mine.set(size * (stop + 1) / (STOPS + 1));
                        writer(pool).write(events(run));
                    }
                }, threads);
                while (mine.get() > 0) {
                    Thread.onSpinWait();
                }
                Instant stopped = Instant.now();
                writer(others).write(events(run));
                return Duration.between(stopped, Instant.now());
            }, threads)).toList();
            for (int stop = 0; stop < STOPS; stop++) {
                Duration waited = all.get(stop).get(60, TimeUnit.SECONDS);
                System.out.println("Stop " + stop + " held the other writer for " + waited.toMillis() + " ms");
                assertThat(waited).isLessThan(Duration.ofSeconds(20));
            }
        } finally {
            StoppingSockets.OVER.countDown();
            threads.shutdownNow();
        }
        assertThat(owner.queryForObject("SELECT count(*) FROM audit_events", Integer.class)).isEqualTo((STOPS + 1) * 400);
        assertThat(owner.queryForObject("SELECT sum(cardinality(event_ids)) FROM event_publications", Integer.class)).isEqualTo((STOPS + 1) * 400);
    }

    private static AuroraWriterAdapter writer(DataSource pool) {
        return new AuroraWriterAdapter(new JdbcTemplate(pool), new SimpleMeterRegistry());
    }

    /** As the service has it, with one connection. */
    private static HikariDataSource pool() {
        HikariDataSource pool = new HikariDataSource();
        pool.setJdbcUrl(POSTGRES.getJdbcUrl());
        pool.setUsername("writer");
        pool.setPassword("local-fixture");
        pool.setMaximumPoolSize(1);
        pool.addDataSourceProperty("socketFactory", StoppingSockets.class.getName());
        new RuntimeGuard(RuntimeGuard.Workload.ENRICHMENT, new MockEnvironment(),
                new StaticListableBeanFactory().getBeanProvider(DataSource.class)).postProcessBeforeInitialization(pool, "pool");
        return pool;
    }

    /** Of four customers, so that there are several publications. */
    private static List<AuditEvent> events(String run) {
        return Stream.of("a", "b", "c", "d").flatMap(customer -> IntStream.range(0, 100).mapToObj(i -> AuditEvent.builder()
                .eventId(run + "-" + i).customerId(run + "-" + customer).type(EventType.DATABASE_QUERY)
                .timestamp(Instant.parse("2026-09-01T12:00:00Z")).action("SELECT").resource("x".repeat(400)).build())).toList();
    }
}

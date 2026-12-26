package com.auditflow.enrichment.adapters;

import com.auditflow.common.enums.EventType;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.enrichment.S3Container;
import com.auditflow.enrichment.TestDatabase;
import com.auditflow.enrichment.adapters.EvidenceBatch.EvidenceObject;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.DelegatingS3Client;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.S3Request;

import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers(disabledWithoutDocker = true)
@Timeout(60)
class S3WriterAdapterIntegrationTest {

    @Container
    static final S3Container CONTAINER = new S3Container();

    @Container
    static final PostgreSQLContainer POSTGRES = TestDatabase.container();

    private static S3Client s3;
    private static JdbcTemplate owner;
    private final JdbcTemplate writer = new JdbcTemplate(TestDatabase.writer(POSTGRES));

    private final String bucket = "evidence-" + UUID.randomUUID();
    private final List<AuditEvent> events =
            List.of(event("1", "acme"), event("2", "globex"), event("3", "acme"));

    @BeforeAll
    static void connect() {
        owner = new JdbcTemplate(TestDatabase.migrated(POSTGRES));
        s3 = new S3ClientConfig().s3Client(CONTAINER.endpoint(), "us-east-1");
    }

    @BeforeEach
    void createBucket() {
        s3.createBucket(request -> request.bucket(bucket));
    }

    @Test
    void storesTheEvidenceByteForByteWithItsTypeAndChecksum() {
        adapter(s3).write(events);

        List<EvidenceObject> expected = EvidenceBatch.of(events).objects();
        assertThat(stored()).extracting(S3Object::key)
                .containsExactlyInAnyOrderElementsOf(expected.stream().map(EvidenceObject::key).toList());
        for (EvidenceObject object : expected) {
            assertThat(content(object.key())).isEqualTo(object.content());
            HeadObjectResponse head = s3.headObject(request -> request
                    .bucket(bucket).key(object.key()).checksumMode(ChecksumMode.ENABLED));
            assertThat(head.contentType()).isEqualTo("application/x-ndjson");
            assertThat(head.checksumSHA256())
                    .isEqualTo(Base64.getEncoder().encodeToString(HexFormat.of().parseHex(object.sha256())));
        }
    }

    @Test
    void storingTheSameEventsAgainSucceedsAndLeavesWhatIsThere() {
        adapter(s3).write(events);
        List<S3Object> before = stored();

        adapter(s3).write(events);

        assertThat(stored()).isEqualTo(before);
    }

    @Test
    void anObjectThatIsThereIsNeverReplacedOrTrustedWithoutProof() {
        String key = EvidenceBatch.of(events).objects().get(0).key();
        s3.putObject(request -> request.bucket(bucket).key(key), RequestBody.fromString("was here first"));

        assertThatThrownBy(() -> adapter(s3).write(events)).isInstanceOf(IllegalStateException.class);

        assertThat(new String(content(key))).isEqualTo("was here first");
        // The sibling upload succeeded. Splitting this batch must still be safe.
        adapter(s3).write(List.of(events.get(1)));
    }

    @Test
    void aLostReceiptBlocksAutomaticRecoveryEvenForMatchingBytes() {
        var batch = List.of(events.get(0));
        var object = EvidenceBatch.of(batch).objects().get(0);
        owner.execute("""
                ALTER TABLE evidence_uploads ADD CONSTRAINT lost_receipt CHECK (bucket <> '%s') NOT VALID
                """.formatted(bucket));
        try {
            assertThatThrownBy(() -> adapter(s3).write(batch)).isInstanceOf(IllegalStateException.class);
        } finally {
            owner.execute("ALTER TABLE evidence_uploads DROP CONSTRAINT lost_receipt");
        }
        assertThat(content(object.key())).isEqualTo(object.content());
        assertThatThrownBy(() -> adapter(s3).write(batch)).hasRootCauseMessage(
                "Existing evidence lacks a confirmed upload. Reconciliation required.");
        assertThat(owner.queryForList("SELECT FROM evidence_uploads WHERE bucket = ?", bucket)).isEmpty();
    }

    @Test
    void aConcurrentDuplicateWaitsForTheWinningUploadsReceipt() throws Exception {
        var batch = List.of(events.get(0));
        CountDownLatch stored = new CountDownLatch(1);
        CountDownLatch duplicate = new CountDownLatch(1);
        var slow = new DelegatingS3Client(s3) {
            @Override
            public PutObjectResponse putObject(PutObjectRequest request, RequestBody body) {
                var response = super.putObject(request, body);
                stored.countDown();
                try {
                    assertThat(duplicate.await(10, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
                return response;
            }
        };
        var first = CompletableFuture.runAsync(() -> adapter(slow).write(batch));
        assertThat(stored.await(10, TimeUnit.SECONDS)).isTrue();
        adapter(new DelegatingS3Client(s3) {
            @Override
            public PutObjectResponse putObject(PutObjectRequest request, RequestBody body) {
                try {
                    return super.putObject(request, body);
                } finally {
                    duplicate.countDown();
                }
            }
        }).write(batch);
        first.join();
        assertThat(owner.queryForList("SELECT FROM evidence_uploads WHERE bucket = ?", bucket)).hasSize(1);
    }

    @Test
    void contentThatIsDamagedOnTheWayIsRefused() {
        S3Client badWire = new DelegatingS3Client(s3) {
            @Override
            public PutObjectResponse putObject(PutObjectRequest request, RequestBody body) {
                return super.putObject(request, RequestBody.fromString("something else"));
            }
        };

        assertThatThrownBy(() -> adapter(badWire).write(events)).isInstanceOf(IllegalStateException.class);
        assertThat(stored()).isEmpty();
    }

    @Test
    void needsNoOtherPermissionThanToPut() {
        List<S3Request> requests = new CopyOnWriteArrayList<>();
        S3Client recording = new DelegatingS3Client(s3) {
            @Override
            protected <T extends S3Request, R> R invokeOperation(T request, Function<T, R> operation) {
                requests.add(request);
                return operation.apply(request);
            }
        };

        adapter(recording).write(events);
        adapter(recording).write(events);

        assertThat(requests).hasSize(4).hasOnlyElementsOfType(PutObjectRequest.class);
    }

    @Test
    void oneObjectThatCannotBeStoredFailsTheBatch() {
        S3WriterAdapter elsewhere = new S3WriterAdapter(s3, writer, "no-such-bucket", 4, Duration.ofSeconds(20));

        assertThatThrownBy(() -> elsewhere.write(events)).hasRootCauseInstanceOf(NoSuchBucketException.class);
    }

    @Test
    void anS3ThatDoesNotAnswerHoldsTheConsumerNoLongerThanTheTimeout() throws Exception {
        try (ServerSocket silent = new ServerSocket(0)) {
            S3Client hanging = new S3ClientConfig().s3Client("http://localhost:" + silent.getLocalPort(), "us-east-1");
            S3WriterAdapter adapter = new S3WriterAdapter(hanging, writer, bucket, 4, Duration.ofMillis(300));

            long start = System.nanoTime();
            assertThatThrownBy(() -> adapter.write(events)).hasMessageContaining("PT0.3S");
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        }
    }

    @Test
    void writesAsManyObjectsAtOnceAsItMayAndNoMore() {
        List<AuditEvent> twelveCustomers = IntStream.range(0, 12).mapToObj(i -> event("1", "customer-" + i)).toList();
        CyclicBarrier fourAtOnce = new CyclicBarrier(4);
        AtomicInteger busy = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        S3Client counting = new DelegatingS3Client(s3) {
            @Override
            public PutObjectResponse putObject(PutObjectRequest request, RequestBody body) {
                most.accumulateAndGet(busy.incrementAndGet(), Math::max);
                try {
                    // passes only when four are here together
                    fourAtOnce.await(20, TimeUnit.SECONDS);
                    return super.putObject(request, body);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                } finally {
                    busy.decrementAndGet();
                }
            }
        };

        new S3WriterAdapter(counting, writer, bucket, 4, Duration.ofSeconds(30)).write(twelveCustomers);

        assertThat(stored()).hasSize(12);
        assertThat(most).hasValue(4);
    }

    private S3WriterAdapter adapter(S3Client client) {
        return new S3WriterAdapter(client, writer, bucket, 4, Duration.ofSeconds(20));
    }

    private List<S3Object> stored() {
        return s3.listObjectsV2(request -> request.bucket(bucket)).contents();
    }

    private byte[] content(String key) {
        return s3.getObjectAsBytes(request -> request.bucket(bucket).key(key)).asByteArray();
    }

    private static AuditEvent event(String eventId, String customerId) {
        return AuditEvent.builder().eventId(eventId).customerId(customerId)
                .timestamp(Instant.parse("2026-09-01T10:00:00Z")).type(EventType.DATA_EXPORT)
                .rawLog("the line as the source wrote it").build();
    }
}

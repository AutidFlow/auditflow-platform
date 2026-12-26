package com.auditflow.enrichment.adapters;

import com.auditflow.enrichment.adapters.EvidenceBatch.EvidenceObject;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.annotation.Order;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.time.Duration;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Writes the evidence: see {@link EvidenceBatch} for what the objects are.
 *
 * <p>In AWS the bucket is versioned and locks every object the moment it is
 * created, and the task may only put. So this never asks whether an object
 * exists and could not remove one it got wrong. Each write carries what S3
 * needs to refuse a mistake instead: the content's SHA-256, which S3
 * recomputes, and a condition that the key is still free.
 */
@Component
// First: whatever fails after this, the evidence exists.
@Order(10)
public class S3WriterAdapter implements EvidenceSink {

    private static final int PRECONDITION_FAILED = 412;

    private final S3Client s3;
    private final JdbcTemplate jdbc;
    private final String bucket;
    private final Duration timeout;
    private final ExecutorService writers;

    public S3WriterAdapter(S3Client s3Client, JdbcTemplate jdbc,
                           @Value("${audit.storage.s3.bucket}") String bucket,
                           @Value("${audit.storage.s3.parallel-writes:16}") int parallelWrites,
                           @Value("${audit.storage.s3.write-timeout:30s}") Duration timeout) {
        this.s3 = s3Client;
        this.jdbc = jdbc;
        this.bucket = bucket;
        this.timeout = timeout;
        this.writers = Executors.newFixedThreadPool(parallelWrites, new CustomizableThreadFactory("evidence-"));
    }

    @Override
    public void writeEvidence(EvidenceBatch evidence) {
        List<Callable<Void>> puts = evidence.objects().stream().map(this::put).toList();
        try {
            // One deadline for all of them. An S3 that accepts connections and
            // then says nothing must not hold the consumer until Kafka takes
            // its partitions away.
            for (Future<Void> put : writers.invokeAll(puts, timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                put.get();
            }
        } catch (CancellationException e) {
            throw new IllegalStateException("evidence not stored within " + timeout, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("evidence not stored", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while storing evidence", e);
        }
    }

    private Callable<Void> put(EvidenceObject object) {
        return () -> {
            try {
                s3.putObject(PutObjectRequest.builder()
                                .bucket(bucket)
                                .key(object.key())
                                .contentType("application/x-ndjson")
                                // A bucket with Object Lock refuses a put without a
                                // checksum. The value alone, as the SDK's documentation
                                // has it: with checksumAlgorithm() too, the request
                                // announces a trailer that never comes, and S3Mock then
                                // checks nothing.
                                .checksumSHA256(base64(object.sha256()))
                                .ifNoneMatch("*")
                                .build(),
                        RequestBody.fromBytes(object.content()));
            } catch (S3Exception e) {
                if (e.statusCode() != PRECONDITION_FAILED) {
                    throw e;
                }
                requireReceipt(object);
                return null;
            }
            // This worker thread commits each upload independently. A sibling
            // PUT or the later canonical transaction may fail or be interrupted.
            jdbc.update("""
                    INSERT INTO evidence_uploads (bucket, evidence_key, object_sha256) VALUES (?, ?, ?)
                    """, bucket, object.key(), object.sha256());
            return null;
        };
    }

    private void requireReceipt(EvidenceObject object) throws InterruptedException {
        // A concurrent PUT may have won but not committed its receipt yet.
        // A key alone never proves the contents. Stay inside the batch deadline.
        for (int attempt = 0; attempt < 5; attempt++) {
            if (attempt > 0) {
                Thread.sleep(25L << (attempt - 1));
            }
            if (Boolean.TRUE.equals(jdbc.queryForObject("SELECT evidence_upload_confirmed(?, ?, ?)",
                    Boolean.class, bucket, object.key(), object.sha256()))) {
                return;
            }
        }
        throw new IllegalStateException("Existing evidence lacks a confirmed upload. Reconciliation required.");
    }

    private static String base64(String hex) {
        return Base64.getEncoder().encodeToString(HexFormat.of().parseHex(hex));
    }

    @PreDestroy
    void stop() {
        writers.shutdown();
    }

    @Override
    public String sinkName() {
        return "s3";
    }
}

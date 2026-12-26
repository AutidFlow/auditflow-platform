package com.auditflow.enrichment;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * An S3 for tests. Not every imitation will do: evidence relies on S3
 * refusing to replace an object ({@code If-None-Match}) and to store
 * anything but what the checksum says. This one does both, and so does the
 * LocalStack in docker-compose.yml, which is several times its size.
 */
public final class S3Container extends GenericContainer<S3Container> {

    private static final int HTTP = 9090;

    public S3Container() {
        super("adobe/s3mock:5.2.3");
        withExposedPorts(HTTP);
        waitingFor(Wait.forHttp("/favicon.ico").forPort(HTTP));
    }

    public String endpoint() {
        return "http://" + getHost() + ":" + getMappedPort(HTTP);
    }
}

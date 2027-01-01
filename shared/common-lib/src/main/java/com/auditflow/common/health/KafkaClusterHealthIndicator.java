package com.auditflow.common.health;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.common.Node;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Can this service reach its Kafka cluster right now?
 *
 * <p>One {@code describeCluster} round trip, bounded by {@code timeout}. UP
 * when the broker answers with at least one node, DOWN otherwise. This is a
 * <em>readiness</em> question - "should traffic/work be sent here?" - and
 * it must never be wired into liveness: a broker outage would then mark
 * every task dead at once and ECS would replace them all into the same
 * outage (see the gateway's application.yml for the same argument about
 * Aurora).
 *
 * <p>Built from the same client properties the service's own producers and
 * consumers use, so under the {@code aws} profile it authenticates to MSK
 * with IAM exactly as they do - a probe that could reach a broker they
 * cannot would be lying.
 */
public final class KafkaClusterHealthIndicator implements HealthIndicator, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaClusterHealthIndicator.class);

    /** The one Kafka call the indicator makes, behind a seam so it can be tested without a broker. */
    public interface ClusterProbe extends AutoCloseable {
        Collection<Node> nodes(Duration timeout) throws Exception;

        @Override
        default void close() {
        }
    }

    private final ClusterProbe probe;
    private final Duration timeout;

    /**
     * @param adminProperties  how to reach and authenticate to the cluster,
     *                         {@code KafkaConnection#adminProperties()}
     * @param timeout          how long one probe may take before it counts as DOWN
     */
    public KafkaClusterHealthIndicator(Map<String, Object> adminProperties, Duration timeout) {
        this(new AdminClusterProbe(adminProperties), timeout);
    }

    KafkaClusterHealthIndicator(ClusterProbe probe, Duration timeout) {
        this.probe = Objects.requireNonNull(probe, "probe");
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("timeout must be positive: " + timeout);
        }
    }

    @Override
    public Health health() {
        try {
            Collection<Node> nodes = probe.nodes(timeout);
            if (nodes == null || nodes.isEmpty()) {
                log.warn("Kafka health: cluster answered with no brokers");
                return Health.down().withDetail("brokers", 0).build();
            }
            return Health.up().withDetail("brokers", nodes.size()).build();
        } catch (Exception e) {
            // Class name only: the message can carry bootstrap addresses.
            log.warn("Kafka health: cluster unreachable within {} ({})", timeout, e.getClass().getSimpleName());
            return Health.down().withDetail("error", e.getClass().getSimpleName()).build();
        }
    }

    @Override
    public void close() throws Exception {
        probe.close();
    }

    /**
     * Keeps one {@link Admin} for as long as it works, and throws it away
     * the moment a probe fails. An admin client left alone with no broker to
     * talk to spins in the background until there is one; between two probes
     * of a dead cluster nobody needs it to. The next probe starts from the
     * bootstrap address again, which is also what finds a cluster whose
     * brokers have all been replaced.
     *
     * <p>Creation is deferred so a service whose broker is not up yet still
     * starts (and reports DOWN) instead of failing to boot.
     */
    static final class AdminClusterProbe implements ClusterProbe {

        private final Map<String, Object> properties;
        private Admin admin;

        AdminClusterProbe(Map<String, Object> adminProperties) {
            Map<String, Object> props = new HashMap<>(Objects.requireNonNull(adminProperties, "adminProperties"));
            // Visible broker-side as its own client, so a flood of probes is
            // never mistaken for a misbehaving producer or consumer.
            props.putIfAbsent("client.id", "auditflow-health");
            this.properties = Map.copyOf(props);
        }

        @Override
        public synchronized Collection<Node> nodes(Duration timeout) throws Exception {
            if (admin == null) {
                admin = Admin.create(properties);
            }
            int timeoutMs = (int) Math.min(Integer.MAX_VALUE, timeout.toMillis());
            try {
                return admin.describeCluster(new DescribeClusterOptions().timeoutMs(timeoutMs))
                        .nodes()
                        .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                discard(Duration.ZERO);
                throw e;
            }
        }

        @Override
        public synchronized void close() {
            discard(Duration.ofSeconds(5));
        }

        private void discard(Duration grace) {
            if (admin != null) {
                admin.close(grace);
                admin = null;
            }
        }
    }
}

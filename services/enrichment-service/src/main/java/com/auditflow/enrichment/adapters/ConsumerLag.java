package com.auditflow.enrichment.adapters;

import com.auditflow.common.metrics.CloudWatchMetrics;
import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.Metric;
import org.springframework.kafka.core.ConsumerFactory;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * How far behind this task is: the largest lag of any partition any of its
 * consumers reads, as the one gauge the backlog alarm watches.
 *
 * <p>The Kafka client has this figure per consumer and per partition, under
 * tags that change with every task and every library upgrade. An alarm has
 * to name a metric's dimensions exactly, so the consumer group is the only
 * tag here. Renaming the client's own gauges to that one tag is not the
 * same thing: Micrometer keeps a single gauge per name and tags, so the
 * alarm would watch one of them and not see a backlog in the others.
 */
final class ConsumerLag implements ConsumerFactory.Listener<String, AuditEvent> {

    private final Set<Consumer<?, ?>> consumers = ConcurrentHashMap.newKeySet();

    ConsumerLag(MeterRegistry registry, String consumerGroup) {
        Gauge.builder(CloudWatchMetrics.CONSUMER_LAG_MAX, this, ConsumerLag::largest)
                .description("Records the furthest-behind partition of this task still has to be read")
                .tag(CloudWatchMetrics.CONSUMER_GROUP_TAG, consumerGroup)
                .register(registry);
    }

    @Override
    public void consumerAdded(String id, Consumer<String, AuditEvent> consumer) {
        consumers.add(consumer);
    }

    @Override
    public void consumerRemoved(String id, Consumer<String, AuditEvent> consumer) {
        consumers.remove(consumer);
    }

    /** NaN, which is not published, while no consumer has read anything. */
    private double largest() {
        return consumers.stream()
                .flatMap(consumer -> consumer.metrics().values().stream())
                .filter(metric -> metric.metricName().name().equals("records-lag-max"))
                .map(Metric::metricValue)
                .mapToDouble(Double.class::cast)
                .filter(lag -> !Double.isNaN(lag))
                .max()
                .orElse(Double.NaN);
    }
}

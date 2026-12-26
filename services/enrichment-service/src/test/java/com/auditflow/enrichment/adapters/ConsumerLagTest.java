package com.auditflow.enrichment.adapters;

import com.auditflow.common.model.AuditEvent;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ConsumerLagTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ConsumerLag lag = new ConsumerLag(registry, "enrichment-service");
    // the name and the one tag the alarm in the infrastructure repo is set on
    private final Gauge gauge = registry.get("kafka.consumer.fetch.manager.records.lag.max")
            .tag("consumer.group", "enrichment-service").gauge();

    @Test
    void reportsTheFurthestBehindPartitionOfAnyConsumer() {
        lag.consumerAdded("one", consumer(3, 0));
        MockConsumer<String, AuditEvent> behind = consumer(Double.NaN, 40, 7);
        lag.consumerAdded("two", behind);

        assertThat(gauge.value()).isEqualTo(40);

        lag.consumerRemoved("two", behind);
        assertThat(gauge.value()).isEqualTo(3);
    }

    @Test
    void claimsNothingBeforeAnythingWasRead() {
        assertThat(gauge.value()).isNaN();

        lag.consumerAdded("one", consumer(Double.NaN));
        assertThat(gauge.value()).isNaN();
    }

    /** With one {@code records-lag-max} per partition, and other metrics, as the real client has them. */
    private static MockConsumer<String, AuditEvent> consumer(double... lags) {
        Map<MetricName, Metric> metrics = new HashMap<>();
        for (int partition = 0; partition < lags.length; partition++) {
            add(metrics, "records-lag-max", partition, lags[partition]);
            add(metrics, "records-lag-avg", partition, 1_000.0);
        }
        add(metrics, "version", 0, "4.2.2");
        return new MockConsumer<>("earliest") {
            @Override
            public Map<MetricName, ? extends Metric> metrics() {
                return metrics;
            }
        };
    }

    private static void add(Map<MetricName, Metric> metrics, String name, int partition, Object value) {
        MetricName metricName = new MetricName(name, "consumer-fetch-manager-metrics", "",
                Map.of("partition", String.valueOf(partition)));
        metrics.put(metricName, new Metric() {
            @Override
            public MetricName metricName() {
                return metricName;
            }

            @Override
            public Object metricValue() {
                return value;
            }
        });
    }
}

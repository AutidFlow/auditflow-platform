package com.auditflow.common.kafka;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Uuid;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Asks the broker about topics. What a failure means and how long an answer
 * holds is for the service to decide.
 *
 * <p>A client whose question failed is closed, and the next question starts a
 * new one. The old one does not find brokers that moved, and without any
 * broker it spins.
 */
public final class TopicAdmin implements AutoCloseable {

    private final KafkaConnection kafka;
    private final Duration timeout;
    private Admin admin;

    public TopicAdmin(KafkaConnection kafka, Duration timeout) {
        this.kafka = kafka;
        this.timeout = timeout;
    }

    /** @throws IllegalStateException without an answer in time, with the reason as its cause */
    public <T> T ask(Function<Admin, Future<T>> question) {
        try {
            return question.apply(admin()).get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while asking the broker", e);
        } catch (Exception e) {
            close();
            throw new IllegalStateException("The broker did not answer", e);
        }
    }

    public TopicDescription describe(String topic) {
        return ask(client -> client.describeTopics(List.of(topic)).allTopicNames()).get(topic);
    }

    /**
     * A topic that is deleted and created again has the same name and the same
     * offsets, but never the same ID.
     *
     * @throws KafkaRetries.Held if the broker gives topics none
     */
    public static String id(TopicDescription topic) {
        if (topic.topicId().equals(Uuid.ZERO_UUID)) {
            throw new KafkaRetries.Held("The broker gives topics no ID");
        }
        return topic.topicId().toString();
    }

    private synchronized Admin admin() {
        if (admin == null) {
            admin = Admin.create(kafka.adminProperties());
        }
        return admin;
    }

    @Override
    public synchronized void close() {
        if (admin != null) {
            admin.close(Duration.ZERO);
            admin = null;
        }
    }
}

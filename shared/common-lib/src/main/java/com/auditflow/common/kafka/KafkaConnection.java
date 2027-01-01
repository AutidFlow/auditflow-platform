package com.auditflow.common.kafka;

import com.auditflow.common.json.AuditJson;
import com.auditflow.common.model.AuditEvent;
import com.auditflow.common.model.EventPrivacy;
import com.auditflow.common.model.Identifiers;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.MetadataRecoveryStrategy;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * How this platform talks to Kafka. A service says which cluster and
 * whether it authenticates with IAM; everything a client then has to get
 * right lives here, once:
 *
 * <ul>
 *   <li><b>Authentication.</b> MSK Serverless speaks SASL/IAM: the broker
 *       authenticates the caller's AWS identity (on ECS, the task role).</li>
 *   <li><b>What an acknowledgement means.</b> Every producer here is
 *       {@code acks=all} and idempotent with a bounded delivery time, so a
 *       completed send is a replicated record and a broken one fails within
 *       the timeout instead of hanging its caller.</li>
 *   <li><b>What a record may turn into.</b> A consumer names the one type it
 *       reads and gets that type or a deserialization failure. The
 *       {@code __TypeId__} header a producer could set is neither sent nor
 *       believed: a record does not get to choose the class it becomes.</li>
 *   <li><b>That a poison record is survivable.</b> Bytes that do not parse
 *       reach the error handler as a failure for that record, not as an
 *       exception that wedges the poll loop.</li>
 * </ul>
 *
 * <p>Ingestion, enrichment and alerting each had their own copy of these
 * properties - five blocks that had to agree and nothing that made them.
 */
public final class KafkaConnection {

    static final String IAM_LOGIN_MODULE = "software.amazon.msk.auth.iam.IAMLoginModule";
    static final String IAM_CALLBACK_HANDLER = "software.amazon.msk.auth.iam.IAMClientCallbackHandler";

    private static final Duration ADMIN_REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_REQUEST_TIMEOUT = Duration.ofSeconds(5);
    /** Long enough to fill a batch under load, far below anything a caller notices when idle. */
    private static final int LINGER_MS = 5;

    private final Map<String, Object> connection;

    /**
     * @param bootstrapServers {@code host:port[,host:port...]}
     * @param mskIam           authenticate with the task's AWS identity (the {@code aws} profile)
     * @throws IllegalStateException when IAM is asked for and the login module is not on the
     *                               classpath. enrichment-service shipped exactly that way: the
     *                               dependency was declared under dependencyManagement only, every
     *                               test passed, and the first connection to a real MSK cluster
     *                               would have failed.
     */
    public KafkaConnection(String bootstrapServers, boolean mskIam) {
        Objects.requireNonNull(bootstrapServers, "bootstrapServers");
        Map<String, Object> props = new HashMap<>();
        props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        if (mskIam) {
            requireOnClasspath(IAM_LOGIN_MODULE);
            requireOnClasspath(IAM_CALLBACK_HANDLER);
            props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
            props.put(SaslConfigs.SASL_MECHANISM, "AWS_MSK_IAM");
            props.put(SaslConfigs.SASL_JAAS_CONFIG, IAM_LOGIN_MODULE + " required;");
            props.put(SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS, IAM_CALLBACK_HANDLER);
        }
        this.connection = Map.copyOf(props);
    }

    /**
     * For an admin client on the same cluster, with the same identity and
     * bounded requests: what the topic declaration below and the health
     * probe are built from.
     */
    public Map<String, Object> adminProperties() {
        Map<String, Object> props = new HashMap<>(connection);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) ADMIN_REQUEST_TIMEOUT.toMillis());
        // Kafka 4 made "rebootstrap" the default. An admin client that finds
        // no broker then starts over on every pass of its loop and logs each
        // one - about 1,400 lines a second, measured, for as long as the
        // outage lasts. Both users of these properties build a new client
        // for a new attempt, which is a fresh bootstrap anyway.
        props.put(AdminClientConfig.METADATA_RECOVERY_STRATEGY_CONFIG, MetadataRecoveryStrategy.NONE.name);
        return props;
    }

    /**
     * Keyed JSON records.
     *
     * @param deliveryTimeout the longest a send may take, retries included, before it fails
     */
    public <V> ProducerFactory<String, V> producer(Duration deliveryTimeout) {
        return new DefaultKafkaProducerFactory<>(durable(deliveryTimeout),
                new StringSerializer(), KafkaConnection.<V>jsonSerializer());
    }

    /** Evidence has already been serialized and hashed. Keep those exact bytes. */
    public ProducerFactory<String, byte[]> evidenceProducer(Duration deliveryTimeout) {
        return new DefaultKafkaProducerFactory<>(durable(deliveryTimeout),
                new StringSerializer(), new ByteArraySerializer());
    }

    /** Receives minimized events or a fixed reconciliation marker from {@link AuditDeadLetters}. */
    public ProducerFactory<Object, Object> deadLetterProducer(Class<?> valueType, Duration deliveryTimeout) {
        Map<Class<?>, Serializer<?>> keys = Map.of(
                byte[].class, new ByteArraySerializer(),
                String.class, new StringSerializer());
        Map<Class<?>, Serializer<?>> values = Map.of(
                byte[].class, new ByteArraySerializer(),
                valueType, jsonSerializer());
        return new DefaultKafkaProducerFactory<>(durable(deliveryTimeout),
                new DelegatingByTypeSerializer(keys), new DelegatingByTypeSerializer(values));
    }

    /** Records of exactly {@code valueType}, from the start of the topic for a group that has never run. */
    public <V> ConsumerFactory<String, V> consumer(String groupId, Class<V> valueType) {
        Map<String, Object> props = new HashMap<>(connection);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, Objects.requireNonNull(groupId, "groupId"));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // The upstream service declares the partition count and retention.
        // A subscriber that beats it to startup can otherwise create a one-partition
        // topic and leave the other partitions unread until the next metadata refresh.
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        // Offsets are committed by the listener container, after the work.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return new DefaultKafkaConsumerFactory<>(props,
                new ErrorHandlingDeserializer<>(new StringDeserializer()).keyDeserializer(true),
                new ErrorHandlingDeserializer<>(
                        new JacksonJsonDeserializer<>(valueType, AuditJson.mapper(), false)));
    }

    /**
     * The bytes as they are, for a job that assigns itself partitions. It has no group and commits nothing.
     *
     * @param settings what else the job needs, by {@link ConsumerConfig} name
     */
    public Consumer<String, byte[]> reader(Map<String, Object> settings) {
        Map<String, Object> props = new HashMap<>(connection);
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.putAll(settings);
        return new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer());
    }

    /**
     * Both event topics use the tenant as their routing key. If a damaged
     * record or a replay disagrees with that key, neither storage nor
     * alerting should guess whose data it is. Dead-letter the record alone.
     */
    public static AuditEvent event(ConsumerRecord<String, AuditEvent> record) {
        AuditEvent event = record.value();
        if (event == null) {
            // Deserialization headers can include the input. Never forward them.
            throw new DeserializationException("not an audit event", new byte[0], false, null);
        }
        if (!Identifiers.isValid(record.key()) || !record.key().equals(event.getCustomerId())) {
            throw new DeserializationException("tenant does not match the event key", new byte[0], false, null);
        }
        if (event.getSourceId() != null && !Identifiers.isValid(event.getSourceId())) {
            throw new DeserializationException("invalid source id", new byte[0], false, null);
        }
        return EventPrivacy.minimize(event);
    }

    /**
     * Declares this service's topics on startup when {@code createTopics} is
     * set. A broker that is not there yet is logged, not fatal: the service
     * starts, reports itself not ready, and connects when it can.
     */
    public KafkaAdmin admin(boolean createTopics) {
        KafkaAdmin admin = new KafkaAdmin(adminProperties());
        admin.setFatalIfBrokerNotAvailable(false);
        admin.setAutoCreate(createTopics);
        return admin;
    }

    /**
     * A topic with an explicit retention. MSK Serverless has no
     * cluster-level setting, so declaring it per topic is how the policy is
     * applied at all, and keeps it in version control.
     */
    public static NewTopic topic(String name, int partitions, Duration retention) {
        return TopicBuilder.name(name)
                .partitions(partitions)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(retention.toMillis()))
                .build();
    }

    private Map<String, Object> durable(Duration deliveryTimeout) {
        Map<String, Object> props = new HashMap<>(connection);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) deliveryTimeout.toMillis());
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, deliveryTimeout.toMillis());
        // Kafka requires delivery.timeout >= linger + request.timeout
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,
                (int) Math.min(deliveryTimeout.toMillis() - LINGER_MS, MAX_REQUEST_TIMEOUT.toMillis()));
        // Audit events are repetitive JSON. Compressed batches are several
        // times smaller on the wire and on disk, which is what MSK bills for.
        props.put(ProducerConfig.LINGER_MS_CONFIG, LINGER_MS);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        return props;
    }

    private static <V> JacksonJsonSerializer<V> jsonSerializer() {
        return new JacksonJsonSerializer<V>(AuditJson.mapper()).noTypeInfo();
    }

    private static void requireOnClasspath(String className) {
        try {
            Class.forName(className, false, KafkaConnection.class.getClassLoader());
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("audit.kafka.msk-iam is on but " + className
                    + " is not on the classpath; add software.amazon.msk:aws-msk-iam-auth", e);
        }
    }
}

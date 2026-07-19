package com.thingworx.kafka.things;

import com.thingworx.metadata.annotations.*;
import com.thingworx.system.ContextType;
import com.thingworx.things.Thing;
import com.thingworx.types.collections.ValueCollection;
import com.thingworx.types.primitives.IPrimitiveType;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.joda.time.DateTime;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * ThingWorx에서 Kafka Producer/Consumer 기능을 제공하기 위한 기본 Thing Template이다.
 *
 * <p>Configuration Table의 필드 이름은 {@code bootstrap.servers}, {@code acks}처럼
 * Kafka Client가 사용하는 표준 설정 키와 동일하게 선언했다. 따라서 설정을 읽은 뒤 별도의
 * 이름 변환 과정 없이 {@link Properties}에 그대로 복사할 수 있다.</p>
 *
 * <p>설정은 다음 세 영역으로 분리한다.</p>
 * <ul>
 *   <li>{@value #CONNECTION_CONFIG}: Producer와 Consumer가 공유하는 브로커 및 보안 설정</li>
 *   <li>{@value #PRODUCER_CONFIG}: 메시지 발행에만 필요한 Topic 및 Producer 설정</li>
 *   <li>{@value #CONSUMER_CONFIG}: 메시지 구독에만 필요한 Consumer Group 및 Offset 설정</li>
 * </ul>
 */
// GenericThing을 상속하는 Thing Template로 ThingWorx Composer에 등록한다.
@ThingworxBaseTemplateDefinition(name = "GenericThing")
@ThingworxConfigurationTableDefinitions(tables = {
        // KafkaConnection: Producer와 Consumer가 공통으로 사용할 연결/인증 정보이다.
        // 한 Thing은 하나의 Kafka 클러스터 연결을 사용하므로 단일 행 테이블로 정의한다.
        @ThingworxConfigurationTableDefinition(
                name = KafkaThing.CONNECTION_CONFIG,
                description = "Shared Kafka broker, security, and network configuration.",
                category = KafkaThing.CONFIGURATION_CATEGORY,
                ordinal = 0,
                isMultiRow = false,
                dataShape = @ThingworxDataShapeDefinition(fields = {
                        @ThingworxFieldDefinition(name = "bootstrap.servers", baseType = "STRING", ordinal = 0,
                                description = "Comma-separated Kafka broker host:port pairs.",
                                aspects = {"defaultValue:localhost:9092", "friendlyName:Bootstrap Servers"}),
                        @ThingworxFieldDefinition(name = "client.id", baseType = "STRING", ordinal = 1,
                                description = "Client identifier sent to the Kafka brokers.",
                                aspects = {"defaultValue:client1", "friendlyName:Client ID"}),
                        @ThingworxFieldDefinition(name = "security.protocol", baseType = "STRING", ordinal = 2,
                                description = "Protocol: PLAINTEXT, SSL, SASL_PLAINTEXT, or SASL_SSL.",
                                aspects = {"defaultValue:PLAINTEXT", "friendlyName:Security Protocol"}),
                        @ThingworxFieldDefinition(name = "sasl.mechanism", baseType = "STRING", ordinal = 3,
                                description = "SASL mechanism such as PLAIN, SCRAM-SHA-256, or SCRAM-SHA-512.",
                                aspects = {"friendlyName:SASL Mechanism"}),
                        @ThingworxFieldDefinition(name = "sasl.username", baseType = "STRING", ordinal = 4,
                                description = "Username used to automatically create PLAIN or SCRAM JAAS configuration.",
                                aspects = {"friendlyName:Username"}),
                        @ThingworxFieldDefinition(name = "sasl.password", baseType = "PASSWORD", ordinal = 5,
                                description = "Password used to automatically create PLAIN or SCRAM JAAS configuration.",
                                aspects = {"friendlyName:Password"}),
                        @ThingworxFieldDefinition(name = "ssl.truststore.location", baseType = "STRING", ordinal = 6,
                                description = "ThingWorx server path to the SSL truststore.",
                                aspects = {"friendlyName:SSL Trust Store Location"}),
                        @ThingworxFieldDefinition(name = "ssl.truststore.password", baseType = "PASSWORD", ordinal = 7,
                                description = "SSL truststore password.",
                                aspects = {"friendlyName:SSL Trust Store Password"}),
                        @ThingworxFieldDefinition(name = "ssl.keystore.location", baseType = "STRING", ordinal = 8,
                                description = "ThingWorx server path to the SSL keystore.",
                                aspects = {"friendlyName:SSL Key Store Location"}),
                        @ThingworxFieldDefinition(name = "ssl.keystore.password", baseType = "PASSWORD", ordinal = 9,
                                description = "SSL keystore password.",
                                aspects = {"friendlyName:SSL Key Store Password"}),
                        @ThingworxFieldDefinition(name = "ssl.key.password", baseType = "PASSWORD", ordinal = 10,
                                description = "Private key password in the SSL keystore.",
                                aspects = {"friendlyName:SSL Private Key Password"}),
                        @ThingworxFieldDefinition(name = "request.timeout.ms", baseType = "INTEGER", ordinal = 11,
                                description = "Maximum time in milliseconds to wait for a broker response.",
                                aspects = {"defaultValue:30000", "friendlyName:Request Timeout"})
                })
        ),
        // KafkaProducer: 메시지 발행 Topic과 직렬화, 재시도, 배치 정책을 보관한다.
        @ThingworxConfigurationTableDefinition(
                name = KafkaThing.PRODUCER_CONFIG,
                description = "Kafka producer and destination topic configuration.",
                category = KafkaThing.CONFIGURATION_CATEGORY,
                ordinal = 1,
                isMultiRow = false,
                dataShape = @ThingworxDataShapeDefinition(fields = {
                        @ThingworxFieldDefinition(name = "topic", baseType = "STRING", ordinal = 0,
                                description = "Default topic to publish to. Required only when sendMessage is used.",
                                aspects = {"defaultValue:demo", "friendlyName:Topic"}),
                        @ThingworxFieldDefinition(name = "linger.ms", baseType = "INTEGER", ordinal = 1,
                                description = "Delay in milliseconds used to batch records.",
                                aspects = {"defaultValue:5", "friendlyName:Linger Time (ms)"}),
                        @ThingworxFieldDefinition(name = "batch.size", baseType = "INTEGER", ordinal = 2,
                                description = "Maximum batch size in bytes.",
                                aspects = {"defaultValue:16384", "friendlyName:Batch Size (bytes)"}),
                        @ThingworxFieldDefinition(name = "auto.create.topic", baseType = "BOOLEAN", ordinal = 3,
                                description = "Creates the configured topic with broker defaults before the first send.",
                                aspects = {"defaultValue:true", "friendlyName:Auto Create Topic"})
                })
        ),
        // KafkaConsumer: 추후 Consumer 서비스에서 사용할 구독 및 Offset 정책을 보관한다.
        @ThingworxConfigurationTableDefinition(
                name = KafkaThing.CONSUMER_CONFIG,
                description = "Kafka consumer, subscription topic, and offset configuration.",
                category = KafkaThing.CONFIGURATION_CATEGORY,
                ordinal = 2,
                isMultiRow = false,
                dataShape = @ThingworxDataShapeDefinition(fields = {
                        @ThingworxFieldDefinition(name = "topic", baseType = "STRING", ordinal = 0,
                                description = "Default topic to consume. Required only when the consumer is started.",
                                aspects = {"defaultValue:demo", "friendlyName:Topic"}),
                        @ThingworxFieldDefinition(name = "group.id", baseType = "STRING", ordinal = 1,
                                description = "Consumer group identifier. Required only when the consumer is started.",
                                aspects = {"defaultValue:consumerGroup1", "friendlyName:Consumer Group ID"}),
                        @ThingworxFieldDefinition(name = "auto.offset.reset", baseType = "STRING", ordinal = 2,
                                description = "Offset policy when no committed offset exists: earliest, latest, or none.",
                                aspects = {"defaultValue:latest", "friendlyName:Offset Reset Policy"}),
                        @ThingworxFieldDefinition(name = "auto.start", baseType = "BOOLEAN", ordinal = 3,
                                description = "Automatically starts the consumer when the Thing starts.",
                                aspects = {"defaultValue:false", "friendlyName:Auto Start"})
                })
        )
})
@ThingworxEventDefinitions(events = {
        @ThingworxEventDefinition(
                name = KafkaThing.MESSAGE_RECEIVED_EVENT,
                description = "Fired whenever the background Kafka consumer receives a record.",
                category = KafkaThing.CONFIGURATION_CATEGORY,
                dataShape = KafkaThing.MESSAGE_RECEIVED_DATA_SHAPE,
                isInvocable = false
        )
})
public class KafkaThing extends Thing {

    /**
     * Java 직렬화 시 클래스 버전을 식별하기 위한 값이다.
     */
    private static final long serialVersionUID = 1L;

    /**
     * ThingWorx Composer에서 Configuration Table과 서비스를 묶어 보여주는 카테고리명이다.
     */
    public static final String CONFIGURATION_CATEGORY = "Kafka";

    /**
     * 브로커 주소, 네트워크, SSL/SASL 설정을 저장하는 Configuration Table 이름이다.
     */
    public static final String CONNECTION_CONFIG = "KafkaConnection";

    /**
     * Topic과 Producer 동작 설정을 저장하는 Configuration Table 이름이다.
     */
    public static final String PRODUCER_CONFIG = "KafkaProducer";

    /**
     * Consumer Group과 Offset 동작 설정을 저장하는 Configuration Table 이름이다.
     */
    public static final String CONSUMER_CONFIG = "KafkaConsumer";

    /**
     * Kafka 레코드를 수신할 때마다 발생시키는 ThingWorx Event 이름이다.
     */
    public static final String MESSAGE_RECEIVED_EVENT = "KafkaMessageReceived";

    /**
     * Kafka 수신 이벤트 payload를 정의하는 ThingWorx DataShape 이름이다.
     */
    public static final String MESSAGE_RECEIVED_DATA_SHAPE = "KafkaMessageReceivedDataShape";

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaThing.class);

    /**
     * Consumer 반복문의 실행 여부를 여러 스레드에서 안전하게 공유한다.
     */
    private final AtomicBoolean consumerRunning = new AtomicBoolean(false);

    /**
     * stopConsumer가 poll 대기를 즉시 깨울 수 있도록 현재 Consumer 참조를 보관한다.
     */
    private volatile KafkaConsumer<String, String> kafkaConsumer;

    /**
     * Consumer 전용 백그라운드 스레드이다.
     */
    private volatile Thread consumerThread;

    /**
     * Thing이 실행되는 동안 재사용할 Producer이다.
     * KafkaProducer는 thread-safe하므로 동시에 들어오는 여러 sendMessage 요청이 공유할 수 있다.
     */
    private volatile KafkaProducer<String, String> kafkaProducer;

    /**
     * ThingWorx가 Extension Entity를 생성할 때 사용하는 기본 생성자이다.
     */
    public KafkaThing() {
        super();
    }

    /**
     * Thing이 시작된 후 {@code KafkaConsumer.auto.start=true}이면 Consumer도 자동 시작한다.
     * 서버나 Thing 재시작 후에도 자동으로 다시 구독해야 할 때 사용한다.
     */
    protected void startThing(ContextType context) throws Exception {
        super.startThing(context);
        if (getBooleanConfigurationSetting(CONSUMER_CONFIG, "auto.start", false)) {
            startConsumerInternal();
        }
    }

    /**
     * Thing이 정지될 때 Consumer와 Producer의 Kafka 연결 및 백그라운드 리소스를 정리한다.
     */
    protected void stopThing(ContextType context) throws Exception {
        stopConsumerInternal();
        stopProducerInternal();
        super.stopThing(context);
    }

    /**
     * JSON 메시지 한 건을 문자열로 직렬화하여 Kafka에 동기 방식으로 전송한다.
     *
     * <p>Topic은 서비스 호출자가 입력하지 않고 {@value #PRODUCER_CONFIG} 테이블의
     * {@code topic} 값을 사용한다. Kafka의 비동기 {@code send()} 결과에 {@code get()}을
     * 호출하여 브로커의 전송 확인을 기다리므로, 서비스가 정상 반환되면 Kafka가 레코드에
     * 할당한 Topic, Partition, Offset을 확인할 수 있다.</p>
     *
     * <p>Producer는 첫 메시지를 보낼 때 생성하고 Thing이 종료될 때까지 재사용한다.
     * 여러 서비스 호출이 하나의 Producer를 공유하므로 Kafka의 연결 재사용, batching,
     * compression 기능을 활용할 수 있다.</p>
     *
     * @param key     Kafka Partition 선택 및 동일 키 순서 보장에 사용할 선택적 Record Key.
     *                {@code null}이면 Kafka Partitioner가 키 없는 레코드로 처리한다.
     * @param message Kafka로 전송할 필수 JSON Payload
     * @return Kafka가 확인한 Topic, Partition, Offset 문자열
     * @throws Exception 설정 오류, 직렬화 오류, 연결 오류 또는 전송 실패가 발생한 경우
     */
    @ThingworxServiceDefinition(
            name = "sendMessage",
            description = "Sends a JSON message to the topic configured in the KafkaProducer configuration table.",
            category = "Kafka"
    )
    @ThingworxServiceResult(
            name = "result",
            description = "Kafka acknowledgement containing topic, partition, and offset.",
            baseType = "STRING"
    )
    public String sendMessage(
            @ThingworxServiceParameter(
                    name = "key",
                    description = "Optional Kafka record key.",
                    baseType = "STRING"
            ) String key,
            @ThingworxServiceParameter(
                    name = "message",
                    description = "JSON message payload to send.",
                    baseType = "JSON",
                    aspects = {"isRequired:true"}
            ) JSONObject message
    ) throws Exception {
        // ThingWorx 메타데이터의 isRequired 검증 외에도 Java 코드 레벨에서 null을 방어한다.
        if (message == null) {
            throw new IllegalArgumentException("message is required.");
        }

        // Topic은 Kafka Client 자체 설정이 아니라 ProducerRecord 생성에 사용하는 값이므로
        // Properties에 넣지 않고 Configuration Table에서 별도로 읽는다.
        String topic = getRequiredStringSetting(PRODUCER_CONFIG, "topic");
        if (getBooleanConfigurationSetting(PRODUCER_CONFIG, "auto.create.topic", true)) {
            ensureTopicExists(topic);
        }
        KafkaProducer<String, String> producer = getOrCreateProducer();

        // send()는 비동기 Future를 반환한다. get()으로 브로커 ACK를 기다려 ThingWorx
        // 서비스 호출자가 실제 저장 위치(Partition/Offset)를 결과로 받을 수 있게 한다.
        RecordMetadata metadata = producer.send(new ProducerRecord<>(topic, key, message.toString())).get();
        return String.format(
                "topic=%s, partition=%d, offset=%d",
                metadata.topic(),
                metadata.partition(),
                metadata.offset()
        );
    }

    /**
     * 설정된 Topic을 브로커 기본 partition 수와 replication factor로 생성한다.
     * 이미 존재하는 Topic은 정상 상태로 취급한다.
     */
    private void ensureTopicExists(String topic) throws Exception {
        Properties properties = createConnectionProperties();
        long timeout = getLongConfigurationSetting(CONNECTION_CONFIG, "request.timeout.ms", 30000L);

        try (AdminClient adminClient = AdminClient.create(properties)) {
            NewTopic newTopic = new NewTopic(topic, Optional.empty(), Optional.empty());
            try {
                adminClient.createTopics(Collections.singleton(newTopic))
                        .all()
                        .get(timeout, TimeUnit.MILLISECONDS);
                LOGGER.info("Kafka topic created. thing={}, topic={}", getName(), topic);
            } catch (ExecutionException exception) {
                if (!(exception.getCause() instanceof TopicExistsException)) {
                    throw exception;
                }
            }
        }
    }

    /**
     * KafkaConnection Configuration Table의 설정으로 Kafka 클러스터에 연결해 메타데이터를 조회한다.
     * Producer/Consumer 설정이나 Topic 없이 공통 연결 및 인증 설정만 검증할 때 사용한다.
     *
     * @return 제한 시간 안에 클러스터 메타데이터를 가져오면 true, 그렇지 않으면 false
     */
    @ThingworxServiceDefinition(
            name = "testConnection",
            description = "Tests the KafkaConnection configuration by retrieving Kafka cluster metadata.",
            category = "Kafka"
    )
    @ThingworxServiceResult(
            name = "connected",
            description = "True when Kafka cluster metadata was retrieved successfully; otherwise false.",
            baseType = "BOOLEAN"
    )
    public Boolean testConnection() {
        try {
            Properties properties = createConnectionProperties();
            long timeout = getLongConfigurationSetting(CONNECTION_CONFIG, "request.timeout.ms", 30000L);
            AdminClient adminClient = AdminClient.create(properties);

            try (adminClient) {
                DescribeClusterResult cluster = adminClient.describeCluster();
                String clusterId = cluster.clusterId().get(timeout, TimeUnit.MILLISECONDS);
                String controller = cluster.controller().get(timeout, TimeUnit.MILLISECONDS).toString();
                int brokerCount = cluster.nodes().get(timeout, TimeUnit.MILLISECONDS).size();

                LOGGER.info(
                        "Kafka connection test succeeded. thing={}, clusterId={}, controller={}, brokerCount={}",
                        getName(), clusterId, controller, brokerCount
                );
                return true;
            }
        } catch (Exception exception) {
            LOGGER.error(
                    "Kafka connection test failed. thing={}",
                    getName(),
                    exception
            );
            return false;
        }
    }

    /**
     * 첫 메시지 전송 시 Producer를 생성하고 이후 Thing이 종료될 때까지 재사용한다.
     */
    private synchronized KafkaProducer<String, String> getOrCreateProducer() {
        if (kafkaProducer != null) {
            return kafkaProducer;
        }

        kafkaProducer = new KafkaProducer<>(createProducerProperties());
        LOGGER.info("Kafka producer started. thing={}", getName());
        return kafkaProducer;
    }

    /**
     * Thing 종료 시 대기 중인 레코드를 처리하고 Producer 리소스를 해제한다.
     */
    private synchronized void stopProducerInternal() {
        KafkaProducer<String, String> producer = kafkaProducer;
        kafkaProducer = null;

        if (producer == null) {
            return;
        }

        try {
            producer.flush();
            producer.close(Duration.ofSeconds(10));
            LOGGER.info("Kafka producer stopped. thing={}", getName());
        } catch (Exception exception) {
            LOGGER.error("Failed to stop Kafka producer. thing={}", getName(), exception);
        }
    }

    /**
     * Kafka Consumer 백그라운드 스레드를 시작하고 설정된 Topic을 구독한다.
     *
     * <p>서비스는 Consumer가 시작되는 즉시 반환한다. 실제 메시지 수신은 별도 스레드에서
     * 계속 수행되며, 레코드마다 {@value #MESSAGE_RECEIVED_EVENT} 이벤트가 발생한다.
     * 이미 실행 중이면 중복 Consumer를 만들지 않고 {@code false}를 반환한다.</p>
     *
     * @return 새 Consumer를 시작했으면 true, 이미 실행 중이면 false
     */
    @ThingworxServiceDefinition(
            name = "startConsumer",
            description = "Starts a background Kafka consumer that continuously receives messages.",
            category = "Kafka"
    )
    @ThingworxServiceResult(
            name = "started",
            description = "True when a new consumer was started; false when it was already running.",
            baseType = "BOOLEAN"
    )
    public Boolean startConsumer() {
        return startConsumerInternal();
    }

    /**
     * 실행 중인 Consumer의 poll 대기를 깨우고 백그라운드 스레드를 종료한다.
     *
     * @return 종료 요청을 전달했으면 true, 실행 중인 Consumer가 없었으면 false
     */
    @ThingworxServiceDefinition(
            name = "stopConsumer",
            description = "Stops the background Kafka consumer and releases its resources.",
            category = "Kafka"
    )
    @ThingworxServiceResult(
            name = "stopped",
            description = "True when a running consumer was stopped.",
            baseType = "BOOLEAN"
    )
    public Boolean stopConsumer() {
        return stopConsumerInternal();
    }

    /**
     * 현재 백그라운드 Consumer가 메시지를 poll하고 있는지 반환한다.
     */
    @ThingworxServiceDefinition(
            name = "isConsumerRunning",
            description = "Returns whether the background Kafka consumer is running.",
            category = "Kafka"
    )
    @ThingworxServiceResult(name = "running", baseType = "BOOLEAN")
    public Boolean isConsumerRunning() {
        return consumerRunning.get();
    }

    /**
     * Consumer 설정을 선검증한 뒤 전용 daemon 스레드를 생성한다.
     * synchronized로 보호하여 동시에 여러 startConsumer 요청이 들어와도 하나만 시작한다.
     */
    private synchronized boolean startConsumerInternal() {
        if (!consumerRunning.compareAndSet(false, true)) {
            return false;
        }

        try {
            String topic = getRequiredStringSetting(CONSUMER_CONFIG, "topic");
            Properties properties = createConsumerProperties();
            long pollTimeout = getLongConfigurationSetting(CONSUMER_CONFIG, "poll.timeout.ms", 1000L);

            consumerThread = new Thread(
                    () -> runConsumerLoop(topic, properties, pollTimeout),
                    "KafkaConsumer-" + getName()
            );
            // ThingWorx 종료를 방해하지 않도록 daemon 스레드로 실행한다.
            consumerThread.setDaemon(true);
            consumerThread.start();
            return true;
        } catch (RuntimeException exception) {
            consumerRunning.set(false);
            throw exception;
        }
    }

    /**
     * KafkaConsumer를 생성하고 stop 요청이 올 때까지 poll을 반복한다.
     * KafkaConsumer는 thread-safe하지 않으므로 생성, poll, commit, close를 모두 이 스레드에서 수행한다.
     */
    private void runConsumerLoop(String topic, Properties properties, long pollTimeout) {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
            kafkaConsumer = consumer;
            consumer.subscribe(Collections.singletonList(topic));
            LOGGER.info("Kafka consumer started. thing={}, topic={}", getName(), topic);

            while (consumerRunning.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(pollTimeout));
                for (ConsumerRecord<String, String> record : records) {
                    fireMessageReceivedEvent(record);
                }

                // 자동 commit을 끈 경우, 이벤트 발생까지 성공한 레코드의 Offset을 명시적으로 commit한다.
                if (!records.isEmpty() && !isAutoCommitEnabled(properties)) {
                    consumer.commitSync();
                }
            }
        } catch (WakeupException exception) {
            // stopConsumer에서 wakeup()을 호출하면 poll이 이 예외로 빠져나오는 것이 정상 동작이다.
            if (consumerRunning.get()) {
                LOGGER.error("Kafka consumer was unexpectedly woken up. thing={}", getName(), exception);
            }
        } catch (Exception exception) {
            // 설정/연결/역직렬화/이벤트 처리 오류가 발생하면 무한 오류 반복 대신 Consumer를 중지한다.
            LOGGER.error("Kafka consumer stopped due to an error. thing={}", getName(), exception);
        } finally {
            kafkaConsumer = null;
            consumerThread = null;
            consumerRunning.set(false);
            LOGGER.info("Kafka consumer stopped. thing={}", getName());
        }
    }

    /**
     * Kafka 레코드를 ThingWorx Event DataShape에 맞는 값으로 변환하여 이벤트를 발생시킨다.
     */
    private void fireMessageReceivedEvent(ConsumerRecord<String, String> record) throws Exception {
        ValueCollection eventData = new ValueCollection();
        eventData.SetStringValue("topic", record.topic());
        eventData.SetIntegerValue("partition", record.partition());
        eventData.SetLongValue("offset", record.offset());
        eventData.SetStringValue("key", record.key());
        eventData.SetStringValue("message", record.value());
        eventData.SetDateTimeValue("timestamp", new DateTime(record.timestamp()));

        fireEvent(getEffectiveEventDefinition(MESSAGE_RECEIVED_EVENT), DateTime.now(), eventData);
    }

    /**
     * Consumer 종료 플래그를 내리고 wakeup으로 poll 대기를 즉시 해제한다.
     * ThingWorx 서비스 스레드가 영구 대기하지 않도록 join은 제한된 시간만 수행한다.
     */
    private synchronized boolean stopConsumerInternal() {
        if (!consumerRunning.compareAndSet(true, false)) {
            return false;
        }

        KafkaConsumer<String, String> consumer = kafkaConsumer;
        if (consumer != null) {
            consumer.wakeup();
        }

        Thread thread = consumerThread;
        if (thread != null && thread != Thread.currentThread()) {
            try {
                thread.join(5000L);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                LOGGER.warn("Interrupted while waiting for Kafka consumer to stop. thing={}", getName());
            }
        }
        return true;
    }

    /**
     * KafkaConsumer 생성에 필요한 공통 연결 설정과 Consumer 전용 설정을 조립한다.
     */
    private Properties createConsumerProperties() {
        Properties properties = createConnectionProperties();
        copyConfiguration(properties, CONSUMER_CONFIG, new String[]{
                "group.id", "auto.offset.reset"
        });
        properties.put("key.deserializer", StringDeserializer.class.getName());
        properties.put("value.deserializer", StringDeserializer.class.getName());
        properties.put("enable.auto.commit", false);
        properties.put("max.poll.records", 500);
        properties.put("max.poll.interval.ms", 300000);

        if (!properties.containsKey("group.id")) {
            throw new IllegalStateException("KafkaConsumer.group.id configuration is required.");
        }
        return properties;
    }

    /**
     * enable.auto.commit 설정이 없으면 Kafka 기본값인 true로 판단한다.
     */
    private boolean isAutoCommitEnabled(Properties properties) {
        Object value = properties.get("enable.auto.commit");
        return value == null || Boolean.parseBoolean(value.toString());
    }

    /**
     * ThingWorx Configuration Table 값을 Kafka Producer 생성용 설정으로 조립한다.
     *
     * <p>공통 연결 설정을 먼저 복사하고 Producer 전용 설정을 이어서 복사한다.
     * {@code topic}은 KafkaProducer 생성 속성이 아니므로 이 목록에서 제외한다.</p>
     *
     * @return Kafka Client에 전달할 설정 모음
     * @throws IllegalStateException 필수 브로커 주소가 설정되지 않은 경우
     */
    private Properties createProducerProperties() {
        Properties properties = createConnectionProperties();
        // 배치 관련 Producer 전용 설정을 복사한다.
        copyConfiguration(properties, PRODUCER_CONFIG, new String[]{
                "linger.ms", "batch.size"
        });
        properties.put("key.serializer", StringSerializer.class.getName());
        properties.put("value.serializer", StringSerializer.class.getName());
        properties.put("compression.type", "gzip");
        properties.put("enable.idempotence", true);
        properties.put("acks", "all");
        properties.put("retries", Integer.MAX_VALUE);
        properties.put("delivery.timeout.ms", 120000);

        return properties;
    }

    /**
     * KafkaConnection의 공통 브로커, 네트워크 및 인증 설정을 Kafka Properties로 변환한다.
     */
    private Properties createConnectionProperties() {
        Properties properties = new Properties();
        copyConfiguration(properties, CONNECTION_CONFIG, new String[]{
                "bootstrap.servers", "client.id", "security.protocol",
                "ssl.truststore.location", "ssl.truststore.password",
                "ssl.keystore.location", "ssl.keystore.password", "ssl.key.password",
                "request.timeout.ms"
        });

        if (!properties.containsKey("bootstrap.servers")) {
            throw new IllegalStateException(
                    "KafkaConnection.bootstrap.servers configuration is required."
            );
        }
        configureSasl(properties);
        return properties;
    }

    /**
     * SASL 프로토콜일 때 mechanism과 인증정보를 검증하고 JAAS 설정을 구성한다.
     * PLAIN/SCRAM에 한해 sasl.username과 sasl.password로 안전하게 JAAS 문자열을 생성한다.
     */
    private void configureSasl(Properties properties) {
        String securityProtocol = getOptionalStringSetting(CONNECTION_CONFIG, "security.protocol", "PLAINTEXT")
                .toUpperCase(Locale.ROOT);
        properties.put("security.protocol", securityProtocol);

        if (!"SASL_PLAINTEXT".equals(securityProtocol) && !"SASL_SSL".equals(securityProtocol)) {
            return;
        }

        String mechanism = getRequiredStringSetting(CONNECTION_CONFIG, "sasl.mechanism")
                .toUpperCase(Locale.ROOT);
        properties.put("sasl.mechanism", mechanism);

        String loginModule = switch (mechanism) {
            case "PLAIN" -> "org.apache.kafka.common.security.plain.PlainLoginModule";
            case "SCRAM-SHA-256", "SCRAM-SHA-512" -> "org.apache.kafka.common.security.scram.ScramLoginModule";
            default -> throw new IllegalArgumentException(
                    "KafkaConnection.sasl.mechanism=" + mechanism
                            + " is not supported; supported values are PLAIN, SCRAM-SHA-256, and SCRAM-SHA-512."
            );
        };

        String username = escapeJaasValue(
                getRequiredStringSetting(CONNECTION_CONFIG, "sasl.username"),
                "sasl.username"
        );
        String password = escapeJaasValue(
                getRequiredStringSetting(CONNECTION_CONFIG, "sasl.password"),
                "sasl.password"
        );
        properties.put(
                "sasl.jaas.config",
                loginModule + " required username=\"" + username + "\" password=\"" + password + "\";"
        );
    }

    /**
     * JAAS 따옴표 값에 사용할 역슬래시와 큰따옴표를 escape하고 개행 입력을 거부한다.
     */
    private String escapeJaasValue(String value, String settingName) {
        if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0) {
            throw new IllegalArgumentException(
                    "KafkaConnection." + settingName + " must not contain line breaks."
            );
        }
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    /**
     * 지정한 Configuration Table 설정들을 Kafka {@link Properties}로 복사한다.
     *
     * <p>ThingWorx SDK 버전이나 Base Type에 따라 설정값이 Java 기본 객체 또는
     * {@link IPrimitiveType}으로 반환될 수 있다. Primitive인 경우 실제 값을 꺼낸 뒤 복사한다.
     * 값이 없거나 빈 문자열이면 Kafka Client의 기본값이 적용되도록 Properties에서 제외한다.</p>
     *
     * @param target       Kafka 설정을 누적할 대상
     * @param tableName    값을 읽을 ThingWorx Configuration Table 이름
     * @param settingNames 복사할 Kafka 설정 키 목록
     */
    private void copyConfiguration(Properties target, String tableName, String[] settingNames) {
        for (String settingName : settingNames) {
            Object value = getConfigurationSetting(tableName, settingName);

            // PASSWORD, STRING, INTEGER 등의 ThingWorx Primitive Wrapper를 Java 값으로 변환한다.
            if (value instanceof IPrimitiveType<?, ?> primitive) {
                value = primitive.getValue();
            }

            // 미입력 값은 Kafka Properties에 넣지 않아 Kafka의 기본 설정을 사용하게 한다.
            if (value != null && !value.toString().isBlank()) {
                target.put(settingName, value);
            }
        }
    }

    /**
     * Configuration Table의 필수 문자열 설정을 읽고 누락 여부를 검사한다.
     *
     * @param tableName   값을 읽을 Configuration Table 이름
     * @param settingName 읽을 필드 이름
     * @return 공백이 아닌 설정 문자열
     * @throws IllegalStateException 설정이 없거나 빈 문자열인 경우
     */
    private String getRequiredStringSetting(String tableName, String settingName) {
        Object value = getConfigurationSetting(tableName, settingName);

        // ThingWorx Primitive로 반환된 경우 내부 Java 값을 사용한다.
        if (value instanceof IPrimitiveType<?, ?> primitive) {
            value = primitive.getValue();
        }

        // 필수값 오류에는 테이블명과 필드명을 포함해 Composer에서 수정할 위치를 알려준다.
        if (value == null || value.toString().isBlank()) {
            throw new IllegalStateException(tableName + "." + settingName + " configuration is required.");
        }
        return value.toString();
    }

    /**
     * 선택적 문자열 설정을 읽고 값이 없거나 공백이면 지정한 기본값을 반환한다.
     */
    private String getOptionalStringSetting(String tableName, String settingName, String defaultValue) {
        Object value = unwrapConfigurationValue(getConfigurationSetting(tableName, settingName));
        return value == null || value.toString().isBlank() ? defaultValue : value.toString().trim();
    }

    /**
     * Boolean Configuration 값을 읽으며 미입력 시 지정한 기본값을 반환한다.
     */
    private boolean getBooleanConfigurationSetting(String tableName, String settingName, boolean defaultValue) {
        Object value = unwrapConfigurationValue(getConfigurationSetting(tableName, settingName));
        return value == null || value.toString().isBlank()
                ? defaultValue
                : Boolean.parseBoolean(value.toString());
    }

    /**
     * Long Configuration 값을 읽으며 미입력 시 지정한 기본값을 반환한다.
     */
    private long getLongConfigurationSetting(String tableName, String settingName, long defaultValue) {
        Object value = unwrapConfigurationValue(getConfigurationSetting(tableName, settingName));
        if (value == null || value.toString().isBlank()) {
            return defaultValue;
        }

        long result = Long.parseLong(value.toString());
        if (result <= 0) {
            throw new IllegalArgumentException(tableName + "." + settingName + " must be greater than zero.");
        }
        return result;
    }

    /**
     * ThingWorx Primitive Wrapper이면 내부 Java 값을 꺼내고, 아니면 원래 객체를 반환한다.
     */
    private Object unwrapConfigurationValue(Object value) {
        return value instanceof IPrimitiveType<?, ?> primitive ? primitive.getValue() : value;
    }
}

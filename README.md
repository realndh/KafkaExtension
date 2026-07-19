# Kafka Extension for ThingWorx

This extension adds Kafka producer and consumer capabilities to ThingWorx through the `KafkaThing` Thing Template.

It provides:

- A shared Kafka connection configuration
- A synchronous JSON message producer
- An optional background consumer
- A `KafkaMessageReceived` ThingWorx event for every consumed Kafka record
- Connection testing and consumer lifecycle services

## Tested environment

| Component | Version |
|---|---:|
| ThingWorx Extension SDK | 10.1.1 |
| ThingWorx Platform | 10.1.1 |
| Java toolchain used by the project | 21 |
| Kafka client API used at compile time | 3.9.1 |

> The extension metadata currently declares ThingWorx `10.1.0` as the minimum supported version. The environment verified for this project is ThingWorx `10.1.1`.

> [!IMPORTANT]
> **ThingWorx `10.1.0` already includes the Kafka Client `3.9.1` JAR. Therefore, this dependency is required only at compile time and must not be packaged with the extension.**

This is reflected in `build.gradle` by declaring Kafka Client as a `compileOnly` dependency:

```groovy
// This version of the Kafka library already exists on the ThingWorx Server,
// so it is needed only at compile time.
compileOnly('org.apache.kafka:kafka-clients:3.9.1') {
    exclude group: 'org.slf4j', module: 'slf4j-api'
}
```

`compileOnly` places Kafka Client on the compilation classpath but excludes it from the generated extension package. `slf4j-api` is also excluded because ThingWorx provides its logging API at runtime.

## Installation and setup

1. Build the extension with `./gradlew build`.
2. Import the generated extension ZIP from `build/distributions` into ThingWorx Composer.
3. Create a Thing based on the `KafkaThing` Thing Template.
4. Open the Thing's **Configuration** page and complete the tables described below.
5. Click **Save**. ThingWorx Composer automatically restarts the Thing when its Configuration is saved, so no separate manual restart is required. The Kafka producer is then created lazily on the first `sendMessage` call and reused until the Thing stops or is restarted by a subsequent save.

## Configuration tables

All three tables contain a single row. Blank optional values are not passed to the Kafka client, allowing Kafka defaults to apply.

### KafkaConnection

Shared broker, authentication, TLS, network, and timeout settings used by the producer, consumer, connection test, and topic administration client.

| Setting | Friendly Name | Type | Default | Required | Description |
|---|---|---|---:|---|---|
| `bootstrap.servers` | Bootstrap Servers | STRING | `localhost:9092` | Yes | Comma-separated Kafka broker addresses in `host:port` form. Multiple bootstrap brokers improve initial connection availability; this list does not need to contain every broker. |
| `client.id` | Client ID | STRING | `client1` | No | Logical client name sent to Kafka and shown in broker logs and metrics. The producer, consumer, AdminClient, and connection test use this value. Use a name that identifies the Thing or application. |
| `security.protocol` | Security Protocol | STRING | `PLAINTEXT` | Yes for authenticated/TLS connections | Transport/security mode. Supported Kafka values are `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, and `SASL_SSL`. `SASL_PLAINTEXT` authenticates without encrypting traffic and should generally be limited to trusted test networks. |
| `sasl.mechanism` | SASL Mechanism | STRING | blank | Required when `security.protocol` is `SASL_PLAINTEXT` or `SASL_SSL` | Authentication mechanism. This extension supports `PLAIN`, `SCRAM-SHA-256`, and `SCRAM-SHA-512`. The value is case-insensitive and normalized to uppercase. |
| `sasl.username` | Username | STRING | blank | Required for SASL | Kafka login name. The extension generates `sasl.jaas.config` automatically from this value and the password. Line breaks are rejected; backslashes and double quotes are escaped. |
| `sasl.password` | Password | PASSWORD | blank | Required for SASL | Kafka login password. Stored as a ThingWorx PASSWORD field and used to generate the JAAS client configuration. |
| `ssl.truststore.location` | SSL Trust Store Location | STRING | blank | Environment-dependent | Absolute path, as visible to the ThingWorx server process, of the Java truststore containing the broker CA certificates. Normally needed for `SSL` and `SASL_SSL` when the CA is not already trusted by the JVM. |
| `ssl.truststore.password` | SSL Trust Store Password | PASSWORD | blank | Environment-dependent | Password for the truststore specified by `ssl.truststore.location`. |
| `ssl.keystore.location` | SSL Key Store Location | STRING | blank | Only for mutual TLS when required | Absolute server-side path to the Java keystore containing the client certificate and private key. |
| `ssl.keystore.password` | SSL Key Store Password | PASSWORD | blank | With an encrypted client keystore | Password used to open the keystore. |
| `ssl.key.password` | SSL Private Key Password | PASSWORD | blank | With an encrypted private key | Password protecting the private key inside the keystore. It may differ from the keystore password. |
| `request.timeout.ms` | Request Timeout | INTEGER | `30000` | No | Maximum time in milliseconds to wait for Kafka broker responses. It is also used as the timeout for `testConnection` metadata queries and automatic topic creation. The value must be greater than zero. |

SASL example:

| Setting | Value |
|---|---|
| `bootstrap.servers` | `kafka.example.com:9093` |
| `security.protocol` | `SASL_SSL` |
| `sasl.mechanism` | `SCRAM-SHA-512` |
| `sasl.username` | `thingworx-app` |
| `sasl.password` | the application's Kafka password |
| `ssl.truststore.location` | `/opt/thingworx/certs/kafka-truststore.jks` |
| `ssl.truststore.password` | the truststore password |

After saving the settings, run `testConnection`. It returns `true` when cluster metadata is retrieved within `request.timeout.ms`; it returns `false` and writes the exception to the ThingWorx log when validation or connection fails.

### KafkaProducer

Settings used by `sendMessage`.

| Setting | Friendly Name | Type | Default | Required | Description |
|---|---|---|---:|---|---|
| `topic` | Topic | STRING | blank | Yes for `sendMessage` | Destination topic for every message sent by this Thing. The service does not accept a topic argument. |
| `linger.ms` | Linger Time (ms) | INTEGER | `5` | No | Maximum batching delay in milliseconds. A higher value may improve throughput by allowing more records to share a batch, at the cost of additional latency. |
| `batch.size` | Batch Size (bytes) | INTEGER | `16384` | No | Maximum producer batch size in bytes for records sent to the same partition. This is a batching buffer limit, not a maximum individual Kafka message size. |
| `auto.create.topic` | Auto Create Topic | BOOLEAN | `true` | No | When enabled, the extension calls Kafka AdminClient before every send and requests creation of the configured topic using broker defaults. An already existing topic is treated as success. The Kafka user therefore needs topic-creation permission. Disable this in controlled production environments and provision the topic separately. |

The following producer properties are fixed by the implementation and are not editable in the Configuration Table:

| Property | Effective value | Purpose |
|---|---:|---|
| `key.serializer` / `value.serializer` | String serializers | Sends the optional key and JSON text as UTF-8 strings. |
| `compression.type` | `gzip` | Compresses produced record batches. |
| `enable.idempotence` | `true` | Prevents duplicate records caused by producer retries within an active producer session. |
| `acks` | `all` | Waits for all in-sync replicas required by Kafka before acknowledging a send. |
| `retries` | `2147483647` | Allows retries within the delivery timeout. |
| `delivery.timeout.ms` | `120000` | Caps the total time allowed for delivery attempts. |

### Connection examples by authentication and encryption mode

The security mode is configured in `KafkaConnection` and is shared by the producer, consumer, AdminClient, and connection test. Select a configuration based on whether the Kafka cluster requires authentication and transport encryption.

| Authentication | Encryption | `security.protocol` | Additional settings |
|---|---|---|---|
| No | No | `PLAINTEXT` | No authentication or SSL settings are required. |
| No | Yes (TLS) | `SSL` | Configure the truststore. Configure the keystore as well when the broker requires a client certificate. |
| Yes (SASL) | No | `SASL_PLAINTEXT` | Configure `sasl.mechanism`, `sasl.username`, and `sasl.password`. The SASL mechanism must match one enabled on the broker; use `PLAIN` with this project's Docker Kafka environment. `PLAIN` is the authentication mechanism, while `SASL_PLAINTEXT` means that TLS transport encryption is not used. Credentials and messages are therefore not protected by TLS. |
| Yes (SASL) | Yes (TLS) | `SASL_SSL` | Configure the SASL credentials and truststore. This is the recommended mode when username/password authentication is used in production. |

#### Example 1: no authentication and no encryption (`PLAINTEXT`)

Use this only when the broker exposes a PLAINTEXT listener, typically in an isolated local development environment.

| `KafkaConnection` setting | Example value |
|---|---|
| `bootstrap.servers` | `localhost:9092` |
| `client.id` | `thingworx-kafka-client` |
| `security.protocol` | `PLAINTEXT` |

Leave all SASL, truststore, and keystore fields blank.

#### Example 2: TLS encryption without username/password authentication (`SSL`)

Use this when the broker encrypts traffic with TLS. The truststore allows ThingWorx to verify the broker certificate.

| `KafkaConnection` setting | Example value |
|---|---|
| `bootstrap.servers` | `kafka.example.com:9093` |
| `client.id` | `thingworx-kafka-client` |
| `security.protocol` | `SSL` |
| `ssl.truststore.location` | `/opt/thingworx/certs/kafka-truststore.jks` |
| `ssl.truststore.password` | the truststore password |

If the broker requires mutual TLS (mTLS), also configure the following values:

| `KafkaConnection` setting | Example value |
|---|---|
| `ssl.keystore.location` | `/opt/thingworx/certs/kafka-client-keystore.jks` |
| `ssl.keystore.password` | the keystore password |
| `ssl.key.password` | the private-key password |

#### Example 3: SASL authentication without TLS encryption (`SASL_PLAINTEXT`)

This is useful for a trusted test network. Because TLS is not used, credentials and Kafka messages are not encrypted in transit.

| `KafkaConnection` setting | Example value |
|---|---|
| `bootstrap.servers` | `localhost:9092` |
| `client.id` | `thingworx-kafka-client` |
| `security.protocol` | `SASL_PLAINTEXT` |
| `sasl.mechanism` | `PLAIN` |
| `sasl.username` | `thingworx-app` |
| `sasl.password` | the application's Kafka password |

#### Example 4: SASL authentication with TLS encryption (`SASL_SSL`)

This mode authenticates the client and encrypts all Kafka traffic. The following example uses SCRAM authentication.

| `KafkaConnection` setting | Example value |
|---|---|
| `bootstrap.servers` | `kafka.example.com:9093` |
| `client.id` | `thingworx-kafka-client` |
| `security.protocol` | `SASL_SSL` |
| `sasl.mechanism` | `SCRAM-SHA-512` |
| `sasl.username` | `thingworx-app` |
| `sasl.password` | the application's Kafka password |
| `ssl.truststore.location` | `/opt/thingworx/certs/kafka-truststore.jks` |
| `ssl.truststore.password` | the truststore password |

After saving one of these configurations, run `testConnection` before starting the consumer. A `true` result confirms that the extension retrieved cluster metadata with the configured authentication and encryption settings.

### KafkaConsumer

Settings for the background consumer.

| Setting | Friendly Name | Type | Default | Required | Description |
|---|---|---|---:|---|---|
| `topic` | Topic | STRING | `demo` | Yes when starting the consumer | The single topic subscribed to by this Thing. |
| `group.id` | Consumer Group ID | STRING | `consumerGroup1` | Yes when starting the consumer | Kafka consumer-group identifier. Consumers with the same group ID share topic partitions; use different group IDs when each Thing must receive every record independently. |
| `auto.offset.reset` | Offset Reset Policy | STRING | `latest` | No | Behavior when the group has no valid committed offset: `earliest` reads from the oldest available record, `latest` starts with new records, and `none` raises an error. It does not override an existing committed offset. |
| `auto.start` | Auto Start | BOOLEAN | `false` | No | Starts the background consumer automatically when the Thing starts. Leave disabled to control it through `startConsumer`. |

The consumer uses String deserializers and the following fixed behavior:

- Poll timeout: 1,000 ms
- `enable.auto.commit=false`
- `max.poll.records=500`
- `max.poll.interval.ms=300000`
- Offsets are committed synchronously after all records returned by a poll have generated their ThingWorx events.
- A configuration, connection, deserialization, or event-processing error stops the consumer and is written to the ThingWorx log.

## `sendMessage` example

Configure `KafkaProducer.topic`, save the Thing, and invoke the service from a ThingWorx server-side JavaScript service:

| Parameter | Type | Required | Description |
|---|---|---|---|
| `key` | STRING | No | Kafka record key used by Kafka's partitioner. Records with the same key are normally sent to the same partition, preserving their order within that partition. Use a stable business identifier such as a device ID when related records must be processed in order. Omit the parameter or pass `undefined` for an unkeyed record; Kafka then selects a partition without using a key. The key is delivered as `eventData.key` to the consumer Subscription. |
| `message` | JSON | Yes | JSON payload to publish. The extension serializes the entire JSON object to a string by calling `message.toString()` and sends that string as the Kafka record value. No application-specific schema validation is performed. The consumer receives it as `eventData.message`, which can be converted back to an object with `JSON.parse`. The serialized size must remain within the message-size limits configured on the Kafka producer and broker. |

```javascript
var result = Things["MyKafkaThing"].sendMessage({
    key: "device-1001",
    message: {
        deviceId: "device-1001",
        temperature: 23.7,
        measuredAt: new Date().toISOString()
    }
});

logger.info("Kafka send result: " + result);
```

In this example, `device-1001` is used as the record key, so messages for the same device are normally routed to the same partition. The object assigned to `message` is serialized to JSON text before transmission.

The call waits for Kafka acknowledgement and returns a string such as:

```text
topic=telemetry, partition=1, offset=42
```

## Consumer example

1. Set `KafkaConsumer.topic` and `KafkaConsumer.group.id`.
2. Create a ThingWorx Subscription whose source is `MyKafkaThing` and whose event is `KafkaMessageReceived`.
3. Use the event payload in the Subscription script:

```javascript
let data = events["Me_KafkaMessageReceived"].eventData;

logger.warn("KafkaMessageReceived");
logger.warn("| topic=" + data.topic);
logger.warn("| partition=" + data.partition);
logger.warn("| offset=" + data.offset);
logger.warn("| key=" + data.key);
logger.warn("| timestamp=" + data.timestamp);
logger.warn("| payload=" + data.message);

let payload = JSON.parse(data.message);
```

4. In ThingWorx Composer, open `MyKafkaThing`, go to **Services**, and execute `startConsumer`. Execute `isConsumerRunning` to check its current state. If needed, the same services can also be called from a ThingWorx server-side JavaScript service:

```javascript
var started = Things["MyKafkaThing"].startConsumer();
var running = Things["MyKafkaThing"].isConsumerRunning();

logger.info("Consumer started=" + started + ", running=" + running);
```

5. To stop the consumer, execute `stopConsumer` directly from the Thing's **Services** page or call it from a JavaScript service:

```javascript
var stopped = Things["MyKafkaThing"].stopConsumer();
logger.info("Consumer stopped=" + stopped);
```

`startConsumer` returns `false` if it is already running. `stopConsumer` returns `false` if there is no running consumer. If `auto.start` is enabled, the explicit start call is unnecessary after the Thing starts.

### `KafkaMessageReceived` event payload

The event uses `KafkaMessageReceivedDataShape`.

| Field | Type | Description |
|---|---|---|
| `topic` | STRING | Source Kafka topic. |
| `partition` | INTEGER | Partition containing the record. |
| `offset` | LONG | Record offset within that partition. |
| `key` | STRING | Record key, or null when no key was supplied. |
| `message` | STRING | Deserialized record value. Messages created by `sendMessage` contain JSON text, so parse this field before accessing its members. |
| `timestamp` | DATETIME | Timestamp stored in the Kafka record. |

## Operational notes

- One `KafkaThing` connects to one Kafka cluster and has one producer topic and one consumer topic. Create additional Things for different clusters or independent configurations.
- When Configuration values are changed and **Save** is clicked in ThingWorx Composer, ThingWorx automatically restarts that Thing. During shutdown, the extension stops the Consumer and flushes and closes the existing Producer. After the Thing starts again, `auto.start=true` starts a new Consumer with the updated settings; otherwise, execute `startConsumer` when needed. The Producer is created lazily with the updated settings on the next `sendMessage` call. No additional manual Thing restart is required after saving in Composer.
- `sendMessage` is synchronous from the ThingWorx caller's perspective. Slow broker acknowledgement or topic administration therefore increases service response time.
- The consumer runs in a daemon thread and is closed when the Thing stops.

# ThingWorx용 Kafka Extension

이 Extension은 `KafkaThing` Thing Template을 통해 ThingWorx에 Kafka Producer/Consumer 기능을 제공합니다.

주요 기능은 다음과 같습니다.

- Producer와 Consumer가 공유하는 Kafka 연결 설정
- JSON 메시지 동기 전송
- 백그라운드 Consumer의 선택적 실행
- Kafka 레코드 수신 시 `KafkaMessageReceived` ThingWorx 이벤트 발생
- 연결 테스트 및 Consumer 시작/중지/상태 확인 서비스

## 테스트 환경

| 구성 요소 | 버전 |
|---|---:|
| ThingWorx Extension SDK | 10.1.1 |
| ThingWorx Platform | 10.1.1 |
| 프로젝트 Java Toolchain | 21 |
| 컴파일 시 사용하는 Kafka Client API | 3.9.1 |

> Extension metadata에는 최소 지원 ThingWorx 버전이 `10.1.0`으로 선언되어 있으며, 이 프로젝트를 실제 확인한 환경은 ThingWorx `10.1.1`입니다.

> [!IMPORTANT]
> **ThingWorx `10.1.0`에는 Kafka Client `3.9.1` JAR가 이미 포함되어 있습니다. 따라서 이 의존성은 컴파일할 때만 필요하며 Extension 패키지에는 포함하지 않아야 합니다.**

이 사항은 `build.gradle`에서 Kafka Client를 `compileOnly` 의존성으로 선언하여 반영합니다.

```groovy
// 이 버전의 Kafka 라이브러리는 ThingWorx Server에 이미 존재하므로
// 컴파일할 때만 필요합니다.
compileOnly('org.apache.kafka:kafka-clients:3.9.1') {
    exclude group: 'org.slf4j', module: 'slf4j-api'
}
```

`compileOnly`는 컴파일 Classpath에는 Kafka Client를 추가하지만 생성되는 Extension 패키지에는 포함하지 않습니다. `slf4j-api` 역시 ThingWorx가 Runtime에 제공하므로 제외합니다.

## 설치 및 기본 설정

1. `./gradlew build` 명령으로 Extension을 빌드합니다.
2. `build/distributions`에 생성된 Extension ZIP을 ThingWorx Composer에서 Import합니다.
3. `KafkaThing` Thing Template을 상속하는 Thing을 생성합니다.
4. 생성한 Thing의 **Configuration** 화면에서 아래 세 Configuration Table을 설정합니다.
5. **Save**를 클릭합니다. ThingWorx Composer에서 Configuration을 저장하면 해당 Thing이 자동으로 재시작되므로 별도로 수동 재시작할 필요가 없습니다. 이후 Producer는 첫 `sendMessage` 호출 시 생성되고 Thing이 정지하거나 다음 Configuration 저장으로 재시작될 때까지 재사용됩니다.

## Configuration Table 상세 설명

세 Configuration Table은 모두 단일 행으로 구성됩니다. 선택값이 비어 있으면 해당 속성을 Kafka Client에 전달하지 않으므로 Kafka 기본값이 적용됩니다.

### KafkaConnection

Producer, Consumer, 연결 테스트, Topic 관리용 AdminClient가 공유하는 Broker, 인증, TLS, 네트워크 및 Timeout 설정입니다.

| 설정값 | Friendly Name | 타입 | 기본값 | 필수 여부 | 상세 설명 |
|---|---|---|---:|---|---|
| `bootstrap.servers` | Bootstrap Servers | STRING | `localhost:9092` | 필수 | Kafka Broker 주소를 `host:port` 형식으로 입력합니다. 여러 주소는 쉼표로 구분합니다. 초기 접속 가용성을 위해 여러 Broker를 입력할 수 있으며 모든 Broker를 나열할 필요는 없습니다. |
| `client.id` | Client ID | STRING | `client1` | 선택 | Kafka에 전달되어 Broker 로그와 Metric에서 Client를 구분하는 이름입니다. Producer, Consumer, AdminClient 및 연결 테스트에 공통 적용됩니다. Thing 또는 애플리케이션을 식별할 수 있는 이름을 권장합니다. |
| `security.protocol` | Security Protocol | STRING | `PLAINTEXT` | 인증/TLS 사용 시 필수 | 전송 및 보안 방식을 지정합니다. Kafka의 `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`을 사용할 수 있습니다. `SASL_PLAINTEXT`는 인증하지만 통신을 암호화하지 않으므로 일반적으로 신뢰할 수 있는 테스트 망에서만 사용해야 합니다. |
| `sasl.mechanism` | SASL Mechanism | STRING | 빈 값 | SASL 사용 시 필수 | `security.protocol`이 `SASL_PLAINTEXT` 또는 `SASL_SSL`일 때 사용할 인증 방식입니다. 이 Extension은 `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`를 지원합니다. 대소문자를 구분하지 않고 내부에서 대문자로 변환합니다. |
| `sasl.username` | Username | STRING | 빈 값 | SASL 사용 시 필수 | Kafka 인증 사용자명입니다. Extension이 이 값과 Password를 사용해 `sasl.jaas.config`를 자동 생성합니다. 개행 문자는 허용하지 않으며 역슬래시와 큰따옴표는 Escape 처리합니다. |
| `sasl.password` | Password | PASSWORD | 빈 값 | SASL 사용 시 필수 | Kafka 인증 비밀번호입니다. ThingWorx PASSWORD 타입으로 저장되며 JAAS Client 설정 생성에 사용됩니다. |
| `ssl.truststore.location` | SSL Trust Store Location | STRING | 빈 값 | 환경에 따라 필수 | Broker 인증서의 CA를 포함하는 Java Truststore의 절대 경로입니다. ThingWorx 서버 프로세스에서 접근할 수 있는 경로여야 합니다. JVM이 해당 CA를 이미 신뢰하지 않는 경우 `SSL` 및 `SASL_SSL` 연결에 일반적으로 필요합니다. |
| `ssl.truststore.password` | SSL Trust Store Password | PASSWORD | 빈 값 | 환경에 따라 필수 | `ssl.truststore.location`에 지정한 Truststore의 비밀번호입니다. |
| `ssl.keystore.location` | SSL Key Store Location | STRING | 빈 값 | 상호 TLS 사용 시 필수 | Client 인증서와 Private Key가 들어 있는 Java Keystore의 서버 측 절대 경로입니다. Broker가 Client 인증서를 요구할 때 설정합니다. |
| `ssl.keystore.password` | SSL Key Store Password | PASSWORD | 빈 값 | 암호화된 Keystore 사용 시 필수 | Keystore를 열 때 사용하는 비밀번호입니다. |
| `ssl.key.password` | SSL Private Key Password | PASSWORD | 빈 값 | 암호화된 Private Key 사용 시 필수 | Keystore 내부 Private Key를 보호하는 비밀번호입니다. Keystore 비밀번호와 다를 수 있습니다. |
| `request.timeout.ms` | Request Timeout | INTEGER | `30000` | 선택 | Kafka Broker 응답을 기다리는 최대 시간(밀리초)입니다. `testConnection`의 Metadata 조회와 Topic 자동 생성의 Timeout으로도 사용합니다. 0보다 커야 합니다. |

SASL 설정 예시는 다음과 같습니다.

| 설정값 | 값 |
|---|---|
| `bootstrap.servers` | `kafka.example.com:9093` |
| `security.protocol` | `SASL_SSL` |
| `sasl.mechanism` | `SCRAM-SHA-512` |
| `sasl.username` | `thingworx-app` |
| `sasl.password` | 애플리케이션용 Kafka 비밀번호 |
| `ssl.truststore.location` | `/opt/thingworx/certs/kafka-truststore.jks` |
| `ssl.truststore.password` | Truststore 비밀번호 |

설정을 저장한 뒤 `testConnection` 서비스를 실행할 수 있습니다. `request.timeout.ms` 안에 Cluster Metadata를 조회하면 `true`를 반환합니다. 설정 검증 또는 접속에 실패하면 `false`를 반환하고 ThingWorx 로그에 예외를 기록합니다.

### KafkaProducer

`sendMessage` 서비스가 사용하는 설정입니다.

| 설정값 | Friendly Name | 타입 | 기본값 | 필수 여부 | 상세 설명 |
|---|---|---|---:|---|---|
| `topic` | Topic | STRING | 빈 값 | `sendMessage` 사용 시 필수 | 이 Thing이 메시지를 전송할 대상 Topic입니다. `sendMessage`에는 Topic 입력 Parameter가 없으므로 모든 메시지가 이 설정의 Topic으로 전송됩니다. |
| `linger.ms` | Linger Time (ms) | INTEGER | `5` | 선택 | 같은 Partition으로 보낼 레코드를 Batch로 묶기 위해 대기할 수 있는 최대 시간(밀리초)입니다. 값을 늘리면 처리량이 좋아질 수 있지만 전송 지연도 증가할 수 있습니다. |
| `batch.size` | Batch Size (bytes) | INTEGER | `16384` | 선택 | 같은 Partition의 레코드를 모으는 Producer Batch의 최대 크기(Byte)입니다. 개별 Kafka 메시지의 최대 크기를 의미하지는 않습니다. |
| `auto.create.topic` | Auto Create Topic | BOOLEAN | `true` | 선택 | 활성화하면 매 전송 전에 AdminClient로 설정된 Topic 생성을 요청합니다. 이미 존재하는 Topic은 정상으로 처리합니다. Kafka 사용자에게 Topic 생성 권한이 필요합니다. 운영 환경에서는 비활성화하고 Topic을 별도로 생성하는 것을 권장합니다. |

다음 Producer 속성은 코드에 고정되어 Configuration Table에서 변경할 수 없습니다.

| 속성 | 적용값 | 설명 |
|---|---:|---|
| `key.serializer` / `value.serializer` | String Serializer | 선택적인 Key와 JSON 문자열을 UTF-8 문자열로 전송합니다. |
| `compression.type` | `gzip` | 전송하는 Record Batch를 압축합니다. |
| `enable.idempotence` | `true` | 실행 중인 Producer Session에서 Retry로 인한 중복 레코드를 방지합니다. |
| `acks` | `all` | Kafka가 요구하는 모든 In-Sync Replica의 확인을 기다립니다. |
| `retries` | `2147483647` | Delivery Timeout 범위 안에서 재시도를 허용합니다. |
| `delivery.timeout.ms` | `120000` | 전송 재시도에 사용할 수 있는 전체 시간을 제한합니다. |

### 인증 및 암호화 방식별 연결 설정 예시

보안 방식은 `KafkaConnection`에서 설정하며 Producer, Consumer, AdminClient 및 연결 테스트에 공통 적용됩니다. Kafka Cluster가 인증과 통신 암호화를 요구하는지에 따라 다음과 같이 설정합니다.

| 인증 | 통신 암호화 | `security.protocol` | 추가 설정 |
|---|---|---|---|
| 사용 안 함 | 사용 안 함 | `PLAINTEXT` | 인증 및 SSL 관련 설정이 필요하지 않습니다. |
| 사용 안 함 | TLS 사용 | `SSL` | Truststore를 설정합니다. Broker가 Client 인증서를 요구하면 Keystore도 설정합니다. |
| SASL 인증 | 사용 안 함 | `SASL_PLAINTEXT` | `sasl.mechanism`, `sasl.username`, `sasl.password`를 설정합니다. SASL Mechanism은 Broker에 활성화된 인증 방식과 일치해야 하며, 이 프로젝트의 Docker Kafka 환경에서는 `PLAIN`을 지정합니다. `PLAIN`은 인증 방식이고 `SASL_PLAINTEXT`는 TLS 통신 암호화를 사용하지 않는다는 의미이므로 인증정보와 메시지는 TLS로 보호되지 않습니다. |
| SASL 인증 | TLS 사용 | `SASL_SSL` | SASL 인증정보와 Truststore를 설정합니다. 운영 환경에서 사용자명/비밀번호 인증을 사용할 때 권장하는 방식입니다. |

#### 예시 1: 인증 및 암호화를 사용하지 않는 경우 (`PLAINTEXT`)

Broker가 PLAINTEXT Listener를 제공할 때 사용합니다. 일반적으로 외부에서 접근할 수 없는 로컬 개발 환경에서만 사용하는 것이 좋습니다.

| `KafkaConnection` 설정값 | 입력 예시 |
|---|---|
| `bootstrap.servers` | `localhost:9092` |
| `client.id` | `thingworx-kafka-client` |
| `security.protocol` | `PLAINTEXT` |

SASL, Truststore 및 Keystore 관련 설정은 모두 비워 둡니다.

#### 예시 2: 인증 없이 TLS 암호화만 사용하는 경우 (`SSL`)

Broker가 TLS로 통신을 암호화할 때 사용합니다. Truststore를 통해 ThingWorx가 Broker 인증서를 검증할 수 있습니다.

| `KafkaConnection` 설정값 | 입력 예시 |
|---|---|
| `bootstrap.servers` | `kafka.example.com:9093` |
| `client.id` | `thingworx-kafka-client` |
| `security.protocol` | `SSL` |
| `ssl.truststore.location` | `/opt/thingworx/certs/kafka-truststore.jks` |
| `ssl.truststore.password` | Truststore 비밀번호 |

Broker가 상호 TLS(mTLS)로 Client 인증서까지 요구한다면 다음 값도 설정합니다.

| `KafkaConnection` 설정값 | 입력 예시 |
|---|---|
| `ssl.keystore.location` | `/opt/thingworx/certs/kafka-client-keystore.jks` |
| `ssl.keystore.password` | Keystore 비밀번호 |
| `ssl.key.password` | Private Key 비밀번호 |

#### 예시 3: TLS 암호화 없이 SASL 인증만 사용하는 경우 (`SASL_PLAINTEXT`)

신뢰할 수 있는 테스트 네트워크에서 사용할 수 있습니다. TLS를 사용하지 않으므로 인증정보와 Kafka 메시지가 전송 구간에서 암호화되지 않습니다.

| `KafkaConnection` 설정값 | 입력 예시 |
|---|---|
| `bootstrap.servers` | `localhost:9092` |
| `client.id` | `thingworx-kafka-client` |
| `security.protocol` | `SASL_PLAINTEXT` |
| `sasl.mechanism` | `PLAIN` |
| `sasl.username` | `thingworx-app` |
| `sasl.password` | 애플리케이션용 Kafka 비밀번호 |

#### 예시 4: SASL 인증과 TLS 암호화를 모두 사용하는 경우 (`SASL_SSL`)

Client를 인증하면서 모든 Kafka 통신을 암호화합니다. 다음은 SCRAM 인증을 사용하는 예시입니다.

| `KafkaConnection` 설정값 | 입력 예시 |
|---|---|
| `bootstrap.servers` | `kafka.example.com:9093` |
| `client.id` | `thingworx-kafka-client` |
| `security.protocol` | `SASL_SSL` |
| `sasl.mechanism` | `SCRAM-SHA-512` |
| `sasl.username` | `thingworx-app` |
| `sasl.password` | 애플리케이션용 Kafka 비밀번호 |
| `ssl.truststore.location` | `/opt/thingworx/certs/kafka-truststore.jks` |
| `ssl.truststore.password` | Truststore 비밀번호 |

위 설정 중 하나를 저장한 후 Consumer를 시작하기 전에 `testConnection` 서비스를 실행하십시오. 결과가 `true`이면 설정한 인증 및 암호화 방식으로 Cluster Metadata를 정상 조회한 것입니다.

### KafkaConsumer

백그라운드 Consumer 설정입니다.

| 설정값 | Friendly Name | 타입 | 기본값 | 필수 여부 | 상세 설명 |
|---|---|---|---:|---|---|
| `topic` | Topic | STRING | `demo` | Consumer 시작 시 필수 | 이 Thing이 구독하는 단일 Topic입니다. |
| `group.id` | Consumer Group ID | STRING | `consumerGroup1` | Consumer 시작 시 필수 | Kafka Consumer Group 식별자입니다. 같은 Group ID를 사용하는 Consumer는 Topic Partition을 나누어 처리합니다. 여러 Thing이 모든 메시지를 각각 받아야 한다면 서로 다른 Group ID를 사용해야 합니다. |
| `auto.offset.reset` | Offset Reset Policy | STRING | `latest` | 선택 | Group에 유효한 Commit Offset이 없을 때의 동작입니다. `earliest`는 보관 중인 가장 오래된 레코드부터, `latest`는 새로 들어오는 레코드부터 읽으며 `none`은 오류를 발생시킵니다. 이미 Commit된 Offset이 있으면 이 설정으로 덮어쓰지 않습니다. |
| `auto.start` | Auto Start | BOOLEAN | `false` | 선택 | Thing이 시작될 때 백그라운드 Consumer도 자동 시작합니다. `startConsumer` 서비스로 직접 제어하려면 비활성화합니다. |

Consumer에는 String Deserializer가 사용되며 다음 동작이 코드에 고정되어 있습니다.

- Poll Timeout: 1,000ms
- `enable.auto.commit=false`
- `max.poll.records=500`
- `max.poll.interval.ms=300000`
- 한 번의 Poll로 받은 모든 레코드에 대해 ThingWorx 이벤트를 발생시킨 뒤 Offset을 동기 Commit합니다.
- 설정, 연결, 역직렬화 또는 이벤트 처리 중 오류가 발생하면 무한 오류 반복을 방지하기 위해 Consumer를 중지하고 ThingWorx 로그에 예외를 기록합니다.

## `sendMessage` 사용 예시

`KafkaProducer.topic`을 설정하고 Thing을 저장한 뒤 ThingWorx 서버 측 JavaScript Service에서 다음과 같이 호출합니다.

| Parameter | 타입 | 필수 여부 | 상세 설명 |
|---|---|---|---|
| `key` | STRING | 선택 | Kafka Partitioner가 Partition을 선택할 때 사용하는 Record Key입니다. 같은 Key를 가진 레코드는 일반적으로 같은 Partition으로 전송되므로 해당 Partition 안에서 순서를 유지할 수 있습니다. 관련 메시지를 순서대로 처리해야 한다면 Device ID와 같이 변하지 않는 업무 식별자를 사용합니다. Key가 필요 없으면 Parameter를 생략하거나 `undefined`를 전달합니다. 이 경우 Kafka가 Key를 사용하지 않고 Partition을 선택합니다. Consumer Subscription에서는 `eventData.key`로 전달됩니다. |
| `message` | JSON | 필수 | Kafka로 전송할 JSON Payload입니다. Extension은 전체 JSON Object에 `message.toString()`을 호출해 문자열로 직렬화한 뒤 Kafka Record Value로 전송합니다. 애플리케이션별 Schema 검증은 수행하지 않습니다. Consumer에서는 `eventData.message` 문자열로 수신하며 `JSON.parse`로 다시 Object로 변환할 수 있습니다. 직렬화된 메시지 크기는 Kafka Producer와 Broker에 설정된 메시지 크기 제한을 초과하지 않아야 합니다. |

```javascript
var result = Things["MyKafkaThing"].sendMessage({
    key: "device-1001",
    message: {
        deviceId: "device-1001",
        temperature: 23.7,
        measuredAt: new Date().toISOString()
    }
});

logger.info("Kafka 전송 결과: " + result);
```

위 예시에서는 `device-1001`을 Record Key로 사용하므로 같은 Device의 메시지는 일반적으로 같은 Partition으로 전송됩니다. `message`에 입력한 Object는 전송 전에 JSON 문자열로 직렬화됩니다.

서비스는 Kafka의 ACK를 기다린 뒤 다음과 같은 문자열을 반환합니다.

```text
topic=telemetry, partition=1, offset=42
```

## Consumer 기능 사용 예시

1. `KafkaConsumer.topic`과 `KafkaConsumer.group.id`를 설정합니다.
2. `MyKafkaThing`을 Source로 하고 `KafkaMessageReceived`를 Event로 하는 ThingWorx Subscription을 생성합니다.
3. Subscription Script에서 다음과 같이 이벤트 값을 처리합니다.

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

4. ThingWorx Composer에서 `MyKafkaThing`을 열고 **Services** 화면의 `startConsumer` 서비스를 실행합니다. 현재 실행 상태는 `isConsumerRunning` 서비스를 실행하여 확인합니다. 필요한 경우 ThingWorx 서버 측 JavaScript Service에서도 다음과 같이 호출할 수 있습니다.

```javascript
var started = Things["MyKafkaThing"].startConsumer();
var running = Things["MyKafkaThing"].isConsumerRunning();

logger.info("Consumer started=" + started + ", running=" + running);
```

5. Consumer를 중지하려면 해당 Thing의 **Services** 화면에서 `stopConsumer`를 직접 실행하거나 JavaScript Service에서 다음과 같이 호출합니다.

```javascript
var stopped = Things["MyKafkaThing"].stopConsumer();
logger.info("Consumer stopped=" + stopped);
```

이미 실행 중이면 `startConsumer`는 `false`를 반환하고, 실행 중인 Consumer가 없으면 `stopConsumer`는 `false`를 반환합니다. `auto.start`가 활성화되어 있으면 Thing 시작 후 `startConsumer`를 따로 호출할 필요가 없습니다.

### `KafkaMessageReceived` 이벤트 값

이 이벤트는 `KafkaMessageReceivedDataShape`을 사용합니다.

| 필드 | 타입 | 설명 |
|---|---|---|
| `topic` | STRING | 레코드를 수신한 Kafka Topic입니다. |
| `partition` | INTEGER | 레코드가 저장된 Partition입니다. |
| `offset` | LONG | 해당 Partition 안에서의 Record Offset입니다. |
| `key` | STRING | Record Key입니다. Key가 없으면 null입니다. |
| `message` | STRING | String으로 역직렬화한 Record Value입니다. `sendMessage`로 전송한 메시지는 JSON 문자열이므로 각 항목을 사용하기 전에 Parsing해야 합니다. |
| `timestamp` | DATETIME | Kafka Record에 저장된 Timestamp입니다. |

## 운영 시 참고사항

- 하나의 `KafkaThing`은 하나의 Kafka Cluster에 연결하며 Producer Topic 하나와 Consumer Topic 하나를 사용합니다. 다른 Cluster 또는 독립된 설정이 필요하면 Thing을 추가로 생성합니다.
- ThingWorx Composer에서 Configuration 값을 변경하고 **Save**를 클릭하면 ThingWorx가 해당 Thing을 자동으로 재시작합니다. Thing이 중지되는 과정에서 Extension은 Consumer를 중지하고 기존 Producer의 대기 메시지를 처리한 뒤 연결을 종료합니다. Thing이 다시 시작되면 `auto.start=true`인 경우 변경된 설정으로 새 Consumer가 자동 시작되며, `false`인 경우 필요할 때 `startConsumer`를 실행합니다. Producer는 다음 `sendMessage` 호출 시 변경된 설정으로 새로 생성됩니다. 따라서 Composer에서 저장한 후 Thing을 별도로 수동 재시작할 필요가 없습니다.
- `sendMessage`는 ThingWorx 호출자 기준 동기 방식입니다. Broker ACK 또는 Topic 관리가 느리면 Service 응답 시간도 늘어납니다.
- Consumer는 Daemon Thread에서 실행되며 Thing이 정지할 때 함께 종료됩니다.

Apache Kafka & Spring Cloud Streams Masterclass
An end-to-end guide on building robust, event-driven architectures using Apache Kafka, Spring Boot, and Spring Cloud Streams. This repository covers everything from fundamental Kafka architecture and CLI management to production-grade data serialization (JSON) and stateless streaming paradigms.

🛠 Prerequisites
Before starting, ensure you have the following installed on your local development machine:

Java 17+ (or Java 21)

Docker & Docker Desktop (for containerized infrastructure setup)

IntelliJ IDEA (or your preferred IDE)

Postman (for testing REST API contract triggers)

🏗 Infrastructure Setup (Docker Compose)
The tutorial covers starting standalone Kafka and Zookeeper instances using raw Docker strings. For a stable environment, execute the following commands in your shell to pull and launch the required Confluent container images:

Bash
# Step 1: Spin up Zookeeper
docker run -d \
  --name zookeeper \
  -p 2181:2181 \
  -e ZOOKEEPER_CLIENT_PORT=2181 \
  -e ZOOKEEPER_TICK_TIME=2000 \
  confluentinc/cp-zookeeper:latest

# Step 2: Spin up Apache Kafka broker bound to Zookeeper
docker run -d \
  --name kafka \
  -p 9092:9092 \
  --link zookeeper:zookeeper \
  -e KAFKA_BROKER_ID=1 \
  -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  confluentinc/cp-kafka:latest
💻 Part 1: Apache Kafka Native CLI Mastery
Interact directly with the running Kafka container shell to manage raw primitives (topics, producers, consumers, partitions).

Bash
# Exec into your running Kafka container interactive terminal
docker exec -it kafka bash

# 1. Create a segregated Topic with 3 execution partitions
kafka-topics --create --topic my-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# 2. List active server topics
kafka-topics --list --bootstrap-server localhost:9092

# 3. Describe meta-structures and partition maps
kafka-topics --describe --topic my-topic --bootstrap-server localhost:9092

# 4. Initialize an Interactive Console Producer with Routing Keys
kafka-console-producer --topic my-topic --bootstrap-server localhost:9092 --property parse.key=true --property key.separator=:
# Usage inside terminal shell -> user1:Hello Kafka Broker!

# 5. Connect an Interactive Consumer tied to a distinct Consumer Group
kafka-console-consumer --topic my-topic --bootstrap-server localhost:9092 --group my-group --from-beginning --property print.partition=true

# 6. Check Consumer Group Assignment Offsets and Lag
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group my-group
☕ Part 2: Native Spring Boot Architecture (Broker Specific APIs)
This component builds a classic asynchronous system utilizing the core Spring for Apache Kafka dependency (spring-kafka).

📦 Dependencies (pom.xml)
XML
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka</artifactId>
    </dependency>
</dependencies>
⚙ Configuration (application.yml)
YAML
spring:
  application:
    name: kafka-native-service
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      properties:
        spring.json.add.type.headers: false
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      group-id: tracking-consumer-group
      properties:
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
        spring.json.trusted.packages: "*"
        spring.json.value.default.type: com.demo.model.RiderLocation
🚀 Core Java Elements
Producer System
Java
@RestController
@RequestMapping("/api")
public class KafkaProducerController {

    private final KafkaTemplate<String, RiderLocation> kafkaTemplate;

    public KafkaProducerController(KafkaTemplate<String, RiderLocation> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/send")
    public String publishLocation(@RequestParam String riderId) {
        RiderLocation location = new RiderLocation(riderId, 28.61, 77.23);
        kafkaTemplate.send("my-topic", riderId, location);
        return "Dispatched Event payload safely.";
    }
}
Consumer System
Java
@Component
public class KafkaLocationConsumer {

    @KafkaListener(topics = "my-topic", groupId = "tracking-consumer-group")
    public void consumeEvent(RiderLocation message) {
        System.out.printf("Event received -> ID: %s | Latitude: %s\n", 
                message.getRiderId(), message.getLatitude());
    }
}
☁ Part 3: Modern Functional Design with Spring Cloud Streams
This ecosystem layer moves away from platform-dependent templates by applying Java functional programming interfaces (Supplier, Consumer, Function) wrapped safely in Spring Cloud Binders.

If you decide to migrate your microservices layout from Kafka to RabbitMQ or Amazon Kinesis later, you only need to swap the driver libraries inside your configurations—without modifying any core Java source code blocks.

📦 Stream Dependencies (pom.xml)
XML
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>org.springframework.cloud</groupId>
            <artifactId>spring-cloud-dependencies</artifactId>
            <version>2023.0.3</version> <!-- Match your Spring Boot compatibility matrix -->
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>

<dependencies>
    <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-stream</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-stream-binder-kafka</artifactId>
    </dependency>
</dependencies>
⚙ Declarative Binder Bindings (application.yml)
YAML
spring:
  cloud:
    function:
      definition: sendRiderLocation;processRiderStatus
    stream:
      poller:
        fixed-delay: 5000  # Poll/Dispatch interval matching Supplier execution schedules
      bindings:
        sendRiderLocation-out-0:
          destination: location-topic
          content-type: application/json
        processRiderStatus-in-0:
          destination: status-topic
          group: pipeline-status-group
      kafka:
        binder:
          brokers: localhost:9092
🚀 Functional Source Code Implementations
Java
@Configuration
public class StreamEcosystemBindings {

    // 1. Supplier: Creates a continuous data production loop driven by custom intervals
    @Bean
    public Supplier<RiderLocation> sendRiderLocation() {
        return () -> {
            String randomId = "Rider-" + new Random().nextInt(100);
            return new RiderLocation(randomId, 16.7, 88.2);
        };
    }

    // 2. Consumer: Sink model that abstracts out manual @KafkaListener boilerplate components
    @Bean
    public Consumer<String> processRiderStatus() {
        return status -> {
            System.out.println("Processing Pipeline Ingestion Stream State -> " + status);
        };
    }
}
🏁 Key Architecture Highlights Covered
Load Balance Strategies via Consumer Groups: Run parallel application layout tasks on different system ports (8081 & 9091) using exact identical groups to watch individual traffic balancing live via the logging monitor logs.

Partition Affinity Hashing: Dynamically changing payload keys (e.g., using random tracking string hashes) directly triggers internal index maps to balance data evenly across target partitions rather than bottlenecks on Partition-0.

Deserialization Fallback Handling: Configuring standard ErrorHandlingDeserializer hooks prevents corrupt payloads from freezing internal network workers and stalling downstream tasks.

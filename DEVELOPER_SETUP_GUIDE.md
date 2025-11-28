# Portfolio Management System - Developer Setup Guide

## Table of Contents
1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Prerequisites](#prerequisites)
4. [Project Structure](#project-structure)
5. [Technology Stack](#technology-stack)
6. [Development Environment Setup](#development-environment-setup)
7. [Creating a New Microservice](#creating-a-new-microservice)
8. [Transactional Outbox Pattern Implementation](#transactional-outbox-pattern-implementation)
9. [Docker Configuration](#docker-configuration)
10. [Kafka Configuration](#kafka-configuration)
11. [Database Schema Guidelines](#database-schema-guidelines)
12. [Testing Your Service](#testing-your-service)
13. [Deployment](#deployment)
14. [Troubleshooting](#troubleshooting)
15. [Best Practices](#best-practices)

---

## Overview

This Portfolio Management System (PMS) is a microservices-based application that uses the **Transactional Outbox Pattern** to ensure reliable message delivery between services. The system processes financial trades with FIFO (First-In-First-Out) lot matching and real-time portfolio state management.

### Key Features
- **Transactional Outbox Pattern**: Ensures atomic database writes and message publishing
- **KRaft Kafka**: Modern Kafka without ZooKeeper dependency
- **FIFO Lot Matching**: Accurate cost basis tracking for securities
- **Event-Driven Architecture**: Loose coupling between services
- **Docker-based Deployment**: Consistent environments across development and production

---

## Architecture

### System Components

```
┌─────────────────┐         ┌──────────────────┐         ┌─────────────────┐
│                 │         │                  │         │                 │
│  Ingestion      │────────▶│  Kafka (KRaft)   │────────▶│  Core Service   │
│  Service        │         │  - enriched-     │         │  (Processing)   │
│  (REST API)     │         │    trades topic  │         │                 │
│                 │         │  - pms-events    │         │                 │
└─────────────────┘         │    topic         │         └─────────────────┘
        │                   └──────────────────┘                  │
        │                                                          │
        │                   ┌──────────────────┐                 │
        └──────────────────▶│   PostgreSQL     │◀────────────────┘
                            │   (Shared DB)    │
                            │  - Audit Logs    │
                            │  - Outbox Events │
                            │  - Transactions  │
                            │  - Lots          │
                            │  - Positions     │
                            └──────────────────┘
```

### Data Flow

1. **Ingestion Service** receives trade requests via REST API
2. Validates and saves to `trade_audit_log` + `outbox_events` in **single transaction**
3. **Outbox Poller** (scheduled task) reads unprocessed events from outbox
4. Publishes events to Kafka `enriched-trades` topic
5. Marks outbox events as processed
6. **Core Service Consumer** consumes from `enriched-trades` topic
7. Processes trade using FIFO lot matching logic
8. Saves transaction + lot + position updates + `core_outbox_events` in **single transaction**
9. **Core Outbox Poller** publishes portfolio state to `pms-events` topic
10. External systems consume portfolio state changes from `pms-events`

---

## Prerequisites

### Required Software

| Software | Version | Purpose |
|----------|---------|---------|
| **Java JDK** | 21+ | Application runtime |
| **Maven** | 3.9.9+ | Build tool |
| **Docker** | 20.10+ | Container runtime |
| **Docker Compose** | 2.0+ | Multi-container orchestration |
| **Git** | 2.30+ | Version control |
| **IDE** | IntelliJ IDEA / VS Code | Development environment |
| **curl** or **Postman** | Latest | API testing |

### Verify Installation

```bash
# Check Java version
java -version

# Check Maven version
mvn -version

# Check Docker version
docker --version
docker-compose --version

# Check Git version
git --version
```

---

## Project Structure

```
kafka-demo/
├── docker-compose.yaml                 # Multi-service orchestration
├── init.sh                            # Initialize Kafka topics
├── stop.sh                            # Stop all services
├── restart.sh                         # Restart all services
├── README.md                          # User documentation
├── DEVELOPER_SETUP_GUIDE.md          # This document
│
├── ingestion/                         # Ingestion microservice
│   ├── Dockerfile                     # Multi-stage build
│   ├── pom.xml                        # Maven dependencies
│   └── src/
│       └── main/
│           ├── java/com/pms/ingest/
│           │   ├── IngestionApplication.java
│           │   ├── controller/
│           │   │   └── TradeController.java      # REST endpoints
│           │   ├── entity/
│           │   │   ├── TradeAudit.java          # Audit log entity
│           │   │   └── OutboxEvent.java         # Outbox pattern entity
│           │   ├── repo/
│           │   │   ├── TradeAuditRepository.java
│           │   │   └── OutboxRepository.java
│           │   ├── service/
│           │   │   └── IngestionService.java    # Business logic
│           │   ├── poller/
│           │   │   └── OutboxPoller.java        # Scheduled outbox processor
│           │   └── dto/
│           │       └── TradeRequest.java        # API request DTO
│           └── resources/
│               └── application.yml               # Configuration
│
├── core/                              # Core processing microservice
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/
│       └── main/
│           ├── java/com/pms/core/
│           │   ├── CoreApplication.java
│           │   ├── config/
│           │   │   └── KafkaConsumerConfig.java  # Kafka consumer setup
│           │   ├── entity/
│           │   │   ├── TransactionEntity.java    # Trade transaction record
│           │   │   ├── Lot.java                  # FIFO lot tracking
│           │   │   ├── Position.java             # Aggregated position
│           │   │   ├── Portfolio.java            # Portfolio summary
│           │   │   └── CoreOutboxEvent.java      # State change events
│           │   ├── repo/
│           │   │   ├── TransactionRepository.java
│           │   │   ├── LotRepository.java
│           │   │   ├── PositionRepository.java
│           │   │   ├── PortfolioRepository.java
│           │   │   └── CoreOutboxRepository.java
│           │   ├── service/
│           │   │   └── CoreProcessingService.java # FIFO matching logic
│           │   ├── kafka/
│           │   │   └── CoreConsumer.java          # Kafka consumer
│           │   └── poller/
│           │       └── CoreOutboxPoller.java      # Outbox publisher
│           └── resources/
│               └── application.yml
│
└── kafka-data/                        # Kafka persistent storage (ignored in git)
```

---

## Technology Stack

### Backend Frameworks
- **Spring Boot 3.5.8**: Core framework
- **Spring Data JPA**: Database access with Hibernate
- **Spring Kafka**: Kafka integration
- **Spring Web**: REST API support
- **Spring Scheduling**: Background task execution

### Infrastructure
- **PostgreSQL 14**: Relational database (shared across services)
- **Confluent Kafka 7.6.0**: Streaming platform (KRaft mode)
- **Docker & Docker Compose**: Containerization

### Build & Dependencies
- **Maven 3.9.9**: Dependency management and build
- **Lombok**: Reduce boilerplate code

### Key Dependencies (pom.xml)

```xml
<dependencies>
    <!-- Spring Boot Starters -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-jpa</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka</artifactId>
    </dependency>
    
    <!-- Database -->
    <dependency>
        <groupId>org.postgresql</groupId>
        <artifactId>postgresql</artifactId>
        <scope>runtime</scope>
    </dependency>
    
    <!-- Utilities -->
    <dependency>
        <groupId>org.projectlombok</groupId>
        <artifactId>lombok</artifactId>
        <optional>true</optional>
    </dependency>
</dependencies>
```

---

## Development Environment Setup

### Step 1: Clone the Repository

```bash
git clone <repository-url>
cd kafka-demo
```

### Step 2: Start the Infrastructure

```bash
# Start PostgreSQL and Kafka
docker-compose up -d postgres kafka

# Wait for services to be healthy (check with)
docker-compose ps
```

### Step 3: Initialize Kafka Topics

```bash
# Make init script executable
chmod +x init.sh

# Create required topics
./init.sh
```

Expected output:
```
Created topic enriched-trades.
Created topic pms-events.
```

### Step 4: Build Services Locally (Optional)

```bash
# Build ingestion service
cd ingestion
mvn clean package
cd ..

# Build core service
cd core
mvn clean package
cd ..
```

### Step 5: Start All Services with Docker

```bash
# Build and start all services
docker-compose build
docker-compose up -d

# Check logs
docker-compose logs -f
```

### Step 6: Verify Service Health

```bash
# Check running containers
docker-compose ps

# Should show 4 services:
# - pms-postgres (healthy)
# - pms-kafka-kraft (healthy)
# - pms-ingestion (running)
# - pms-core (running)

# Check ingestion service logs
docker-compose logs ingestion-service | grep "Started IngestionApplication"

# Check core service logs
docker-compose logs core-service | grep "Started CoreApplication"
```

### Step 7: Test the System

```bash
# Send a test trade
curl -X POST http://localhost:8080/api/v1/trades \
  -H "Content-Type: application/json" \
  -d '{
    "xRef": "TEST-001",
    "portfolioId": "PORT-TEST",
    "symbol": "AAPL",
    "side": "BUY",
    "qty": 100,
    "price": 150.00
  }'

# Expected response: accepted
```

---

## Creating a New Microservice

When adding a new microservice to the PMS ecosystem, follow these steps:

### 1. Project Structure Setup

```bash
# Create new service directory
mkdir my-service
cd my-service

# Create standard Maven structure
mkdir -p src/main/java/com/pms/myservice/{controller,service,entity,repo,config,dto}
mkdir -p src/main/resources
mkdir -p src/test/java/com/pms/myservice
```

### 2. Create pom.xml

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 
         https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    
    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.5.8</version>
        <relativePath/>
    </parent>
    
    <groupId>com.pms</groupId>
    <artifactId>my-service</artifactId>
    <version>0.0.1-SNAPSHOT</version>
    <name>my-service</name>
    <description>My PMS Microservice</description>
    
    <properties>
        <java.version>21</java.version>
    </properties>
    
    <dependencies>
        <!-- Add required dependencies based on service needs -->
        <!-- See Technology Stack section for common dependencies -->
    </dependencies>
    
    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
                <configuration>
                    <excludes>
                        <exclude>
                            <groupId>org.projectlombok</groupId>
                            <artifactId>lombok</artifactId>
                        </exclude>
                    </excludes>
                </configuration>
            </plugin>
        </plugins>
    </build>
</project>
```

### 3. Create Main Application Class

```java
package com.pms.myservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling  // If you need scheduled tasks
@EnableKafka      // If you need Kafka consumers
public class MyServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(MyServiceApplication.class, args);
    }
}
```

### 4. Create application.yml

```yaml
spring:
  application:
    name: my-service
  
  datasource:
    url: ${SPRING_DATASOURCE_URL:jdbc:postgresql://localhost:5432/pmsdb}
    username: ${SPRING_DATASOURCE_USERNAME:pms}
    password: ${SPRING_DATASOURCE_PASSWORD:pms}
  
  jpa:
    hibernate:
      ddl-auto: update  # Use 'validate' in production
    show-sql: true      # Set to false in production
    properties:
      hibernate:
        format_sql: true
  
  kafka:
    bootstrap-servers: ${SPRING_KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    consumer:
      group-id: my-service-group
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.ByteArrayDeserializer
      auto-offset-reset: earliest
      enable-auto-commit: false
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.ByteArraySerializer
      acks: all
      properties:
        enable.idempotence: true

server:
  port: 8081  # Choose unique port per service

app:
  outbox:
    poll-interval-ms: 200
    batch-size: 50
```

---

## Transactional Outbox Pattern Implementation

The Transactional Outbox Pattern is **critical** for maintaining data consistency when publishing events to Kafka. It ensures that database changes and message publishing happen atomically.

### Why Use Transactional Outbox?

**Problem**: If your service saves to the database and then publishes to Kafka:
1. Database save succeeds ✅
2. Kafka publish fails ❌
3. Result: Data inconsistency - database updated but no event published

**Solution**: Save both your business data AND an outbox event in the **same database transaction**. A separate poller reads the outbox and publishes to Kafka.

### Step 1: Create Outbox Entity

```java
package com.pms.myservice.entity;

import jakarta.persistence.*;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "my_service_outbox_events")
@Data
@NoArgsConstructor
public class OutboxEvent {
    
    @Id
    private String eventId = UUID.randomUUID().toString();
    
    // Partition key - ensures ordering for related events
    @Column(nullable = false)
    private String aggregateId;  // e.g., portfolioId, userId, orderId
    
    @Column(nullable = false)
    private String eventType;    // e.g., "TRADE_PROCESSED", "POSITION_UPDATED"
    
    @Lob  // Store as BLOB/TEXT for large payloads
    @Column(nullable = false, columnDefinition = "bytea")
    private byte[] payloadBytes;  // JSON serialized event data
    
    @Column(nullable = false)
    private Instant createdAt = Instant.now();
    
    private Instant processedAt;  // Null until published to Kafka
    
    // Constructor for easy creation
    public OutboxEvent(String aggregateId, String eventType, byte[] payloadBytes) {
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.payloadBytes = payloadBytes;
    }
}
```

### Step 2: Create Outbox Repository

```java
package com.pms.myservice.repo;

import com.pms.myservice.entity.OutboxEvent;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;

public interface OutboxRepository extends JpaRepository<OutboxEvent, String> {
    
    // Fetch unprocessed events for publishing
    @Query("SELECT o FROM OutboxEvent o WHERE o.processedAt IS NULL ORDER BY o.createdAt")
    List<OutboxEvent> findUnprocessedEvents(Pageable pageable);
}
```

### Step 3: Use Outbox in Service Layer

```java
package com.pms.myservice.service;

import com.pms.myservice.entity.*;
import com.pms.myservice.repo.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class MyBusinessService {
    
    private final MyEntityRepository myEntityRepo;
    private final OutboxRepository outboxRepo;
    private final ObjectMapper objectMapper;
    
    @Transactional  // CRITICAL: Single transaction for both operations
    public void processBusinessLogic(MyRequest request) {
        // 1. Validate request
        if (request.getAmount() <= 0) {
            throw new IllegalArgumentException("Invalid amount");
        }
        
        // 2. Save your business entity
        MyEntity entity = new MyEntity();
        entity.setUserId(request.getUserId());
        entity.setAmount(request.getAmount());
        entity.setStatus("PROCESSED");
        myEntityRepo.save(entity);
        
        // 3. Create event payload
        MyEventPayload eventPayload = new MyEventPayload(
            entity.getId(),
            entity.getUserId(),
            entity.getAmount(),
            entity.getStatus()
        );
        
        // 4. Serialize to JSON bytes
        byte[] payloadBytes = objectMapper.writeValueAsBytes(eventPayload);
        
        // 5. Save to outbox (in SAME transaction)
        OutboxEvent outboxEvent = new OutboxEvent(
            request.getUserId(),  // aggregateId for partitioning
            "MY_EVENT_PROCESSED",
            payloadBytes
        );
        outboxRepo.save(outboxEvent);
        
        // Both saves commit together - all-or-nothing!
    }
}
```

### Step 4: Create Outbox Poller

```java
package com.pms.myservice.poller;

import com.pms.myservice.entity.OutboxEvent;
import com.pms.myservice.repo.OutboxRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Component
@RequiredArgsConstructor
public class OutboxPoller {
    
    private final OutboxRepository outboxRepo;
    private final KafkaTemplate<String, byte[]> kafkaTemplate;
    
    @Value("${app.outbox.batch-size:50}")
    private int batchSize;
    
    // Poll every 200ms (configurable via application.yml)
    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:200}")
    @Transactional
    public void pollAndPublish() {
        // Fetch unprocessed events
        Pageable pageable = PageRequest.of(0, batchSize);
        List<OutboxEvent> events = outboxRepo.findUnprocessedEvents(pageable);
        
        if (events.isEmpty()) {
            return;  // No work to do
        }
        
        // Process each event
        for (OutboxEvent event : events) {
            try {
                // Publish to Kafka with aggregateId as partition key
                kafkaTemplate.send(
                    "my-events-topic",
                    event.getAggregateId(),  // Ensures ordering per aggregate
                    event.getPayloadBytes()
                ).get();  // Wait for acknowledgment
                
                // Mark as processed
                event.setProcessedAt(Instant.now());
                outboxRepo.save(event);
                
            } catch (Exception ex) {
                System.err.println("Failed to publish event: " + event.getEventId());
                ex.printStackTrace();
                break;  // Stop processing batch on failure, will retry next poll
            }
        }
    }
}
```

### Step 5: Enable Scheduling in Application

```java
@SpringBootApplication
@EnableScheduling  // Required for @Scheduled to work
public class MyServiceApplication {
    // ...
}
```

---

## Docker Configuration

### Multi-Stage Dockerfile

Create `Dockerfile` in your service directory:

```dockerfile
# Stage 1: Build
FROM maven:3.9.9-eclipse-temurin-21-alpine AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn clean package -DskipTests

# Stage 2: Runtime
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /app/target/*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
```

### .dockerignore

Create `.dockerignore` to exclude unnecessary files:

```
target/
.mvn/
.git/
.gitignore
*.md
.idea/
.vscode/
*.iml
```

### Add Service to docker-compose.yaml

```yaml
services:
  # ... existing services ...
  
  my-service:
    build:
      context: ./my-service
      dockerfile: Dockerfile
    container_name: pms-my-service
    ports:
      - "8081:8080"  # External:Internal
    environment:
      SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/pmsdb
      SPRING_DATASOURCE_USERNAME: pms
      SPRING_DATASOURCE_PASSWORD: pms
      SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:9092
    depends_on:
      postgres:
        condition: service_healthy
      kafka:
        condition: service_healthy
    networks:
      - pms-network
    restart: unless-stopped
```

**Important Docker Networking Notes**:
- Use service names (e.g., `kafka`, `postgres`) as hostnames within Docker network
- External clients use `localhost` to access services
- Always use `SPRING_KAFKA_BOOTSTRAP_SERVERS` (not `KAFKA_BOOTSTRAP_SERVERS`)

---

## Kafka Configuration

### Consumer Configuration

For services that **consume** from Kafka topics:

```java
package com.pms.myservice.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Bean
    public ConsumerFactory<String, byte[]> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, byte[]> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, byte[]> factory = 
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }
}
```

### Kafka Consumer Example

```java
package com.pms.myservice.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class MyConsumer {
    
    private final MyProcessingService processingService;
    private final ObjectMapper objectMapper;
    
    @KafkaListener(
        topics = "my-input-topic",
        groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consume(byte[] messageBytes, Acknowledgment ack) {
        try {
            // Deserialize message
            MyEventPayload payload = objectMapper.readValue(messageBytes, MyEventPayload.class);
            
            // Process message (includes saving to outbox)
            processingService.process(payload);
            
            // Manually acknowledge after successful processing
            ack.acknowledge();
            
        } catch (Exception ex) {
            System.err.println("Failed to process message: " + ex.getMessage());
            ex.printStackTrace();
            // Don't acknowledge - message will be redelivered
        }
    }
}
```

### Creating New Kafka Topics

Add to `init.sh`:

```bash
# Create your new topic
docker exec pms-kafka-kraft kafka-topics \
  --create \
  --bootstrap-server localhost:9092 \
  --topic my-new-topic \
  --partitions 6 \
  --replication-factor 1 \
  --if-not-exists
```

**Partitioning Guidelines**:
- Use 3-12 partitions for most topics
- More partitions = more parallelism but higher overhead
- Choose partition key carefully (e.g., `portfolioId`, `userId`) to maintain ordering

---

## Database Schema Guidelines

### Entity Design Best Practices

1. **Always use UUID for IDs** (avoids distributed ID conflicts)
2. **Add timestamps** (`createdAt`, `updatedAt`)
3. **Use @Transactional** for operations spanning multiple tables
4. **Explicit column names** for clarity

### Example Entity

```java
package com.pms.myservice.entity;

import jakarta.persistence.*;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "my_entities")
@Data
@NoArgsConstructor
public class MyEntity {
    
    @Id
    private String id = UUID.randomUUID().toString();
    
    @Column(nullable = false)
    private String userId;
    
    @Column(nullable = false)
    private String status;
    
    @Column(nullable = false)
    private Double amount;
    
    @Column(nullable = false, updatable = false)
    private Instant createdAt = Instant.now();
    
    @Column(nullable = false)
    private Instant updatedAt = Instant.now();
    
    @PreUpdate
    public void preUpdate() {
        this.updatedAt = Instant.now();
    }
}
```

### Database Migration Strategy

For production systems, use **Flyway** or **Liquibase** for schema migrations:

```xml
<!-- Add to pom.xml -->
<dependency>
    <groupId>org.flywaydb</groupId>
    <artifactId>flyway-core</artifactId>
</dependency>
```

Create migration files in `src/main/resources/db/migration/`:
- `V1__create_my_entities_table.sql`
- `V2__create_outbox_table.sql`

---

## Testing Your Service

### Local Testing (Without Docker)

1. **Start PostgreSQL and Kafka with Docker**:
```bash
docker-compose up -d postgres kafka
./init.sh
```

2. **Run your Spring Boot application locally**:
```bash
cd my-service
mvn spring-boot:run
```

3. **Test REST endpoints**:
```bash
curl -X POST http://localhost:8081/api/my-endpoint \
  -H "Content-Type: application/json" \
  -d '{"field": "value"}'
```

### Integration Testing

```bash
# Build and start all services
docker-compose build
docker-compose up -d

# Check logs for your service
docker-compose logs -f my-service

# Test the full flow
curl -X POST http://localhost:8081/api/endpoint -H "Content-Type: application/json" -d '{...}'

# Verify Kafka messages
docker exec pms-kafka-kraft kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic my-events-topic \
  --from-beginning \
  --max-messages 5

# Check database
docker exec pms-postgres psql -U pms -d pmsdb -c "SELECT * FROM my_entities LIMIT 5;"
```

### Unit Testing

```java
@SpringBootTest
@AutoConfigureMockMvc
class MyServiceTests {
    
    @Autowired
    private MockMvc mockMvc;
    
    @MockBean
    private KafkaTemplate<String, byte[]> kafkaTemplate;
    
    @Test
    void testMyEndpoint() throws Exception {
        mockMvc.perform(post("/api/my-endpoint")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"field\":\"value\"}"))
                .andExpect(status().isOk());
    }
}
```

---

## Deployment

### Building for Production

```bash
# Build Docker images
docker-compose build

# Tag images for registry
docker tag kafka-demo-my-service:latest myregistry.com/pms/my-service:v1.0.0

# Push to registry
docker push myregistry.com/pms/my-service:v1.0.0
```

### Production Configuration

Update `application.yml` for production:

```yaml
spring:
  jpa:
    hibernate:
      ddl-auto: validate  # Never use 'update' in production!
    show-sql: false       # Disable SQL logging

logging:
  level:
    root: INFO
    com.pms: DEBUG

management:
  endpoints:
    web:
      exposure:
        include: health,metrics,prometheus
```

### Health Checks

Add to your service:

```java
@RestController
@RequestMapping("/actuator")
public class HealthController {
    
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        Map<String, String> response = new HashMap<>();
        response.put("status", "UP");
        response.put("service", "my-service");
        return ResponseEntity.ok(response);
    }
}
```

---

## Troubleshooting

### Common Issues

#### 1. Kafka Connection Refused

**Symptom**: `Connection to node -1 (localhost/127.0.0.1:9092) could not be established`

**Solution**:
- Check environment variable is `SPRING_KAFKA_BOOTSTRAP_SERVERS=kafka:9092` (not `localhost`)
- Verify service is in the same Docker network (`pms-network`)
- Use `docker exec <container> env | grep KAFKA` to verify

#### 2. Database Connection Failed

**Symptom**: `org.postgresql.util.PSQLException: Connection refused`

**Solution**:
- Check database is running: `docker-compose ps postgres`
- Verify connection string: `jdbc:postgresql://postgres:5432/pmsdb`
- Check credentials match docker-compose.yaml

#### 3. Outbox Events Not Processing

**Symptom**: Events stuck in outbox table with `processedAt = null`

**Solution**:
- Check poller logs for exceptions
- Verify `@EnableScheduling` is present on Application class
- Check Kafka topic exists: `docker exec pms-kafka-kraft kafka-topics --list --bootstrap-server localhost:9092`
- Verify Kafka is reachable from service container

#### 4. JPA Query Parsing Errors

**Symptom**: `requirement failed: DerivedQuery for 'findByXXX' is invalid`

**Solution**:
- Use explicit `@Query` annotations instead of derived method names
- Check field names match exactly (case-sensitive!)
- Use `@Param` annotations for query parameters

#### 5. Port Already in Use

**Symptom**: `Bind for 0.0.0.0:8080 failed: port is already allocated`

**Solution**:
- Change port in `application.yml`: `server.port: 8081`
- Update `docker-compose.yaml`: `ports: ["8081:8080"]`

### Debugging Commands

```bash
# View all container logs
docker-compose logs

# Follow specific service logs
docker-compose logs -f my-service

# Check container status
docker-compose ps

# Inspect container environment
docker exec pms-my-service env

# Connect to PostgreSQL
docker exec -it pms-postgres psql -U pms -d pmsdb

# List Kafka topics
docker exec pms-kafka-kraft kafka-topics --list --bootstrap-server localhost:9092

# Consume from Kafka topic
docker exec pms-kafka-kraft kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic my-topic \
  --from-beginning

# Restart single service
docker-compose restart my-service

# Rebuild and restart service
docker-compose up -d --build my-service

# Clean restart (removes volumes)
docker-compose down -v
docker-compose up -d
```

---

## Best Practices

### 1. Service Design

✅ **DO**:
- Keep services focused on single business capability
- Use transactional outbox for all Kafka publishing
- Design for idempotency (handle duplicate messages)
- Use correlation IDs for tracing across services
- Implement proper error handling and logging

❌ **DON'T**:
- Directly publish to Kafka outside a transaction
- Share database tables between services
- Create circular dependencies between services
- Hardcode configuration values

### 2. Kafka Best Practices

✅ **DO**:
- Use partition keys for ordered message processing
- Enable idempotence for producers
- Use manual acknowledgment for consumers
- Set appropriate batch sizes (50-100 events)
- Monitor consumer lag

❌ **DON'T**:
- Auto-commit offsets before processing completes
- Use single partition for high-volume topics
- Ignore serialization exceptions
- Create topics without planning partition count

### 3. Database Best Practices

✅ **DO**:
- Use connection pooling (HikariCP - default in Spring Boot)
- Add indexes on frequently queried columns
- Use `@Transactional` with explicit boundaries
- Implement optimistic locking for concurrent updates
- Monitor connection pool metrics

❌ **DON'T**:
- Use `ddl-auto: create-drop` in production
- Query with `SELECT *` in production code
- Leave transactions open longer than necessary
- Mix JPA and native queries without clear reason

### 4. Docker Best Practices

✅ **DO**:
- Use multi-stage builds to reduce image size
- Use `.dockerignore` to exclude unnecessary files
- Tag images with version numbers
- Use health checks in docker-compose
- Set resource limits for containers

❌ **DON'T**:
- Run containers as root user
- Store secrets in Docker images
- Use `:latest` tag in production
- Skip health checks

### 5. Code Quality

✅ **DO**:
- Write unit tests for business logic
- Use DTOs for API requests/responses
- Validate input at API boundaries
- Use Lombok to reduce boilerplate
- Follow consistent naming conventions

❌ **DON'T**:
- Expose JPA entities directly in REST APIs
- Catch exceptions without logging
- Use `System.out.println` (use proper logging)
- Ignore compiler warnings

---

## Additional Resources

### Documentation
- [Spring Boot Reference](https://docs.spring.io/spring-boot/docs/current/reference/html/)
- [Spring Kafka Documentation](https://docs.spring.io/spring-kafka/reference/html/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)

### Patterns & Architecture
- [Transactional Outbox Pattern](https://microservices.io/patterns/data/transactional-outbox.html)
- [Event Sourcing Pattern](https://microservices.io/patterns/data/event-sourcing.html)
- [CQRS Pattern](https://microservices.io/patterns/data/cqrs.html)

### Tools
- [Docker Compose Reference](https://docs.docker.com/compose/compose-file/)
- [Maven Documentation](https://maven.apache.org/guides/)
- [Lombok Features](https://projectlombok.org/features/)

---

## Support & Contribution

### Getting Help

1. Check this guide first
2. Review existing service code (ingestion/core) as examples
3. Search project issues/documentation
4. Ask team on Slack #pms-dev channel

### Contributing Your Service

1. **Create feature branch**: `git checkout -b feature/my-service`
2. **Develop locally** following this guide
3. **Test thoroughly** (unit + integration tests)
4. **Update documentation** if adding new patterns
5. **Create pull request** with description of changes
6. **Request code review** from team lead

### Code Review Checklist

- [ ] Transactional outbox implemented correctly
- [ ] Proper error handling and logging
- [ ] Unit tests with good coverage
- [ ] Docker configuration complete
- [ ] Environment variables externalized
- [ ] Database migrations included (if applicable)
- [ ] README updated for your service
- [ ] No hardcoded secrets or credentials

---

## Appendix: Complete Examples

### A. Minimal Service Template

See `ingestion-service` for a complete example of:
- REST API with validation
- Transactional outbox implementation
- Scheduled poller
- Docker configuration

### B. Consumer Service Template

See `core-service` for a complete example of:
- Kafka consumer with manual acknowledgment
- Complex business logic (FIFO matching)
- Multiple entity relationships
- State publishing via outbox

### C. Sample API Requests

```bash
# Create trade
curl -X POST http://localhost:8080/api/v1/trades \
  -H "Content-Type: application/json" \
  -d '{
    "xRef": "TRADE-001",
    "portfolioId": "PORT-123",
    "symbol": "AAPL",
    "side": "BUY",
    "qty": 100,
    "price": 150.50
  }'

# Health check
curl http://localhost:8080/actuator/health
```

---

## Version History

| Version | Date | Changes |
|---------|------|---------|
| 1.0.0 | 2025-11-28 | Initial comprehensive guide |

---

**Questions or Issues?** Contact the PMS development team at pms-dev@company.com

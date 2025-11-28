# Portfolio Management System (PMS) - Transactional Outbox Pattern

## Architecture Overview

This project implements a high-integrity, event-driven Portfolio Management System using the **Transactional Outbox Pattern** with **KRaft-based Kafka** (no ZooKeeper required). **All components run as Docker containers**.

### Services

1. **Ingestion Service** (Port 8080)
   - Receives trade data via REST API
   - Stores trades in audit log
   - Writes events to outbox table
   - Poller publishes events to Kafka `enriched-trades` topic

2. **Core Service**
   - Consumes from `enriched-trades` topic
   - Implements FIFO lot matching
   - Updates positions, portfolios, and transactions
   - Writes portfolio state changes to core outbox
   - Poller publishes to `pms-events` topic

### Infrastructure

- **PostgreSQL 14**: Shared database for both services
- **Kafka (Bitnami 3.6)**: KRaft mode (no ZooKeeper)
- **Docker Network**: All services communicate via `pms-network`

### Key Features

- **Fully Dockerized**: Everything runs in containers
- **Transactional Outbox Pattern**: Ensures exactly-once semantics
- **FIFO Lot Matching**: First-in-first-out cost basis calculation
- **Idempotency**: Prevents duplicate processing
- **KRaft Mode Kafka**: Modern Kafka without ZooKeeper dependency
- **Multi-stage Docker Builds**: Optimized image sizes

## Prerequisites

- Docker & Docker Compose
- 8GB+ RAM recommended
- Ports available: 5432 (PostgreSQL), 8080 (Ingestion API), 9092 (Kafka)

## Quick Start

### 1. Start Everything (One Command!)

```bash
./init.sh
```

This script will:
- Build all Docker images
- Start PostgreSQL and wait for it to be ready
- Start Kafka in KRaft mode and wait for it to be ready
- Create topics: `enriched-trades` (12 partitions) and `pms-events` (6 partitions)
- Start ingestion-service and core-service
- Display service status and access points

### 2. Verify Services are Running

```bash
docker-compose ps
```

You should see all 4 services running:
- pms-postgres
- pms-kafka-kraft
- pms-ingestion
- pms-core

## Testing

### Send a Trade

```bash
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
```

### Send a Sell Trade

```bash
curl -X POST http://localhost:8080/api/v1/trades \
  -H "Content-Type: application/json" \
  -d '{
    "xRef": "TRADE-002",
    "portfolioId": "PORT-123",
    "symbol": "AAPL",
    "side": "SELL",
    "qty": 50,
    "price": 155.75
  }'
```

### Verify Topics

```bash
# List topics
docker exec pms-kafka-kraft kafka-topics.sh --list --bootstrap-server localhost:9092

# Consume from enriched-trades
docker exec pms-kafka-kraft kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic enriched-trades \
  --from-beginning

# Consume from pms-events
docker exec pms-kafka-kraft kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic pms-events \
  --from-beginning
```

### Check Database

```bash
# Connect to PostgreSQL
docker exec -it pms-postgres psql -U pms -d pmsdb

# Query tables
\dt
SELECT * FROM trade_audit_log;
SELECT * FROM outbox_events;
SELECT * FROM transactions;
SELECT * FROM lots;
SELECT * FROM positions;
SELECT * FROM portfolios;
SELECT * FROM core_outbox_events;
```

## Management Commands

### View Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f ingestion-service
docker-compose logs -f core-service
docker-compose logs -f kafka
docker-compose logs -f postgres
```

### Stop Services

```bash
./stop.sh
# Or manually:
docker-compose down
```

### Restart Services

```bash
./restart.sh
# Or manually:
docker-compose restart
```

### Stop and Remove All Data

```bash
docker-compose down -v
```

### Rebuild and Restart

```bash
# If you make code changes
docker-compose down
docker-compose build --no-cache
docker-compose up -d
```

## Database Schema

### Ingestion Service Tables

- `trade_audit_log`: Audit log of all received trades
- `outbox_events`: Outbox pattern for reliable Kafka publishing

### Core Service Tables

- `transactions`: All processed transactions
- `lots`: Individual purchase lots (for FIFO matching)
- `positions`: Aggregated positions per portfolio/symbol
- `portfolios`: Portfolio-level aggregates
- `core_outbox_events`: Outbox for downstream portfolio state events

## Configuration

### Docker Services

All services are configured via `docker-compose.yaml`:

| Service | Container Name | Port | Description |
|---------|---------------|------|-------------|
| postgres | pms-postgres | 5432 | PostgreSQL 14 |
| kafka | pms-kafka-kraft | 9092 | Kafka 3.6 (KRaft) |
| ingestion-service | pms-ingestion | 8080 | Ingestion API |
| core-service | pms-core | - | Core processing |

### Environment Variables

Services use environment variables for configuration (with defaults for local development):

**Ingestion Service:**
- `SPRING_DATASOURCE_URL`: Database URL (default: `jdbc:postgresql://localhost:5432/pmsdb`)
- `SPRING_DATASOURCE_USERNAME`: Database user (default: `pms`)
- `SPRING_DATASOURCE_PASSWORD`: Database password (default: `pms`)
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka bootstrap servers (default: `localhost:9092`)

**Core Service:**
- `SPRING_DATASOURCE_URL`: Database URL (default: `jdbc:postgresql://localhost:5432/pmsdb`)
- `SPRING_DATASOURCE_USERNAME`: Database user (default: `pms`)
- `SPRING_DATASOURCE_PASSWORD`: Database password (default: `pms`)
- `SPRING_KAFKA_BOOTSTRAP_SERVERS`: Kafka bootstrap servers (default: `localhost:9092`)

### Kafka Settings

- **Bootstrap Server**: `kafka:9092` (internal), `localhost:9092` (external)
- **Mode**: KRaft (No ZooKeeper)
- **Replication Factor**: 1 (single broker setup)

### PostgreSQL Settings

- **Host**: `postgres:5432` (internal), `localhost:5432` (external)
- **Database**: `pmsdb`
- **User**: `pms`
- **Password**: `pms`

### Outbox Poller Settings

Both services poll their outbox tables every 200ms (configurable in `application.yml`).

## Architecture Decisions

### Why Transactional Outbox?

- **Atomicity**: Database writes and event publishing in same transaction
- **Reliability**: No lost messages due to Kafka failures
- **Ordering**: Per-portfolio ordering guaranteed via Kafka key

### Why KRaft Mode?

- **Simpler**: No ZooKeeper dependency
- **Faster**: Metadata operations are more efficient
- **Modern**: Kafka's future architecture

### FIFO Lot Matching

The core service implements First-In-First-Out cost basis:
- BUY trades create new lots
- SELL trades match against oldest lots first
- Realized P&L calculated on each match

## Production Considerations

1. **Separate Databases**: Split ingestion and core into separate DBs
2. **Multiple Kafka Brokers**: Increase replication factor
3. **Monitoring**: Add Prometheus/Grafana for metrics
4. **Dead Letter Queue**: Handle poison messages
5. **Idempotency Keys**: Extend beyond xRef for robust deduplication
6. **Optimistic Locking**: Add version fields to prevent race conditions

## Troubleshooting

### Services Not Starting

```bash
# Check status
docker-compose ps

# Check logs for errors
docker-compose logs

# Restart specific service
docker-compose restart ingestion-service
docker-compose restart core-service
```

### Kafka Not Starting

```bash
# Check logs
docker logs pms-kafka-kraft

# Restart infrastructure
docker-compose down -v
./init.sh
```

### Database Connection Issues

```bash
# Verify PostgreSQL is running
docker ps | grep postgres

# Check connection from host
docker exec -it pms-postgres psql -U pms -d pmsdb -c "SELECT 1"

# Check logs
docker-compose logs postgres
```

### Outbox Not Processing

Check application logs for poller errors:
```bash
docker-compose logs -f ingestion-service | grep -i outbox
docker-compose logs -f core-service | grep -i outbox
```

Ensure:
- Kafka is reachable
- Database transactions are committing
- No exceptions in poller logic

### Port Already in Use

If you get port conflicts:
```bash
# Check what's using the port
lsof -i :8080  # Ingestion API
lsof -i :5432  # PostgreSQL
lsof -i :9092  # Kafka

# Stop conflicting services or change ports in docker-compose.yaml
```

### Rebuild from Scratch

```bash
# Complete cleanup and rebuild
docker-compose down -v
docker system prune -a --volumes -f
./init.sh
```

## Development Workflow

### Making Code Changes

1. Stop the services:
   ```bash
   docker-compose down
   ```

2. Make your code changes in `ingestion/` or `core/`

3. Rebuild and restart:
   ```bash
   docker-compose build --no-cache
   docker-compose up -d
   ```

### Running Tests Locally

```bash
# Build without Docker (requires JDK 21 + Maven)
cd ingestion
mvn clean test
cd ../core
mvn clean test
```

### Debugging

To run services locally for debugging:

1. Start only infrastructure:
   ```bash
   docker-compose up -d postgres kafka
   ```

2. Run services from IDE or Maven:
   ```bash
   cd ingestion && mvn spring-boot:run
   # In another terminal:
   cd core && mvn spring-boot:run
   ```

## License

MIT

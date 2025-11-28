#!/bin/bash
set -e

echo "================================================"
echo "  PMS - Portfolio Management System Setup"
echo "================================================"
echo ""

# Stop and remove existing containers
echo "🧹 Cleaning up existing containers..."
docker-compose down -v

echo ""
echo "🏗️  Building Docker images..."
docker-compose build --no-cache

echo ""
echo "🚀 Starting infrastructure (Postgres & Kafka)..."
docker-compose up -d postgres kafka

echo ""
echo "⏳ Waiting for PostgreSQL to be ready..."
until docker exec pms-postgres pg_isready -U pms > /dev/null 2>&1; do
  echo "   PostgreSQL is unavailable - waiting..."
  sleep 2
done
echo "✅ PostgreSQL is ready!"

echo ""
echo "⏳ Waiting for Kafka to be ready..."
until docker logs pms-kafka-kraft 2>&1 | grep -q "Kafka Server started"; do
  echo "   Kafka is unavailable - waiting..."
  sleep 2
done
echo "✅ Kafka is ready!"

echo ""
echo "📋 Creating Kafka topics..."
# Create enriched-trades topic (Ingestion -> Core)
docker exec pms-kafka-kraft kafka-topics --create \
  --topic enriched-trades \
  --bootstrap-server localhost:9092 \
  --partitions 12 \
  --replication-factor 1 \
  --if-not-exists

# Create pms-events topic (Core -> Downstream)
docker exec pms-kafka-kraft kafka-topics --create \
  --topic pms-events \
  --bootstrap-server localhost:9092 \
  --partitions 6 \
  --replication-factor 1 \
  --if-not-exists

echo "✅ Topics created successfully!"

echo ""
echo "🚀 Starting application services..."
docker-compose up -d ingestion-service core-service

echo ""
echo "⏳ Waiting for services to be healthy..."
sleep 10

echo ""
echo "================================================"
echo "✅ PMS System is up and running!"
echo "================================================"
echo ""
echo "📊 Service Status:"
docker-compose ps
echo ""
echo "🌐 Access Points:"
echo "  - Ingestion API: http://localhost:8080/api/v1/trades"
echo "  - PostgreSQL:    localhost:5432 (user: pms, password: pms, db: pmsdb)"
echo "  - Kafka:         localhost:9092"
echo ""
echo "📝 Useful Commands:"
echo "  - View logs (all):        docker-compose logs -f"
echo "  - View logs (ingestion):  docker-compose logs -f ingestion-service"
echo "  - View logs (core):       docker-compose logs -f core-service"
echo "  - Stop all services:      docker-compose down"
echo "  - Restart services:       docker-compose restart"
echo ""
echo "🧪 Test the system:"
echo '  curl -X POST http://localhost:8080/api/v1/trades \'
echo '    -H "Content-Type: application/json" \'
echo '    -d '"'"'{"xRef":"TRADE-001","portfolioId":"PORT-123","symbol":"AAPL","side":"BUY","qty":100,"price":150.50}'"'"
echo ""

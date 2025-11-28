#!/bin/bash
set -e

echo "🔄 Restarting PMS System..."

echo ""
echo "🛑 Stopping services..."
docker-compose down

echo ""
echo "🚀 Starting services..."
docker-compose up -d

echo ""
echo "⏳ Waiting for services to be ready..."
sleep 15

echo ""
echo "📊 Service Status:"
docker-compose ps

echo ""
echo "✅ System restarted successfully!"
echo ""
echo "📝 View logs with: docker-compose logs -f"

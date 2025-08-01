#!/bin/bash

# Airflow Lab Setup Script
# This script helps you start your Airflow environment

echo "=== Airflow Lab Setup ==="
echo ""

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker first."
    exit 1
fi

echo "✅ Docker is running"

# Check if docker-compose is available
if ! command -v docker-compose &> /dev/null; then
    echo "❌ docker-compose not found. Please install docker-compose."
    exit 1
fi

echo "✅ docker-compose is available"

# Set correct permissions for logs directory
echo ""
echo "🔧 Setting up permissions for logs directory..."
chmod 777 logs/

# Start all services directly (simplified approach)
echo ""
echo "🚀 Starting Airflow services..."
docker-compose up -d

echo ""
echo "⏳ Waiting for services to start..."
sleep 60

# Check service status
echo ""
echo "📊 Service Status:"
docker-compose ps

echo ""
echo "🎉 Setup complete!"
echo ""
echo "📝 Next steps:"
echo "1. Open your browser and go to: http://localhost:8080"
echo "2. Login with username: admin, password: admin"
echo "3. You should see your DAGs: 'my_first_dag' and 'improved_data_pipeline'"
echo "4. Turn on the DAGs and trigger them to see them run"
echo ""
echo "💡 Useful commands:"
echo "   - View logs: docker-compose logs"
echo "   - Stop services: docker-compose down"
echo "   - View this help: cat README.md"
echo ""
echo "🎯 Don't forget to save your DAG graphs as 65xxxxxx.jpg!"

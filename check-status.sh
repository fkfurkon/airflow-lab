#!/bin/bash

# Quick status check script for Airflow Lab

echo "=== Airflow Lab Status Check ==="
echo ""

# Check if containers are running
echo "📊 Container Status:"
docker-compose ps

echo ""
echo "🌐 Airflow UI Access:"
echo "   URL: http://localhost:8080"
echo "   Username: admin"
echo "   Password: admin"

echo ""
echo "📁 Your DAG Files:"
ls -la dags/

echo ""
echo "🔍 Quick Actions:"
echo "   - View logs: docker-compose logs [service-name]"
echo "   - Stop services: docker-compose down"
echo "   - Restart services: docker-compose restart"
echo ""

# Test if webserver is responding
if curl -s http://localhost:8080/health > /dev/null; then
    echo "✅ Airflow webserver is responding!"
    echo "🎯 Ready to view your DAGs at: http://localhost:8080"
echo ""
echo "📋 Available DAGs:"
echo "   1. my_first_dag - Basic beginner tutorial"
echo "   2. improved_data_pipeline - Advanced pipeline"
echo "   3. titanic_survival_classification - ML pipeline"
else
    echo "❌ Airflow webserver is not responding yet"
    echo "⏳ Please wait a few more minutes for initialization"
fi

echo ""
echo "📝 Remember to save your DAG graphs as 65xxxxxx.jpg!"

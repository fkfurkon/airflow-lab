#!/bin/bash

# Quick test script for Titanic DAG
echo "=== Testing Titanic Classification DAG ==="
echo ""

echo "📋 Testing DAG syntax and dependencies..."
docker-compose exec airflow-webserver python -c "
import sys
sys.path.append('/opt/airflow/dags')
try:
    import titanic_classification_dag
    print('✅ DAG imports successfully')
    print(f'📊 DAG ID: {titanic_classification_dag.dag.dag_id}')
    print(f'📈 Number of tasks: {len(titanic_classification_dag.dag.tasks)}')
    print('🔧 Task list:')
    for task in titanic_classification_dag.dag.tasks:
        print(f'   - {task.task_id}')
except Exception as e:
    print(f'❌ Error importing DAG: {e}')
"

echo ""
echo "🔍 Checking required Python packages..."
docker-compose exec airflow-webserver python -c "
packages = ['pandas', 'numpy', 'sklearn', 'matplotlib', 'seaborn']
for pkg in packages:
    try:
        __import__(pkg)
        print(f'✅ {pkg} is available')
    except ImportError:
        print(f'❌ {pkg} is missing')
"

echo ""
echo "📊 DAG Testing Complete!"
echo "💡 To run the DAG:"
echo "   1. Go to http://localhost:8080"
echo "   2. Find 'titanic_survival_classification' DAG"
echo "   3. Turn it ON and trigger a manual run"
echo "   4. Results will be saved in the container at /opt/airflow/results/"

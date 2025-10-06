#!/bin/bash
# Unpause all DAGs after restart
# Run this AFTER starting Airflow and clearing old runs

set -e

SCHEDULER_CONTAINER="ws_platform-airflow-scheduler-1"
WAIT_TIME=30

echo "▶️  Unpausing all DAGs after restart..."
echo ""

# Check if container is running
if ! docker ps --format '{{.Names}}' | grep -q "^${SCHEDULER_CONTAINER}$"; then
    echo "❌ Scheduler container is not running. Please start Airflow first:"
    echo "   docker compose up -d"
    exit 1
fi

# Wait for scheduler to be ready
echo "⏳ Waiting ${WAIT_TIME}s for scheduler to be ready..."
sleep $WAIT_TIME

# Get all DAG IDs and unpause them
dag_count=0
unpaused_count=0

docker exec $SCHEDULER_CONTAINER airflow dags list -o plain 2>/dev/null | tail -n +2 | while read -r dag_id; do
    if [ -n "$dag_id" ] && [ "$dag_id" != "dag_id" ]; then
        dag_count=$((dag_count + 1))
        echo "  ▶️  Unpausing: $dag_id"
        if docker exec $SCHEDULER_CONTAINER airflow dags unpause "$dag_id" 2>/dev/null; then
            unpaused_count=$((unpaused_count + 1))
        else
            echo "     ⚠️  Failed to unpause $dag_id"
        fi
    fi
done

echo ""
echo "✅ All DAGs unpaused and running"
echo "   Airflow UI: http://localhost:8080"

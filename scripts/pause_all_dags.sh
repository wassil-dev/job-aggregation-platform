#!/bin/bash
# Pause all DAGs before shutdown to prevent queuing missed runs
# Run this BEFORE stopping Airflow

set -e

SCHEDULER_CONTAINER="ws_platform-airflow-scheduler-1"

echo "⏸️  Pausing all DAGs before shutdown..."
echo ""

# Check if container is running
if ! docker ps --format '{{.Names}}' | grep -q "^${SCHEDULER_CONTAINER}$"; then
    echo "❌ Scheduler container is not running"
    exit 1
fi

# Get all DAG IDs and pause them
dag_count=0
paused_count=0

docker exec $SCHEDULER_CONTAINER airflow dags list -o plain 2>/dev/null | tail -n +2 | while read -r dag_id; do
    if [ -n "$dag_id" ] && [ "$dag_id" != "dag_id" ]; then
        dag_count=$((dag_count + 1))
        echo "  ⏸️  Pausing: $dag_id"
        if docker exec $SCHEDULER_CONTAINER airflow dags pause "$dag_id" 2>/dev/null; then
            paused_count=$((paused_count + 1))
        else
            echo "     ⚠️  Failed to pause $dag_id"
        fi
    fi
done

echo ""
echo "✅ All DAGs paused"
echo "   You can now safely stop Airflow: docker compose down"
echo ""
echo "   After restart, run: ./scripts/unpause_all_dags.sh"

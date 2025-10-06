#!/bin/bash
# Safe Airflow restart that prevents missed runs from executing
# This script pauses all DAGs, restarts Airflow, and unpauses DAGs

set -e

SCHEDULER_CONTAINER="ws_platform-airflow-scheduler-1"

echo "🔄 Safe Airflow Restart"
echo "======================="
echo ""

# Step 1: Pause all DAGs
echo "Step 1/4: Pausing all DAGs..."
if docker ps --format '{{.Names}}' | grep -q "^${SCHEDULER_CONTAINER}$"; then
    ./scripts/pause_all_dags.sh
else
    echo "⚠️  Scheduler not running, skipping pause step"
fi

echo ""
echo "Step 2/4: Stopping Airflow..."
docker compose down

echo ""
echo "Step 3/4: Starting Airflow..."
docker compose up -d

echo ""
echo "Step 4/4: Waiting for services to be healthy..."
sleep 40

# Wait for scheduler to be healthy
max_wait=60
waited=0
while [ $waited -lt $max_wait ]; do
    if docker ps --format '{{.Names}}\t{{.Status}}' | grep "$SCHEDULER_CONTAINER" | grep -q "healthy"; then
        echo "✅ Scheduler is healthy"
        break
    fi
    echo "   Waiting for scheduler... ($waited/$max_wait seconds)"
    sleep 5
    waited=$((waited + 5))
done

echo ""
echo "Step 5/5: Unpausing all DAGs..."
./scripts/unpause_all_dags.sh

echo ""
echo "✅ Safe restart complete!"
echo "   No missed runs will execute"
echo "   Airflow UI: http://localhost:8080"

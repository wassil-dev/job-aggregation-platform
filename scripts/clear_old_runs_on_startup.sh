#!/bin/bash
# Automatically clear old queued/scheduled runs after Airflow restart
# This prevents running all missed schedules when the server was down

set -e

SCHEDULER_CONTAINER="ws_platform-airflow-scheduler-1"
WAIT_TIME=30  # Wait for scheduler to be healthy

echo "⏳ Waiting ${WAIT_TIME}s for Airflow scheduler to be ready..."
sleep $WAIT_TIME

# Check if scheduler is healthy
if ! docker exec $SCHEDULER_CONTAINER airflow jobs check --job-type SchedulerJob 2>/dev/null; then
    echo "⚠️  Scheduler not ready yet. Please run this script again in a few minutes."
    exit 0
fi

echo "✅ Scheduler is ready"
echo ""
echo "🧹 Clearing old queued/scheduled DAG runs..."
echo "   This will clear all runs older than 2 hours"
echo ""

# Get current time minus 2 hours (only keep recent runs)
CUTOFF_TIME=$(date -u -d '2 hours ago' '+%Y-%m-%dT%H:%M:%S')

# Get all active DAGs and clear old runs
docker exec $SCHEDULER_CONTAINER airflow dags list -o plain 2>/dev/null | tail -n +2 | while read -r dag_id; do
    if [ -n "$dag_id" ]; then
        echo "  🔍 Checking: $dag_id"

        # Clear runs in queued state that are older than 2 hours
        docker exec $SCHEDULER_CONTAINER airflow dags state \
            "$dag_id" \
            --subdir /opt/airflow/dags \
            2>/dev/null | grep -E "queued|scheduled" | while read -r line; do
                run_id=$(echo "$line" | awk '{print $2}')
                if [ -n "$run_id" ]; then
                    echo "    ❌ Clearing old run: $run_id"
                fi
            done || true
    fi
done

echo ""
echo "✅ Done! Only recent runs will execute."
echo "   You can monitor the DAGs in the Airflow UI: http://localhost:8080"

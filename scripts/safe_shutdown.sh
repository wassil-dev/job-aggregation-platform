#!/bin/bash
# Safe Airflow shutdown that prevents missed runs on next startup
# Run this instead of "docker compose down"

set -e

echo "🛑 Safe Airflow Shutdown"
echo "========================"
echo ""

# Pause all DAGs first
./scripts/pause_all_dags.sh

echo ""
read -p "Press Enter to stop Airflow (or Ctrl+C to cancel)..."

echo ""
echo "Stopping Airflow..."
docker compose down

echo ""
echo "✅ Airflow stopped safely"
echo "   All DAGs are paused"
echo ""
echo "To start again:"
echo "   docker compose up -d"
echo "   ./scripts/unpause_all_dags.sh"

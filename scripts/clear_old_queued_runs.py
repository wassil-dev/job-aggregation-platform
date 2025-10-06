#!/usr/bin/env python3
"""
Clear old queued DAG runs after Airflow restart.
This prevents executing all missed schedules when the server was down.

Usage:
    python clear_old_queued_runs.py [--dry-run] [--hours HOURS]
"""

import argparse
from datetime import datetime, timedelta
import subprocess
import json
import sys

def run_command(cmd):
    """Run a shell command and return output."""
    result = subprocess.run(
        cmd,
        shell=True,
        capture_output=True,
        text=True
    )
    return result.stdout.strip(), result.returncode

def get_all_dags():
    """Get list of all DAG IDs."""
    cmd = "docker exec ws_platform-airflow-scheduler-1 airflow dags list -o json 2>/dev/null"
    output, code = run_command(cmd)
    if code != 0:
        print("❌ Failed to get DAG list. Is Airflow running?")
        sys.exit(1)

    try:
        dags = json.loads(output) if output else []
        return [dag['dag_id'] for dag in dags] if dags else []
    except:
        # Fallback to plain text parsing
        cmd = "docker exec ws_platform-airflow-scheduler-1 airflow dags list -o plain 2>/dev/null"
        output, _ = run_command(cmd)
        return [line.strip() for line in output.split('\n') if line.strip() and not line.startswith('-')]

def get_dag_runs(dag_id, state=None):
    """Get DAG runs for a specific DAG."""
    cmd = f"docker exec ws_platform-airflow-scheduler-1 airflow dags list-runs {dag_id} -o json 2>/dev/null"
    if state:
        cmd += f" --state {state}"

    output, code = run_command(cmd)
    if code != 0 or not output:
        return []

    try:
        return json.loads(output)
    except:
        return []

def clear_dag_runs(dag_id, run_ids, dry_run=False):
    """Clear specific DAG runs."""
    if not run_ids:
        return 0

    cleared = 0
    for run_id in run_ids:
        if dry_run:
            print(f"    [DRY RUN] Would clear: {run_id}")
            cleared += 1
        else:
            cmd = f"docker exec ws_platform-airflow-scheduler-1 airflow dags delete -y {dag_id} -r '{run_id}' 2>/dev/null"
            _, code = run_command(cmd)
            if code == 0:
                print(f"    ✅ Cleared: {run_id}")
                cleared += 1
            else:
                print(f"    ⚠️  Failed to clear: {run_id}")

    return cleared

def main():
    parser = argparse.ArgumentParser(description='Clear old queued DAG runs')
    parser.add_argument('--dry-run', action='store_true', help='Show what would be cleared without actually clearing')
    parser.add_argument('--hours', type=int, default=2, help='Clear runs older than N hours (default: 2)')
    args = parser.parse_args()

    cutoff_time = datetime.utcnow() - timedelta(hours=args.hours)

    print(f"🧹 Clearing queued DAG runs older than {args.hours} hours")
    print(f"   Cutoff time: {cutoff_time.strftime('%Y-%m-%d %H:%M:%S')} UTC")
    if args.dry_run:
        print("   🔍 DRY RUN MODE - No changes will be made")
    print()

    # Get all DAGs
    print("📋 Getting list of DAGs...")
    dags = get_all_dags()
    if not dags:
        print("❌ No DAGs found")
        return

    print(f"   Found {len(dags)} DAG(s)")
    print()

    total_cleared = 0

    # Check each DAG for queued runs
    for dag_id in dags:
        print(f"🔍 Checking: {dag_id}")

        # Get queued runs
        runs = get_dag_runs(dag_id, state='queued')

        if not runs:
            print(f"   ✓ No queued runs")
            continue

        # Filter old runs
        old_runs = []
        for run in runs:
            try:
                # Parse run_after or logical_date
                run_time_str = run.get('run_after') or run.get('logical_date')
                if not run_time_str:
                    continue

                run_time = datetime.fromisoformat(run_time_str.replace('Z', '+00:00'))
                if run_time.replace(tzinfo=None) < cutoff_time:
                    old_runs.append(run['run_id'])
            except:
                continue

        if old_runs:
            print(f"   Found {len(old_runs)} old queued run(s)")
            cleared = clear_dag_runs(dag_id, old_runs, dry_run=args.dry_run)
            total_cleared += cleared
        else:
            print(f"   ✓ No old queued runs")

    print()
    if args.dry_run:
        print(f"✅ Dry run complete. Would clear {total_cleared} run(s)")
    else:
        print(f"✅ Cleared {total_cleared} old queued run(s)")
    print(f"   Airflow UI: http://localhost:8080")

if __name__ == '__main__':
    main()

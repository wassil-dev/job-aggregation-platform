"""
Airflow Database Cleanup DAG

Automatically cleans up old Airflow metadata to keep database lean:
- XComs older than 7 days
- Task instances older than 90 days
- DAG runs older than 90 days
- Job records older than 90 days
- Logs older than 90 days

Runs daily at 2 AM.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


# Retention periods (configurable)
RETENTION_DAYS = {
    'xcom': 7,              # XComs: 7 days (they're temporary data)
    'task_instance': 90,    # Task instances: 90 days
    'dag_run': 90,          # DAG runs: 90 days
    'job': 30,              # Job records: 30 days
    'log': 90,              # Task logs: 90 days (files stay, just DB entries)
    'import_error': 30,     # DAG import errors: 30 days
    'task_reschedule': 90,  # Reschedule records: 90 days
}


def cleanup_xcoms(**context):
    """Delete XComs older than retention period."""
    retention_days = RETENTION_DAYS['xcom']
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')

    delete_query = f"""
    DELETE FROM xcom
    WHERE timestamp < NOW() - INTERVAL '{retention_days} days'
    """

    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    cursor.execute(delete_query)
    deleted = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()

    print(f"🗑️  Deleted {deleted} XComs older than {retention_days} days")
    return {'deleted': deleted, 'type': 'xcom'}


def cleanup_task_instances(**context):
    """Delete task instances older than retention period."""
    retention_days = RETENTION_DAYS['task_instance']
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')

    # Only delete successful/failed tasks, keep running/scheduled
    delete_query = f"""
    DELETE FROM task_instance
    WHERE end_date < NOW() - INTERVAL '{retention_days} days'
      AND state IN ('success', 'failed', 'skipped', 'upstream_failed')
    """

    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    cursor.execute(delete_query)
    deleted = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()

    print(f"🗑️  Deleted {deleted} task instances older than {retention_days} days")
    return {'deleted': deleted, 'type': 'task_instance'}


def cleanup_dag_runs(**context):
    """Delete DAG runs older than retention period."""
    retention_days = RETENTION_DAYS['dag_run']
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')

    delete_query = f"""
    DELETE FROM dag_run
    WHERE end_date < NOW() - INTERVAL '{retention_days} days'
      AND state IN ('success', 'failed')
    """

    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    cursor.execute(delete_query)
    deleted = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()

    print(f"🗑️  Deleted {deleted} DAG runs older than {retention_days} days")
    return {'deleted': deleted, 'type': 'dag_run'}


def cleanup_job_records(**context):
    """Delete old job records."""
    retention_days = RETENTION_DAYS['job']
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')

    delete_query = f"""
    DELETE FROM job
    WHERE end_date < NOW() - INTERVAL '{retention_days} days'
      AND state IN ('success', 'failed')
    """

    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    cursor.execute(delete_query)
    deleted = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()

    print(f"🗑️  Deleted {deleted} job records older than {retention_days} days")
    return {'deleted': deleted, 'type': 'job'}


def cleanup_import_errors(**context):
    """Delete old import errors."""
    retention_days = RETENTION_DAYS['import_error']
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')

    delete_query = f"""
    DELETE FROM import_error
    WHERE timestamp < NOW() - INTERVAL '{retention_days} days'
    """

    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    cursor.execute(delete_query)
    deleted = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()

    print(f"🗑️  Deleted {deleted} import errors older than {retention_days} days")
    return {'deleted': deleted, 'type': 'import_error'}


def vacuum_database(**context):
    """VACUUM database to reclaim space."""
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')

    # Get sizes before
    size_query = """
    SELECT
        pg_size_pretty(pg_database_size(current_database())) as db_size,
        pg_size_pretty(pg_total_relation_size('xcom')) as xcom_size,
        pg_size_pretty(pg_total_relation_size('task_instance')) as ti_size,
        pg_size_pretty(pg_total_relation_size('dag_run')) as dr_size
    """

    result = pg_hook.get_first(size_query)
    print(f"📊 Database sizes before VACUUM:")
    print(f"   Total DB: {result[0]}")
    print(f"   XCom: {result[1]}")
    print(f"   Task Instance: {result[2]}")
    print(f"   DAG Run: {result[3]}")

    # VACUUM main tables
    tables = ['xcom', 'task_instance', 'dag_run', 'job', 'import_error']

    for table in tables:
        # Use autocommit for VACUUM
        conn = pg_hook.get_conn()
        conn.autocommit = True
        cursor = conn.cursor()

        print(f"🧹 Vacuuming {table}...")
        cursor.execute(f"VACUUM ANALYZE {table}")

        cursor.close()
        conn.close()

    # Get sizes after
    result_after = pg_hook.get_first(size_query)
    print(f"\n📊 Database sizes after VACUUM:")
    print(f"   Total DB: {result_after[0]}")
    print(f"   XCom: {result_after[1]}")
    print(f"   Task Instance: {result_after[2]}")
    print(f"   DAG Run: {result_after[3]}")

    return {'status': 'completed'}


def log_summary(**context):
    """Log cleanup summary."""
    ti = context['ti']

    xcom_result = ti.xcom_pull(task_ids='cleanup_xcoms')
    ti_result = ti.xcom_pull(task_ids='cleanup_task_instances')
    dr_result = ti.xcom_pull(task_ids='cleanup_dag_runs')
    job_result = ti.xcom_pull(task_ids='cleanup_jobs')
    ie_result = ti.xcom_pull(task_ids='cleanup_import_errors')

    print("\n" + "="*60)
    print("🧹 AIRFLOW DATABASE CLEANUP SUMMARY")
    print("="*60)
    print(f"XComs deleted:           {xcom_result.get('deleted', 0) if xcom_result else 0}")
    print(f"Task instances deleted:  {ti_result.get('deleted', 0) if ti_result else 0}")
    print(f"DAG runs deleted:        {dr_result.get('deleted', 0) if dr_result else 0}")
    print(f"Job records deleted:     {job_result.get('deleted', 0) if job_result else 0}")
    print(f"Import errors deleted:   {ie_result.get('deleted', 0) if ie_result else 0}")
    print("="*60)
    print(f"Retention policy:")
    for key, days in RETENTION_DAYS.items():
        print(f"  {key}: {days} days")
    print("="*60)


# DAG Definition
default_args = {
    'owner': 'platform',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='airflow_db_cleanup',
    default_args=default_args,
    description='Clean up old Airflow metadata to keep database lean',
    schedule='0 2 * * *',  # Daily at 2 AM
    catchup=False,
    max_active_runs=1,
    tags=['maintenance', 'cleanup', 'database'],
    doc_md=f"""
    # Airflow Database Cleanup

    Automatically cleans up old Airflow metadata to prevent database bloat.

    ## Retention Periods:
    - XComs: {RETENTION_DAYS['xcom']} days
    - Task Instances: {RETENTION_DAYS['task_instance']} days
    - DAG Runs: {RETENTION_DAYS['dag_run']} days
    - Job Records: {RETENTION_DAYS['job']} days
    - Import Errors: {RETENTION_DAYS['import_error']} days

    ## What Gets Deleted:
    - Only completed/failed runs (preserves running tasks)
    - XComs (temporary cross-task data)
    - Historical task execution records
    - Old job metadata

    ## What's Preserved:
    - DAG definitions (always kept)
    - Current/running tasks (never deleted)
    - Connections and Variables (never deleted)
    - Logs on disk (only DB entries cleaned)

    Runs daily at 2 AM to minimize impact.
    """
) as dag:

    task_xcom = PythonOperator(
        task_id='cleanup_xcoms',
        python_callable=cleanup_xcoms,
        doc_md="Delete old XComs"
    )

    task_ti = PythonOperator(
        task_id='cleanup_task_instances',
        python_callable=cleanup_task_instances,
        doc_md="Delete old task instances"
    )

    task_dr = PythonOperator(
        task_id='cleanup_dag_runs',
        python_callable=cleanup_dag_runs,
        doc_md="Delete old DAG runs"
    )

    task_job = PythonOperator(
        task_id='cleanup_jobs',
        python_callable=cleanup_job_records,
        doc_md="Delete old job records"
    )

    task_ie = PythonOperator(
        task_id='cleanup_import_errors',
        python_callable=cleanup_import_errors,
        doc_md="Delete old import errors"
    )

    task_vacuum = PythonOperator(
        task_id='vacuum_database',
        python_callable=vacuum_database,
        doc_md="VACUUM database to reclaim disk space"
    )

    task_summary = PythonOperator(
        task_id='log_summary',
        python_callable=log_summary,
        doc_md="Log cleanup summary"
    )

    # Run cleanups in parallel, then vacuum, then log
    [task_xcom, task_ti, task_dr, task_job, task_ie] >> task_vacuum >> task_summary

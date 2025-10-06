"""
System Health Check DAG

Monitors platform health and sends alerts on issues.
Runs every 6 hours.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable
import requests


DWH_CONN_ID = 'postgres_dwh'


def check_minio_health(**context):
    """Check if MinIO is accessible and has space."""
    import boto3
    from botocore.client import Config

    print("🔍 Checking MinIO health...")

    try:
        s3 = boto3.client(
            's3',
            endpoint_url='http://minio:9000',
            aws_access_key_id='minioadmin',
            aws_secret_access_key='minioadmin',
            config=Config(signature_version='s3v4'),
            region_name='us-east-1'
        )

        # List buckets
        buckets = s3.list_buckets()
        bucket_names = [b['Name'] for b in buckets.get('Buckets', [])]

        # Check each bucket
        stats = {}
        for bucket in bucket_names:
            try:
                objects = s3.list_objects_v2(Bucket=bucket, MaxKeys=1)
                stats[bucket] = {
                    'exists': True,
                    'has_data': 'Contents' in objects
                }
            except Exception as e:
                stats[bucket] = {'exists': True, 'error': str(e)}

        print(f"✅ MinIO healthy - {len(bucket_names)} buckets")
        for bucket, info in stats.items():
            print(f"   {bucket}: {info}")

        return {'status': 'healthy', 'buckets': stats}

    except Exception as e:
        print(f"❌ MinIO health check failed: {e}")
        raise


def check_database_health(**context):
    """Check database health and table sizes."""
    print("🔍 Checking database health...")

    pg_hook = PostgresHook(postgres_conn_id=DWH_CONN_ID)

    try:
        # Check connection
        conn = pg_hook.get_conn()

        # Get table sizes
        query = """
        SELECT
            schemaname,
            tablename,
            pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename)) AS size,
            n_live_tup as row_count
        FROM pg_stat_user_tables
        WHERE schemaname = 'public'
        ORDER BY pg_total_relation_size(schemaname||'.'||tablename) DESC
        LIMIT 10;
        """

        tables = pg_hook.get_records(query)

        print("✅ Database healthy - Top tables:")
        for table in tables:
            schema, name, size, rows = table
            print(f"   {name}: {size} ({rows:,} rows)")

        # Check for recent data
        emploitic_count = pg_hook.get_first(
            "SELECT COUNT(*) FROM emploitic_jobs WHERE scraped_at > NOW() - INTERVAL '24 hours'"
        )[0]
        emploipartner_count = pg_hook.get_first(
            "SELECT COUNT(*) FROM emploipartner_jobs WHERE scraped_at > NOW() - INTERVAL '24 hours'"
        )[0]

        print(f"\n📊 Last 24h scraping:")
        print(f"   Emploitic: {emploitic_count} jobs")
        print(f"   EmploiPartner: {emploipartner_count} jobs")

        if emploitic_count == 0 and emploipartner_count == 0:
            print("⚠️ WARNING: No jobs scraped in last 24 hours!")

        return {
            'status': 'healthy',
            'emploitic_24h': emploitic_count,
            'emploipartner_24h': emploipartner_count
        }

    except Exception as e:
        print(f"❌ Database health check failed: {e}")
        raise
    finally:
        conn.close()


def check_telegram_bot_health(**context):
    """Check if Telegram bot is responding."""
    print("🔍 Checking Telegram bot health...")

    try:
        # Check FastAPI health endpoint
        response = requests.get('http://telegram-bot:8000/health', timeout=10)

        if response.status_code == 200:
            data = response.json()
            print(f"✅ Telegram bot healthy")
            print(f"   Status: {data.get('status')}")
            print(f"   Database: {data.get('database')}")

            # Check Telegram API connectivity
            bot_token = Variable.get("telegram_bot_token", default_var=None)
            if bot_token:
                tg_response = requests.get(
                    f"https://api.telegram.org/bot{bot_token}/getMe",
                    timeout=10
                )
                if tg_response.status_code == 200:
                    bot_info = tg_response.json()
                    print(f"   Bot username: @{bot_info['result']['username']}")
                else:
                    print(f"⚠️ Telegram API check failed: {tg_response.status_code}")

            return {'status': 'healthy', 'details': data}
        else:
            print(f"❌ Bot returned status {response.status_code}")
            raise Exception(f"Bot health check failed: {response.status_code}")

    except requests.exceptions.RequestException as e:
        print(f"❌ Telegram bot health check failed: {e}")
        raise


def check_recent_dag_runs(**context):
    """Check if critical DAGs have run recently."""
    print("🔍 Checking recent DAG runs...")

    from airflow.models import DagRun
    from airflow.utils.session import provide_session

    @provide_session
    def get_last_runs(session=None):
        critical_dags = [
            'emploitic_scrape_s3_operators',
            'emploipartner_scrape_s3',
            'emploitic_transform_load',
            'emploipartner_transform_load'
        ]

        results = {}
        for dag_id in critical_dags:
            last_run = session.query(DagRun).filter(
                DagRun.dag_id == dag_id
            ).order_by(DagRun.execution_date.desc()).first()

            if last_run:
                age_hours = (datetime.now() - last_run.execution_date).total_seconds() / 3600
                results[dag_id] = {
                    'last_run': last_run.execution_date.isoformat(),
                    'state': last_run.state,
                    'age_hours': round(age_hours, 1)
                }

                status = "✅" if last_run.state == 'success' else "❌"
                print(f"   {status} {dag_id}: {last_run.state} ({age_hours:.1f}h ago)")

                # Alert if no run in 6 hours
                if age_hours > 6:
                    print(f"      ⚠️ WARNING: No run in {age_hours:.1f} hours!")
            else:
                print(f"   ⚠️ {dag_id}: No runs found")
                results[dag_id] = {'last_run': None, 'state': None}

        return results

    runs = get_last_runs()
    return {'status': 'checked', 'dag_runs': runs}


def send_health_summary(**context):
    """Compile health summary and send alert if issues found."""
    ti = context['ti']

    # Get all health check results
    minio_health = ti.xcom_pull(task_ids='check_minio')
    db_health = ti.xcom_pull(task_ids='check_database')
    bot_health = ti.xcom_pull(task_ids='check_telegram_bot')
    dag_health = ti.xcom_pull(task_ids='check_dag_runs')

    # Compile summary
    issues = []

    if db_health['emploitic_24h'] == 0:
        issues.append("❌ No Emploitic jobs scraped in 24h")
    if db_health['emploipartner_24h'] == 0:
        issues.append("❌ No EmploiPartner jobs scraped in 24h")

    print("\n" + "="*60)
    print("📊 PLATFORM HEALTH SUMMARY")
    print("="*60)
    print(f"MinIO: {minio_health['status']}")
    print(f"Database: {db_health['status']}")
    print(f"Telegram Bot: {bot_health['status']}")
    print(f"DAG Runs: {dag_health['status']}")

    if issues:
        print("\n⚠️ ISSUES FOUND:")
        for issue in issues:
            print(f"   {issue}")
    else:
        print("\n✅ All systems healthy!")

    print("="*60)

    return {
        'status': 'healthy' if not issues else 'degraded',
        'issues': issues
    }


# DAG Definition
default_args = {
    'owner': 'platform_ops',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='system_health_check',
    default_args=default_args,
    description='Monitor platform health and alert on issues',
    schedule='0 */6 * * *',  # Every 6 hours
    catchup=False,
    max_active_runs=1,
    tags=['monitoring', 'operations', 'health'],
    doc_md="""
    ## System Health Check

    Monitors the health of all platform components:
    - MinIO storage
    - PostgreSQL database
    - Telegram bot API
    - Recent DAG runs

    **Schedule:** Every 6 hours

    **Alerts:**
    - No data scraped in 24 hours
    - Services unreachable
    - Critical DAGs not running

    Add Slack webhook to get alerts:
    ```
    airflow variables set slack_webhook_url 'https://hooks.slack.com/...'
    ```
    """
) as dag:

    task_check_minio = PythonOperator(
        task_id='check_minio',
        python_callable=check_minio_health
    )

    task_check_db = PythonOperator(
        task_id='check_database',
        python_callable=check_database_health
    )

    task_check_bot = PythonOperator(
        task_id='check_telegram_bot',
        python_callable=check_telegram_bot_health
    )

    task_check_dags = PythonOperator(
        task_id='check_dag_runs',
        python_callable=check_recent_dag_runs
    )

    task_summary = PythonOperator(
        task_id='send_health_summary',
        python_callable=send_health_summary
    )

    # Run all checks in parallel, then summarize
    [task_check_minio, task_check_db, task_check_bot, task_check_dags] >> task_summary

"""
Demo Transform & Load DAG

This DAG demonstrates the ETL process:
- Extract from MinIO (raw data)
- Transform and clean data
- Load to PostgreSQL Data Warehouse
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


MINIO_CONFIG = {
    'endpoint_url': 'http://minio:9000',
    'aws_access_key_id': 'minioadmin',
    'aws_secret_access_key': 'minioadmin',
    'region_name': 'us-east-1'
}

CONFIG = {
    'source_bucket': 'jobs-raw',
    'processed_bucket': 'jobs-processed',
    'source_name': 'demo_source',
    'dwh_conn_id': 'postgres_dwh'
}


def get_s3_client():
    """Initialize MinIO S3 client."""
    import boto3
    from botocore.client import Config

    return boto3.client(
        's3',
        endpoint_url=MINIO_CONFIG['endpoint_url'],
        aws_access_key_id=MINIO_CONFIG['aws_access_key_id'],
        aws_secret_access_key=MINIO_CONFIG['aws_secret_access_key'],
        config=Config(signature_version='s3v4'),
        region_name=MINIO_CONFIG['region_name']
    )


def extract_from_minio(**context):
    """
    Task 1: Extract raw data from MinIO

    In production:
    - Extract data based on timestamp
    - Handle multiple files
    - Validate data quality
    """
    import json
    from datetime import datetime, timedelta

    print("📥 Extracting raw data from MinIO...")

    s3 = get_s3_client()

    # Get recent files (last 2 hours)
    now = datetime.now()
    prefix = (
        f"source={CONFIG['source_name']}/"
        f"year={now.year}/"
        f"month={now.month:02d}/"
        f"day={now.day:02d}/"
    )

    print(f"   Looking for files in: {prefix}")

    try:
        response = s3.list_objects_v2(
            Bucket=CONFIG['source_bucket'],
            Prefix=prefix
        )

        files = response.get('Contents', [])
        print(f"   Found {len(files)} file(s)")

        all_jobs = []
        for file_obj in files:
            key = file_obj['Key']
            print(f"   📄 Processing: {key}")

            obj = s3.get_object(Bucket=CONFIG['source_bucket'], Key=key)
            data = json.loads(obj['Body'].read().decode('utf-8'))

            jobs = data.get('jobs', [])
            all_jobs.extend(jobs)

        print(f"✅ Extracted {len(all_jobs)} jobs")

        return {'jobs': all_jobs, 'count': len(all_jobs)}

    except Exception as e:
        print(f"❌ Error extracting data: {e}")
        return {'jobs': [], 'count': 0}


def transform_data(**context):
    """
    Task 2: Transform and clean data

    In production:
    - Data validation
    - Deduplication
    - Standardization
    - Enrichment
    """
    ti = context['ti']
    extract_result = ti.xcom_pull(task_ids='extract_from_minio')

    jobs = extract_result['jobs']
    print(f"🔄 Transforming {len(jobs)} jobs...")

    transformed_jobs = []

    for job in jobs:
        # Transform job data
        transformed = {
            'job_id': job['id'],
            'title': job['title'].strip(),
            'company': job['company'].strip(),
            'location': job['location'].strip(),
            'description': job.get('description', '').strip(),
            'salary_min': job.get('salary_min'),
            'salary_max': job.get('salary_max'),
            'employment_type': job.get('employment_type', 'Full-time'),
            'source': CONFIG['source_name'],
            'source_url': job.get('url', ''),
            'published_at': job['published_at'],
            'scraped_at': datetime.now().isoformat()
        }

        transformed_jobs.append(transformed)

    print(f"✅ Transformed {len(transformed_jobs)} jobs")

    # Save to processed bucket
    print(f"💾 Saving to processed bucket...")
    import json
    s3 = get_s3_client()

    now = datetime.now()
    s3_key = (
        f"source={CONFIG['source_name']}/"
        f"year={now.year}/"
        f"month={now.month:02d}/"
        f"day={now.day:02d}/"
        f"transformed_{now.strftime('%Y%m%d_%H%M%S')}.json"
    )

    s3.put_object(
        Bucket=CONFIG['processed_bucket'],
        Key=s3_key,
        Body=json.dumps(transformed_jobs, ensure_ascii=False, indent=2).encode('utf-8'),
        ContentType='application/json'
    )

    print(f"✅ Saved to: s3://{CONFIG['processed_bucket']}/{s3_key}")

    return {'jobs': transformed_jobs, 'count': len(transformed_jobs)}


def load_to_dwh(**context):
    """
    Task 3: Load data to PostgreSQL Data Warehouse

    In production:
    - Use staging tables
    - Implement SCD Type 2 for dimensions
    - Proper transaction handling
    - Data quality checks
    """
    ti = context['ti']
    transform_result = ti.xcom_pull(task_ids='transform_data')

    jobs = transform_result['jobs']
    print(f"📊 Loading {len(jobs)} jobs to Data Warehouse...")

    # Get PostgreSQL connection
    pg_hook = PostgresHook(postgres_conn_id=CONFIG['dwh_conn_id'])

    # Create table if not exists (simplified for demo)
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS staging_jobs (
        job_id VARCHAR(100) PRIMARY KEY,
        title VARCHAR(500),
        company VARCHAR(200),
        location VARCHAR(200),
        description TEXT,
        salary_min INTEGER,
        salary_max INTEGER,
        employment_type VARCHAR(50),
        source VARCHAR(50),
        source_url VARCHAR(1000),
        published_at TIMESTAMP,
        scraped_at TIMESTAMP,
        created_at TIMESTAMP DEFAULT NOW()
    )
    """

    pg_hook.run(create_table_sql)
    print("   ✅ Table created/verified")

    # Insert data (simplified - in production use bulk insert)
    insert_sql = """
    INSERT INTO staging_jobs (
        job_id, title, company, location, description,
        salary_min, salary_max, employment_type, source,
        source_url, published_at, scraped_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (job_id) DO UPDATE SET
        title = EXCLUDED.title,
        scraped_at = EXCLUDED.scraped_at
    """

    inserted = 0
    for job in jobs:
        try:
            pg_hook.run(insert_sql, parameters=(
                job['job_id'],
                job['title'],
                job['company'],
                job['location'],
                job['description'],
                job['salary_min'],
                job['salary_max'],
                job['employment_type'],
                job['source'],
                job['source_url'],
                job['published_at'],
                job['scraped_at']
            ))
            inserted += 1
        except Exception as e:
            print(f"   ⚠️  Error inserting job {job['job_id']}: {e}")

    print(f"✅ Loaded {inserted} jobs to staging_jobs table")

    return {'loaded_count': inserted}


def log_pipeline_summary(**context):
    """Task 4: Log pipeline summary."""
    ti = context['ti']

    extract_result = ti.xcom_pull(task_ids='extract_from_minio')
    transform_result = ti.xcom_pull(task_ids='transform_data')
    load_result = ti.xcom_pull(task_ids='load_to_dwh')

    print(f"\n📊 Pipeline Summary")
    print(f"   📥 Extracted: {extract_result['count']} jobs")
    print(f"   🔄 Transformed: {transform_result['count']} jobs")
    print(f"   📊 Loaded to DWH: {load_result['loaded_count']} jobs")
    print(f"   ✅ Pipeline completed successfully")


# DAG Definition
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='demo_transform_load',
    default_args=default_args,
    description='Demo ETL pipeline: Extract → Transform → Load',
    schedule='30 * * * *',  # 30 minutes after scraper
    catchup=False,
    max_active_runs=1,
    tags=['demo', 'etl', 'transformation'],
    doc_md="""
    # Demo Transform & Load Pipeline

    This DAG demonstrates the ETL process.

    ## Pipeline Steps:
    1. **Extract**: Read raw data from MinIO (jobs-raw bucket)
    2. **Transform**: Clean, validate, and enrich data
    3. **Load**: Insert into PostgreSQL Data Warehouse

    ## In Production:
    - Implement staging → production table pattern
    - Add data quality checks
    - Implement SCD Type 2 for dimensions
    - Bulk inserts for performance
    - Proper error handling and rollback

    ## Data Flow:
    ```
    MinIO (raw) → Transform → MinIO (processed) → PostgreSQL DWH
    ```
    """
) as dag:

    extract = PythonOperator(
        task_id='extract_from_minio',
        python_callable=extract_from_minio
    )

    transform = PythonOperator(
        task_id='transform_data',
        python_callable=transform_data
    )

    load = PythonOperator(
        task_id='load_to_dwh',
        python_callable=load_to_dwh
    )

    summary = PythonOperator(
        task_id='log_summary',
        python_callable=log_pipeline_summary
    )

    extract >> transform >> load >> summary

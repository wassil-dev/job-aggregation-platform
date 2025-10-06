"""
Demo Job Scraper DAG

This is a demonstration DAG showing the scraping architecture.
In production, this would scrape real job boards.
"""

from datetime import datetime, timedelta
import json
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


# Configuration
MINIO_CONFIG = {
    'endpoint_url': 'http://minio:9000',
    'aws_access_key_id': 'minioadmin',
    'aws_secret_access_key': 'minioadmin',
    'region_name': 'us-east-1'
}

SCRAPER_CONFIG = {
    'bucket': 'jobs-raw',
    'source_name': 'demo_source',
    'page_size': 50,
    'max_pages': 5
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


def generate_s3_key(date: datetime, filename: str) -> str:
    """Generate partitioned S3 key."""
    return (
        f"source={SCRAPER_CONFIG['source_name']}/"
        f"year={date.year}/"
        f"month={date.month:02d}/"
        f"day={date.day:02d}/"
        f"{filename}"
    )


def generate_demo_jobs(page: int, count: int = 50) -> list:
    """Generate demo job data."""
    import random

    companies = ['TechCorp', 'DataInc', 'CloudSoft', 'AILabs', 'DevOps Co']
    job_titles = [
        'Data Engineer', 'Software Engineer', 'DevOps Engineer',
        'ML Engineer', 'Backend Developer', 'Full Stack Developer'
    ]
    locations = ['Remote', 'New York', 'San Francisco', 'London', 'Paris']

    jobs = []
    for i in range(count):
        job_id = (page - 1) * count + i + 1
        jobs.append({
            'id': f'DEMO_{job_id:06d}',
            'title': random.choice(job_titles),
            'company': random.choice(companies),
            'location': random.choice(locations),
            'description': f'Demo job description for position {job_id}',
            'salary_min': random.randint(50, 100) * 1000,
            'salary_max': random.randint(100, 200) * 1000,
            'published_at': datetime.now().isoformat(),
            'url': f'https://example.com/jobs/{job_id}',
            'employment_type': random.choice(['Full-time', 'Contract', 'Part-time'])
        })

    return jobs


def scrape_demo_jobs(**context):
    """
    Task 1: Scrape demo job data

    In production, this would:
    - Call real job board APIs
    - Handle pagination
    - Implement rate limiting
    - Handle authentication
    """
    from time import sleep

    now = datetime.now()
    scrape_id = now.strftime('%Y%m%d_%H%M%S')

    print(f"🔍 Scraping demo jobs")
    print(f"   Scrape ID: {scrape_id}")
    print(f"   Timestamp: {now}")

    all_jobs = []

    # Simulate multi-page scraping
    for page in range(1, SCRAPER_CONFIG['max_pages'] + 1):
        print(f"\n📄 Fetching page {page}...")

        # Generate demo data (in production: API call)
        jobs = generate_demo_jobs(page, SCRAPER_CONFIG['page_size'])

        print(f"   Found {len(jobs)} jobs")
        all_jobs.extend(jobs)

        # Simulate rate limiting
        if page < SCRAPER_CONFIG['max_pages']:
            sleep(0.5)

    # Save to MinIO
    print(f"\n💾 Saving {len(all_jobs)} jobs to MinIO...")
    s3 = get_s3_client()

    filename = f"scrape_{scrape_id}.json"
    s3_key = generate_s3_key(now, filename)

    data = {
        'scrape_id': scrape_id,
        'timestamp': now.isoformat(),
        'source': SCRAPER_CONFIG['source_name'],
        'total_jobs': len(all_jobs),
        'jobs': all_jobs
    }

    s3.put_object(
        Bucket=SCRAPER_CONFIG['bucket'],
        Key=s3_key,
        Body=json.dumps(data, ensure_ascii=False, indent=2).encode('utf-8'),
        ContentType='application/json',
        Metadata={
            'scrape_id': scrape_id,
            'job_count': str(len(all_jobs))
        }
    )

    print(f"✅ Saved to: s3://{SCRAPER_CONFIG['bucket']}/{s3_key}")

    # Return metadata via XCom
    return {
        'scrape_id': scrape_id,
        's3_key': s3_key,
        'total_jobs': len(all_jobs)
    }


def log_summary(**context):
    """Task 2: Log scraping summary."""
    ti = context['ti']
    result = ti.xcom_pull(task_ids='scrape_demo')

    print(f"\n📊 Scraping Summary")
    print(f"   ✅ Successfully scraped {result['total_jobs']} jobs")
    print(f"   📁 Stored in: {result['s3_key']}")
    print(f"   🆔 Scrape ID: {result['scrape_id']}")


# DAG Definition
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='demo_scraper',
    default_args=default_args,
    description='Demo job scraper showing data ingestion architecture',
    schedule='0 * * * *',  # Every hour
    catchup=False,
    max_active_runs=1,
    tags=['demo', 'scraping', 'ingestion'],
    doc_md="""
    # Demo Job Scraper

    This DAG demonstrates the job scraping architecture.

    ## What it does:
    1. Generates demo job data (simulates API scraping)
    2. Saves data to MinIO in partitioned structure
    3. Logs summary statistics

    ## In Production:
    - Replace `generate_demo_jobs()` with real API calls
    - Implement proper authentication
    - Add error handling for API failures
    - Implement incremental scraping logic

    ## Data Flow:
    ```
    Demo Generator → MinIO (jobs-raw/source=demo/year/month/day/)
    ```
    """
) as dag:

    task_scrape = PythonOperator(
        task_id='scrape_demo',
        python_callable=scrape_demo_jobs,
        doc_md="Scrape demo jobs and save to MinIO"
    )

    task_log = PythonOperator(
        task_id='log_summary',
        python_callable=log_summary,
        doc_md="Log scraping summary"
    )

    task_scrape >> task_log

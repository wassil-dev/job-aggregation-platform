# Job Aggregation Platform

A production data pipeline for scraping, processing, and aggregating job listings from multiple job boards. Built with Apache Airflow 3.1.0, MinIO for data lake storage, PostgreSQL for the data warehouse, and a Telegram bot for job notifications.

## What This Does

This platform collects job postings from various job boards, cleans and deduplicates the data, and sends notifications to users via Telegram bot. It's designed to automatically notify you of new jobs matching your criteria without having to check each site manually.

## Tech Stack

- **Apache Airflow 3.1.0** - Orchestrates the data pipelines
- **MinIO** - S3-compatible object storage for raw and processed data
- **PostgreSQL 16** - Two databases (Airflow metadata + Data warehouse)
- **FastAPI** - Powers the Telegram bot backend
- **Docker Compose** - Everything runs in containers

## Architecture

```
Job Board APIs
    ↓
Airflow Scrapers → MinIO (raw data)
    ↓
Transform DAGs → MinIO (processed)
    ↓
Load to PostgreSQL
    ↓
Telegram Bot (search interface)
```

## Getting Started

### Requirements

- Docker & Docker Compose installed
- At least 4GB RAM available
- Python 3.12+ if you want to develop locally

### Quick Setup

```bash
# Clone the repo
git clone <repo-url>
cd job-aggregation-platform

# Set up environment
cp .env.example .env

# Generate Fernet key for Airflow
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Edit .env and paste the key, set passwords
nano .env

# Start everything
docker compose up -d

# Wait about a minute for services to start
docker compose ps
```

### Access the Services

- **Airflow UI**: http://localhost:8080 (airflow/airflow)
- **MinIO Console**: http://localhost:9001 (minioadmin/minioadmin)
- **Bot Health Check**: http://localhost:8000/health

### Set Up Airflow Connections

Go to Airflow UI → Admin → Connections and add connections as needed by your DAGs (MinIO S3, PostgreSQL, etc.)

## Project Structure

```
├── dags/                      # Airflow pipeline definitions
│   ├── *_scrape_*.py         # Scraper DAGs
│   ├── *_transform_load.py   # ETL DAGs
│   ├── system_health_check.py
│   ├── airflow_db_cleanup.py
│   └── common/               # Shared utilities
├── telegram_bot/             # Bot service
├── scripts/                  # Ops scripts
│   ├── safe_shutdown.sh
│   ├── safe_restart.sh
│   └── ...
├── docker-compose.yml
├── Dockerfile
└── requirements.txt
```

## How It Works

### 1. Scraping

Scraper DAGs run hourly to fetch new job listings from configured sources. Raw JSON data gets stored in MinIO organized by source and date:

```
jobs-raw/
  source=example_site/
    year=2025/
      month=01/
        day=15/
          page_001_20250115_120000.json
```

### 2. Transform & Load

Transform DAGs run 30 minutes after scrapers to:
- Clean and normalize the data
- Extract structured info (salary, location, etc.)
- Deduplicate based on job description similarity
- Load into PostgreSQL staging tables
- Merge into production tables

### 3. Job Notifications via Telegram

The bot monitors the data warehouse for new jobs and sends notifications to subscribed users based on their preferences.

## Operations

### Normal Start/Stop

```bash
docker compose up -d    # Start
docker compose down     # Stop
```

### Safe Restart (Important!)

If the server was down for a while, use this to prevent Airflow from running all missed schedules:

```bash
./scripts/safe_restart.sh
```

Or manually:
```bash
./scripts/pause_all_dags.sh
docker compose down
docker compose up -d
./scripts/unpause_all_dags.sh
```

### Monitoring

```bash
# Check services
docker compose ps

# View logs
docker compose logs -f airflow-scheduler

# Check a specific DAG
docker exec ws_platform-airflow-scheduler-1 airflow dags list
```

### Maintenance

The `airflow_db_cleanup` DAG runs daily at 2 AM to clean old logs and task instances. You can also trigger it manually if needed.

## Configuration

Main settings are in `docker-compose.yml` under environment variables:

- Parallelism and concurrency limits
- Resource constraints (CPU/memory)
- Database connections

Each DAG has config at the top of the file for things like:
- API endpoints
- Bucket names
- Schedule intervals
- Retry behavior

## Adding a New Source

1. Copy an existing scraper DAG (e.g., `emploitic_scrape_s3_operators.py`)
2. Update the config section with new API details
3. Modify the scraping logic for the new source
4. Create a corresponding transform DAG
5. Test it thoroughly
6. Deploy

## Common Issues

**DAG isn't running:**
- Check if it's paused in the Airflow UI
- Look at the DAG's last run to see if there are errors
- Check scheduler health: `docker exec ws_platform-airflow-scheduler-1 airflow jobs check --job-type SchedulerJob`

**Can't access MinIO:**
- Make sure it's running: `docker ps | grep minio`
- Check the connection in Airflow UI → Admin → Connections → minio_s3

**Database errors:**
- Verify postgres containers are healthy: `docker ps | grep postgres`
- Check credentials in `.env`

## Scaling Considerations

Current setup runs on a single server with LocalExecutor. It handles:
- Multiple scrapers running hourly
- Transform/load jobs
- Bot queries
- About 1000 tasks per day

If you need more capacity:
- Switch to CeleryExecutor with Redis for distributed workers
- Move to managed services (RDS, S3) instead of self-hosted
- Split Airflow components across multiple servers
- Use Kubernetes for auto-scaling

## Development

To work on the DAGs locally:

```bash
# DAGs are in ./dags and mounted to containers
# Edit files locally, they'll be picked up by Airflow

# Test a DAG
docker exec ws_platform-airflow-scheduler-1 airflow dags test <dag-id> 2025-01-01

# Test a specific task
docker exec ws_platform-airflow-scheduler-1 airflow tasks test <dag-id> <task-id> 2025-01-01
```

## Documentation

- [Architecture](docs/ARCHITECTURE.md) - How the system works
- [Deployment](docs/DEPLOYMENT.md) - Setup and installation guide

## License

MIT

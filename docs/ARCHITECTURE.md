# Architecture Overview

## System Components

### Airflow 3.1.0

This project uses Airflow 3.0's new architecture with separated components:

- **API Server**: Hosts the web UI and REST API (port 8080)
- **Scheduler**: Triggers DAG runs on schedule
- **DAG Processor**: Parses DAG files (runs separately from scheduler for better performance)
- **Triggerer**: Handles async/deferrable tasks

**Executor**: LocalExecutor (suitable for single-server deployment)

### Data Storage

**MinIO (S3-compatible storage)**
- Stores raw scraped data from job boards
- Stores processed/transformed data
- Organized by source and date partitions

```
jobs-raw/
  source=example_site/
    year=2025/
      month=01/
        day=15/
          *.json

jobs-processed/
  (same structure)
```

**PostgreSQL**
- Database 1: Airflow metadata (DAG runs, task instances, etc.)
- Database 2: Data warehouse for job listings

### Telegram Bot

FastAPI application that sends job notifications to users. Monitors PostgreSQL data warehouse for new jobs and notifies subscribed users.

## Data Flow

```
Job Board API
    ↓
Scraper DAG (hourly) → MinIO raw/
    ↓
Transform DAG (+30min) → Clean data → MinIO processed/
    ↓
Load to PostgreSQL
    ↓
Telegram Bot checks for new jobs → Sends notifications to users
```

### 1. Scraping

- DAGs run every hour (or configured schedule)
- Call job board APIs
- Save raw JSON to MinIO
- Partition by source, year, month, day

### 2. Transform

- Runs 30 minutes after scraper
- Read raw data from MinIO
- Clean and normalize (company names, locations, etc.)
- Deduplicate based on job description similarity
- Save processed data to MinIO
- Load to PostgreSQL staging table

### 3. Load

- Merge from staging to production table
- Handle duplicates with UPSERT logic
- Update metadata (scraped_at timestamp, etc.)

### 4. Notifications

- Bot monitors PostgreSQL for new jobs
- Matches jobs against user preferences
- Sends notifications via Telegram

## Scalability

**Current setup**: Single server, LocalExecutor
- Good for 50-100 DAGs
- ~1000 tasks per day
- 4GB RAM, 2 CPU cores

**To scale up**:
- Switch to CeleryExecutor with Redis
- Add worker nodes
- Move to managed services (AWS RDS, S3)
- Use Kubernetes for auto-scaling

## Resource Management

Set in `docker-compose.yml`:

- CPU limits per service (prevents runaway processes)
- Memory limits (prevents OOM)
- Max active runs per DAG (default: 1)
- Task parallelism limits

## Network

All services run in Docker's default bridge network. Only exposed ports:

- 8080 (Airflow UI)
- 9000 (MinIO API)
- 9001 (MinIO Console)
- 5433 (PostgreSQL DWH)
- 8000 (Telegram Bot)

## Security Notes

**Current state**: Development setup with basic auth

**For production**:
- Use SSL/TLS for all connections
- Change all default passwords
- Use secrets management (Vault, AWS Secrets Manager)
- Set up VPN or firewall for admin access
- Enable audit logging

## Backup Strategy

**What to backup**:
- PostgreSQL databases (both metadata and DWH)
- MinIO buckets (raw data especially)
- DAG files (already in git)
- Environment configs

**How**:
- PostgreSQL: `pg_dump` daily
- MinIO: Bucket replication or snapshots
- Keep at least 7 days of backups

# Architecture Documentation

## System Overview

This data pipeline is built with a modern, scalable architecture designed for production workloads.

## Components

### 1. Apache Airflow 3.1.0

**Architecture Type**: Airflow 3.0 (DAG Processor Pattern)

#### Services:
- **API Server** (`airflow-apiserver`): Serves the web UI and REST API
- **Scheduler** (`airflow-scheduler`): Triggers DAG runs based on schedules
- **DAG Processor** (`airflow-dag-processor`): Parses DAG files (separate from scheduler)
- **Triggerer** (`airflow-triggerer`): Handles async/deferrable operators

**Executor**: `LocalExecutor` (for single-server deployment)

**Why Airflow 3.0?**
- Better performance with separated DAG processing
- Lower memory footprint
- Improved scalability
- Cleaner separation of concerns

### 2. Data Storage

#### MinIO (S3-compatible Object Storage)
```
Buckets:
├── jobs-raw/           # Raw scraped data
│   └── source=X/
│       └── year=YYYY/
│           └── month=MM/
│               └── day=DD/
│                   └── *.json
│
├── jobs-processed/     # Transformed data
│   └── source=X/
│       └── year=YYYY/
│           └── month=MM/
│               └── day=DD/
│                   └── *.json
│
└── airflow-logs/       # Airflow task logs (optional)
```

**Why MinIO?**
- S3-compatible API (easy migration to AWS S3)
- Self-hosted (data sovereignty)
- High performance
- Cost-effective for large datasets

#### PostgreSQL 16 (Dual Databases)

**Database 1: Airflow Metadata**
- Stores DAG definitions, task instances, logs
- Critical for Airflow operation
- Regular backups essential

**Database 2: Data Warehouse**
```sql
-- Star Schema Design

-- Fact Tables
fact_jobs (
    job_sk BIGSERIAL PRIMARY KEY,
    job_id VARCHAR(100) UNIQUE,
    company_sk INTEGER,
    location_sk INTEGER,
    published_date DATE,
    salary_min INTEGER,
    salary_max INTEGER,
    ...
)

-- Dimension Tables
dim_companies (
    company_sk SERIAL PRIMARY KEY,
    company_name VARCHAR(200),
    industry VARCHAR(100),
    ...
)

dim_locations (
    location_sk SERIAL PRIMARY KEY,
    city VARCHAR(100),
    country VARCHAR(100),
    ...
)
```

### 3. Telegram Bot (FastAPI)

**Components**:
- FastAPI application
- Bot handlers for user commands
- Direct connection to Data Warehouse
- Health check endpoint

**User Interface Flow**:
```
User → Telegram → Bot Handler → PostgreSQL DWH → Results → User
```

## Data Flow

### Scraping Pipeline (Hourly)

```
1. Scheduler triggers DAG
2. Scraper calls job board API
3. Raw JSON saved to MinIO (jobs-raw)
4. Metadata stored in XCom
5. Success notification (optional)
```

### Transform Pipeline (30 min after scraping)

```
1. Extract: Read from MinIO (jobs-raw)
2. Transform:
   - Clean data
   - Validate schema
   - Deduplicate
   - Standardize fields
3. Load Staging: Save to MinIO (jobs-processed)
4. Load DWH: Insert to PostgreSQL staging tables
5. Merge to Production: Update fact/dim tables
```

### Query Pipeline (On-demand)

```
User → Telegram Bot → SQL Query → DWH → Results → User
```

## Network Architecture

```
┌─────────────────────────────────────────────────────┐
│                   Docker Network                     │
│                                                      │
│  ┌──────────────┐    ┌──────────────┐              │
│  │   Airflow    │    │   Postgres   │              │
│  │   API:8080   │    │   Meta:5432  │              │
│  └──────────────┘    └──────────────┘              │
│                                                      │
│  ┌──────────────┐    ┌──────────────┐              │
│  │    MinIO     │    │   Postgres   │              │
│  │  API:9000    │    │   DWH:5432   │              │
│  │  Console:9001│    │              │              │
│  └──────────────┘    └──────────────┘              │
│                                                      │
│  ┌──────────────┐                                   │
│  │ Telegram Bot │                                   │
│  │    :8000     │                                   │
│  └──────────────┘                                   │
│                                                      │
└─────────────────────────────────────────────────────┘
         │
         │ Exposed Ports
         ▼
  8080 (Airflow UI)
  9000 (MinIO API)
  9001 (MinIO Console)
  5433 (PostgreSQL DWH)
```

## Scaling Strategies

### Current Setup (Single Server)
- **Resources**: 4GB RAM, 2 CPU cores
- **Capacity**: ~50 DAGs, ~1000 tasks/day
- **Cost**: Low (self-hosted)

### Scale Up (Vertical)
- Increase server resources
- Up to 16GB RAM, 8 CPU cores
- **Capacity**: ~200 DAGs, ~10,000 tasks/day

### Scale Out (Horizontal)

#### Option 1: CeleryExecutor
```
┌──────────────┐
│  Scheduler   │
└──────┬───────┘
       │
       ▼
┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│   Worker 1   │    │   Worker 2   │    │   Worker N   │
└──────────────┘    └──────────────┘    └──────────────┘
       │                   │                   │
       └───────────────────┴───────────────────┘
                           │
                           ▼
                    ┌──────────────┐
                    │    Redis     │
                    └──────────────┘
```

#### Option 2: KubernetesExecutor
- Deploy to Kubernetes
- Auto-scaling based on load
- Pod-per-task isolation
- Better resource utilization

#### Option 3: Cloud Migration
- AWS: S3 + RDS + MWAA (Managed Airflow)
- GCP: GCS + CloudSQL + Composer
- Azure: Blob + Azure Database + Data Factory

## Security Considerations

### Current (Development)
- Basic authentication
- Internal network only
- No SSL/TLS

### Production Requirements
1. **Authentication**:
   - OAuth2/SSO integration
   - Role-based access control (RBAC)
   - API key management

2. **Encryption**:
   - SSL/TLS for all connections
   - Fernet key for Airflow secrets
   - Encrypted database connections

3. **Network**:
   - VPC/Private network
   - Firewall rules
   - VPN for admin access

4. **Secrets Management**:
   - HashiCorp Vault
   - AWS Secrets Manager
   - Azure Key Vault

5. **Monitoring**:
   - Prometheus + Grafana
   - ELK stack for logs
   - Alert manager

## Performance Optimization

### Database
- Connection pooling (pgBouncer)
- Read replicas for analytics
- Partitioning for large tables
- Proper indexing

### Airflow
- DAG serialization enabled
- Smart sensors for efficiency
- Proper task concurrency limits
- XCom minimization

### MinIO
- Multi-part uploads for large files
- Lifecycle policies for old data
- Replication for HA
- CDN for frequent access

## Disaster Recovery

### Backup Strategy
```
Daily:
- PostgreSQL dumps (both DBs)
- MinIO bucket snapshots
- Airflow DAG files (git)

Weekly:
- Full system backup
- Test restore procedures

Monthly:
- Offsite backup copy
- DR drill
```

### Recovery Procedures
1. PostgreSQL: Restore from pg_dump
2. MinIO: Restore from snapshots
3. Airflow: Redeploy from git + restore metadata DB
4. RTO: < 4 hours
5. RPO: < 24 hours

## Technology Choices Rationale

| Technology | Why Chosen | Alternatives |
|------------|------------|--------------|
| **Airflow** | Industry standard, Python-based, extensive integrations | Prefect, Dagster, Luigi |
| **MinIO** | S3-compatible, self-hosted, cost-effective | AWS S3, GCS, Azure Blob |
| **PostgreSQL** | Reliable, feature-rich, good performance | MySQL, ClickHouse, BigQuery |
| **Docker** | Easy deployment, reproducible environments | Kubernetes, bare metal |
| **FastAPI** | Modern, fast, async support | Flask, Django, Express |

## Future Enhancements

1. **Data Quality**:
   - Great Expectations integration
   - Automated schema validation
   - Data profiling dashboard

2. **Observability**:
   - OpenTelemetry tracing
   - Custom metrics dashboard
   - Anomaly detection

3. **Automation**:
   - Auto-scaling based on queue depth
   - Dynamic DAG generation
   - ML-based task duration prediction

4. **Data Products**:
   - GraphQL API layer
   - Real-time streaming (Kafka)
   - Data catalog (DataHub/Amundsen)

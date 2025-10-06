# Deployment Guide

## Prerequisites

### System Requirements
- **OS**: Linux (Ubuntu 20.04+, Debian, CentOS) or macOS
- **RAM**: Minimum 4GB, Recommended 8GB+
- **CPU**: Minimum 2 cores, Recommended 4+ cores
- **Disk**: Minimum 20GB free space
- **Docker**: Version 20.10+
- **Docker Compose**: Version 2.0+

### Software Dependencies
```bash
# Install Docker
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh

# Install Docker Compose
sudo curl -L "https://github.com/docker/compose/releases/latest/download/docker-compose-$(uname -s)-$(uname -m)" -o /usr/local/bin/docker-compose
sudo chmod +x /usr/local/bin/docker-compose

# Verify installations
docker --version
docker-compose --version
```

## Quick Start (Development)

### 1. Clone Repository
```bash
git clone <repository-url>
cd data-pipeline-portfolio
```

### 2. Configure Environment
```bash
# Copy environment template
cp .env.example .env

# Generate Fernet key for Airflow
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Edit .env and add the generated key
nano .env
```

**Minimum Required Variables:**
```env
AIRFLOW__CORE__FERNET_KEY=<generated-key>
AIRFLOW__API_AUTH__JWT_SECRET=<random-string>
POSTGRES_PASSWORD=<strong-password>
DWH_POSTGRES_PASSWORD=<strong-password>
MINIO_ROOT_PASSWORD=<strong-password>
```

### 3. Set Permissions
```bash
# Create required directories
mkdir -p logs dags plugins config

# Set proper ownership (Linux only)
sudo chown -R $(id -u):0 logs dags plugins config
export AIRFLOW_UID=$(id -u)
```

### 4. Start Services
```bash
# Build and start all services
docker compose up -d

# Watch logs
docker compose logs -f

# Wait for services to be healthy (~60 seconds)
docker compose ps
```

### 5. Access Services
- **Airflow UI**: http://localhost:8080 (airflow/airflow)
- **MinIO Console**: http://localhost:9001 (minioadmin/minioadmin)

### 6. Set Up Connections
```bash
# Run setup scripts
./scripts/setup_all_connections.sh
```

### 7. Test
```bash
# Trigger demo DAG
docker exec ws_platform-airflow-scheduler-1 airflow dags trigger demo_scraper

# Check UI for results
```

## Production Deployment

### Pre-Deployment Checklist

- [ ] Change all default passwords
- [ ] Generate strong Fernet key
- [ ] Set up SSL/TLS certificates
- [ ] Configure firewall rules
- [ ] Set up monitoring/alerting
- [ ] Configure backup procedures
- [ ] Test disaster recovery
- [ ] Document runbooks

### Security Hardening

#### 1. Change Default Credentials
```env
# .env
POSTGRES_PASSWORD=$(openssl rand -base64 32)
DWH_POSTGRES_PASSWORD=$(openssl rand -base64 32)
MINIO_ROOT_PASSWORD=$(openssl rand -base64 32)
_AIRFLOW_WWW_USER_PASSWORD=$(openssl rand -base64 32)
```

#### 2. Enable SSL/TLS

**For Airflow:**
```yaml
# docker-compose.yml
airflow-apiserver:
  environment:
    AIRFLOW__WEBSERVER__WEB_SERVER_SSL_CERT: /path/to/cert.pem
    AIRFLOW__WEBSERVER__WEB_SERVER_SSL_KEY: /path/to/key.pem
```

**For MinIO:**
```yaml
minio:
  environment:
    MINIO_SERVER_URL: https://minio.yourdomain.com
  volumes:
    - ./certs:/root/.minio/certs
```

#### 3. Network Isolation
```yaml
# docker-compose.yml
networks:
  frontend:
    driver: bridge
  backend:
    driver: bridge
    internal: true  # No external access
```

#### 4. Resource Limits (Production)
```yaml
services:
  airflow-scheduler:
    deploy:
      resources:
        limits:
          cpus: '4.0'
          memory: 4G
        reservations:
          cpus: '1.0'
          memory: 1G
```

### Monitoring Setup

#### Prometheus + Grafana

```yaml
# docker-compose.monitoring.yml
services:
  prometheus:
    image: prom/prometheus
    volumes:
      - ./prometheus.yml:/etc/prometheus/prometheus.yml
    ports:
      - "9090:9090"

  grafana:
    image: grafana/grafana
    ports:
      - "3000:3000"
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=admin
```

**prometheus.yml:**
```yaml
scrape_configs:
  - job_name: 'airflow'
    static_configs:
      - targets: ['airflow-apiserver:8080']
```

### Backup Configuration

#### PostgreSQL Backups
```bash
# Create backup script
cat > /opt/backups/backup-postgres.sh << 'EOF'
#!/bin/bash
DATE=$(date +%Y%m%d_%H%M%S)

# Backup Airflow metadata
docker exec ws_platform-postgres-1 pg_dump -U airflow airflow | \
  gzip > /opt/backups/airflow_${DATE}.sql.gz

# Backup Data Warehouse
docker exec postgres-dwh pg_dump -U dwh_user jobs_dwh | \
  gzip > /opt/backups/dwh_${DATE}.sql.gz

# Keep only last 7 days
find /opt/backups -name "*.sql.gz" -mtime +7 -delete
EOF

chmod +x /opt/backups/backup-postgres.sh

# Add to cron
echo "0 2 * * * /opt/backups/backup-postgres.sh" | crontab -
```

#### MinIO Backups
```bash
# Install mc (MinIO Client)
docker run --rm -v /opt/backups:/backups --network ws_platform_default \
  minio/mc alias set myminio http://minio:9000 minioadmin minioadmin

# Mirror buckets
docker run --rm -v /opt/backups:/backups --network ws_platform_default \
  minio/mc mirror myminio/jobs-raw /backups/minio/jobs-raw
```

### Scaling for Production

#### Horizontal Scaling (CeleryExecutor)

**1. Update docker-compose.yml:**
```yaml
services:
  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"

  airflow-worker-1:
    <<: *airflow-common
    command: celery worker
    environment:
      <<: *airflow-common-env
      AIRFLOW__CORE__EXECUTOR: CeleryExecutor
      AIRFLOW__CELERY__BROKER_URL: redis://redis:6379/0
      AIRFLOW__CELERY__RESULT_BACKEND: db+postgresql://...

  airflow-worker-2:
    # Same as worker-1
```

**2. Update Airflow configuration:**
```yaml
environment:
  AIRFLOW__CORE__EXECUTOR: CeleryExecutor
  AIRFLOW__CELERY__BROKER_URL: redis://redis:6379/0
  AIRFLOW__CELERY__RESULT_BACKEND: db+postgresql://...
  AIRFLOW__CELERY__WORKER_CONCURRENCY: 16
```

### Database Optimization

#### Connection Pooling (pgBouncer)
```yaml
services:
  pgbouncer:
    image: pgbouncer/pgbouncer
    environment:
      DATABASES_HOST: postgres
      DATABASES_PORT: 5432
      DATABASES_USER: airflow
      DATABASES_PASSWORD: ${POSTGRES_PASSWORD}
      POOL_MODE: transaction
      MAX_CLIENT_CONN: 1000
      DEFAULT_POOL_SIZE: 25
```

#### Read Replica
```yaml
services:
  postgres-replica:
    image: postgres:16
    environment:
      POSTGRES_MASTER_SERVICE_HOST: postgres
      PGDATA: /var/lib/postgresql/data/pgdata
    command: |
      bash -c "
      until pg_isready -h postgres; do sleep 1; done
      pg_basebackup -h postgres -D /var/lib/postgresql/data/pgdata -U replication -v -P
      echo 'hot_standby = on' >> /var/lib/postgresql/data/pgdata/postgresql.conf
      postgres
      "
```

## Maintenance

### Regular Tasks

#### Daily
```bash
# Check service health
docker compose ps

# Check disk usage
df -h

# Review logs for errors
docker compose logs --tail=100 | grep -i error
```

#### Weekly
```bash
# Clean old Docker images
docker system prune -a --volumes -f

# Review DAG performance
# Check Airflow UI > Browse > DAG Runs

# Verify backups
ls -lh /opt/backups/
```

#### Monthly
```bash
# Update Docker images
docker compose pull
docker compose up -d

# Review resource usage
docker stats

# Test disaster recovery
```

### Safe Restart Procedure

**Before Planned Maintenance:**
```bash
# Pause all DAGs
./scripts/safe_shutdown.sh

# OR do a full safe restart
./scripts/safe_restart.sh
```

### Troubleshooting

#### Service Won't Start
```bash
# Check logs
docker compose logs <service-name>

# Check resources
docker stats

# Restart specific service
docker compose restart <service-name>
```

#### Airflow Scheduler Not Triggering DAGs
```bash
# Check scheduler is running
docker exec ws_platform-airflow-scheduler-1 airflow jobs check --job-type SchedulerJob

# Check DAG is unpaused
docker exec ws_platform-airflow-scheduler-1 airflow dags list

# Check DAG for errors
docker exec ws_platform-airflow-scheduler-1 airflow dags show <dag-id>
```

#### Database Connection Issues
```bash
# Test connection
docker exec ws_platform-airflow-scheduler-1 airflow connections test postgres_dwh

# Check PostgreSQL is running
docker exec ws_platform-postgres-1 pg_isready

# Check connection pool
docker exec ws_platform-postgres-1 psql -U airflow -c "SELECT count(*) FROM pg_stat_activity;"
```

#### MinIO Access Issues
```bash
# Check MinIO is healthy
curl http://localhost:9000/minio/health/live

# List buckets
docker exec ws_platform-airflow-scheduler-1 python3 -c "
import boto3
s3 = boto3.client('s3', endpoint_url='http://minio:9000')
print(s3.list_buckets())
"
```

## Upgrading

### Airflow Version Upgrade
```bash
# 1. Backup database
./scripts/backup-all.sh

# 2. Update Dockerfile with new version
# Dockerfile: FROM apache/airflow:3.2.0

# 3. Rebuild image
docker compose build

# 4. Run migrations
docker compose run --rm airflow-init

# 5. Start services
docker compose up -d

# 6. Verify
docker exec ws_platform-airflow-scheduler-1 airflow version
```

### Zero-Downtime Deployment
```bash
# 1. Deploy new version alongside old
docker compose -f docker-compose.yml -f docker-compose.new.yml up -d

# 2. Migrate traffic gradually
# (Use load balancer)

# 3. Stop old version
docker compose down
```

## Cloud Deployment

### AWS ECS/Fargate
```bash
# 1. Push images to ECR
aws ecr create-repository --repository-name airflow-production
docker tag airflow-production:3.1.0 <account>.dkr.ecr.us-east-1.amazonaws.com/airflow-production:3.1.0
docker push <account>.dkr.ecr.us-east-1.amazonaws.com/airflow-production:3.1.0

# 2. Use AWS MWAA (Managed Airflow)
# OR deploy to ECS with task definitions
```

### GCP Cloud Run / Composer
```bash
# Use Cloud Composer (Managed Airflow)
gcloud composer environments create production \
  --location us-central1 \
  --python-version 3.12
```

### Azure Container Instances
```bash
# Deploy to ACI
az container create \
  --resource-group myResourceGroup \
  --name airflow-production \
  --image airflow-production:3.1.0
```

## Best Practices

1. **Always use .env files** - Never hardcode secrets
2. **Version control DAGs** - Use git for all DAG files
3. **Test in staging** - Mirror production environment
4. **Monitor everything** - Set up alerts for failures
5. **Document changes** - Keep runbooks updated
6. **Regular backups** - Test restore procedures
7. **Principle of least privilege** - Minimize permissions
8. **Use CI/CD** - Automate deployments
9. **Health checks** - Monitor all services
10. **Capacity planning** - Monitor resource usage trends

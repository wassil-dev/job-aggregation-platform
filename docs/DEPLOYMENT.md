# Setup Guide

## Quick Start

### 1. Install Docker

Make sure you have Docker and Docker Compose installed:

```bash
docker --version
docker-compose --version
```

If not installed:
```bash
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh
```

### 2. Clone and Configure

```bash
git clone <repo-url>
cd job-aggregation-platform

# Copy environment template
cp .env.example .env
```

### 3. Generate Secrets

```bash
# Generate Fernet key for Airflow
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Generate JWT secret
openssl rand -base64 32
```

### 4. Edit Environment File

Open `.env` and update:

```env
AIRFLOW__CORE__FERNET_KEY=<paste-fernet-key-here>
AIRFLOW__API_AUTH__JWT_SECRET=<paste-jwt-secret-here>

# Change default passwords
POSTGRES_PASSWORD=your_secure_password
DWH_POSTGRES_PASSWORD=your_secure_password
MINIO_ROOT_PASSWORD=your_secure_password

# Optional: Add Telegram bot token
TELEGRAM_BOT_TOKEN=your_bot_token_from_botfather
```

### 5. Set Permissions (Linux/Mac)

```bash
# Create directories
mkdir -p logs dags plugins config

# Set ownership
export AIRFLOW_UID=$(id -u)
sudo chown -R ${AIRFLOW_UID}:0 logs dags plugins config
```

### 6. Start Services

```bash
docker compose up -d
```

Wait about 60 seconds for all services to become healthy.

### 7. Check Status

```bash
docker compose ps
```

All services should show as "healthy" or "Up".

### 8. Access Airflow

Open http://localhost:8080

Default credentials:
- Username: `airflow`
- Password: `airflow`

### 9. Set Up Airflow Connections

Go to Airflow UI → Admin → Connections and add:

**MinIO S3 Connection**:
- Connection ID: `minio_s3`
- Connection Type: `Amazon Web Services`
- Extra: `{"endpoint_url": "http://minio:9000", "aws_access_key_id": "minioadmin", "aws_secret_access_key": "minioadmin"}`

**PostgreSQL DWH**:
- Connection ID: `postgres_dwh`
- Connection Type: `Postgres`
- Host: `postgres-dwh`
- Schema: `jobs_dwh`
- Login: `dwh_user`
- Password: (from .env)
- Port: `5432`

## Service URLs

- **Airflow UI**: http://localhost:8080
- **MinIO Console**: http://localhost:9001 (minioadmin/minioadmin)
- **PostgreSQL DWH**: localhost:5433
- **Telegram Bot Health**: http://localhost:8000/health

## First Run

Once everything is up:

1. Go to Airflow UI
2. Unpause the DAGs you want to run
3. Trigger a scraper DAG manually to test
4. Check the logs to verify it's working
5. Wait 30 minutes for the transform DAG to run automatically

## Troubleshooting

### Services won't start

```bash
# Check Docker resources
docker system df

# Clean up old containers
docker system prune -a

# Check logs
docker compose logs -f
```

### Airflow webserver not accessible

```bash
# Check if it's running
docker ps | grep apiserver

# Check logs
docker compose logs airflow-apiserver

# Try restarting
docker compose restart airflow-apiserver
```

### Permission errors

```bash
# Reset permissions
sudo chown -R $(id -u):0 logs dags plugins config
```

### Database connection errors

```bash
# Verify PostgreSQL is running
docker exec ws_platform-postgres-1 pg_isready -U airflow

# Test connection from scheduler
docker exec ws_platform-airflow-scheduler-1 \
  airflow connections test postgres_default
```

## Stopping the Platform

```bash
# Graceful shutdown (recommended)
./scripts/safe_shutdown.sh

# Or just stop everything
docker compose down

# Stop and remove volumes (WARNING: deletes data)
docker compose down -v
```

## Updating

```bash
# Pull latest changes
git pull

# Rebuild images
docker compose build

# Restart services
./scripts/safe_restart.sh
```

## Production Checklist

Before deploying to production:

- [ ] Change all default passwords
- [ ] Use strong Fernet key and JWT secret
- [ ] Set up SSL/TLS (reverse proxy with nginx)
- [ ] Configure firewall (only expose necessary ports)
- [ ] Set up regular database backups
- [ ] Configure monitoring and alerting
- [ ] Review resource limits in docker-compose.yml
- [ ] Set up log aggregation (optional)
- [ ] Test disaster recovery procedure

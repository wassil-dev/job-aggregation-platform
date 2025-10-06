FROM apache/airflow:3.1.0-python3.12

USER root

# Install system dependencies for Selenium and Playwright
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    # For Selenium
    wget \
    unzip \
    chromium \
    chromium-driver \
    # For Playwright
    libnss3 \
    libnspr4 \
    libatk1.0-0 \
    libatk-bridge2.0-0 \
    libcups2 \
    libdrm2 \
    libxkbcommon0 \
    libxcomposite1 \
    libxdamage1 \
    libxfixes3 \
    libxrandr2 \
    libgbm1 \
    libasound2 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Copy and install Python packages from requirements.txt
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && \
    rm /tmp/requirements.txt

# Install Playwright browsers as root (requires system deps)
USER root
RUN su airflow -c "PLAYWRIGHT_BROWSERS_PATH=/home/airflow/.cache/ms-playwright playwright install chromium"

USER airflow

WORKDIR /opt/airflow

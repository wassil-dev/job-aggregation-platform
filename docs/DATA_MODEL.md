# Data Model Documentation

## Overview

The data warehouse uses a **Star Schema** design optimized for analytical queries and reporting.

## Schema Design Principles

1. **Star Schema**: Fact tables surrounded by dimension tables
2. **Surrogate Keys**: Auto-incrementing integers for all primary keys
3. **SCD Type 2**: Slowly Changing Dimensions with versioning
4. **Grain**: One row per job posting
5. **Normalization**: Dimensions normalized, facts denormalized

## Data Flow Layers

```
Raw Layer (MinIO)
    ↓
Staging Layer (PostgreSQL)
    ↓
Production Layer (Star Schema)
    ↓
Data Mart Layer (Aggregates)
```

## Tables

### Fact Tables

#### `fact_jobs`
Primary fact table containing job posting metrics and foreign keys to dimensions.

```sql
CREATE TABLE fact_jobs (
    -- Surrogate Key
    job_sk BIGSERIAL PRIMARY KEY,

    -- Natural Key
    job_id VARCHAR(100) UNIQUE NOT NULL,

    -- Foreign Keys to Dimensions
    company_sk INTEGER REFERENCES dim_companies(company_sk),
    location_sk INTEGER REFERENCES dim_locations(location_sk),
    category_sk INTEGER REFERENCES dim_categories(category_sk),
    date_sk INTEGER REFERENCES dim_dates(date_sk),
    source_sk INTEGER REFERENCES dim_sources(source_sk),

    -- Measures (Metrics)
    salary_min INTEGER,
    salary_max INTEGER,
    salary_currency VARCHAR(3) DEFAULT 'USD',
    applicant_count INTEGER DEFAULT 0,
    view_count INTEGER DEFAULT 0,

    -- Degenerate Dimensions (attributes stored in fact)
    employment_type VARCHAR(50),      -- Full-time, Part-time, Contract
    remote_type VARCHAR(50),          -- Remote, Hybrid, On-site
    experience_level VARCHAR(50),     -- Entry, Mid, Senior, Lead

    -- Flags
    is_active BOOLEAN DEFAULT true,
    is_featured BOOLEAN DEFAULT false,
    is_urgent BOOLEAN DEFAULT false,

    -- Metadata
    job_url TEXT,
    description_hash VARCHAR(64),     -- For deduplication
    published_at TIMESTAMP,
    expires_at TIMESTAMP,
    scraped_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),

    -- Indexes
    CONSTRAINT fact_jobs_job_id_unique UNIQUE (job_id)
);

CREATE INDEX idx_fact_jobs_company ON fact_jobs(company_sk);
CREATE INDEX idx_fact_jobs_location ON fact_jobs(location_sk);
CREATE INDEX idx_fact_jobs_date ON fact_jobs(date_sk);
CREATE INDEX idx_fact_jobs_published ON fact_jobs(published_at);
CREATE INDEX idx_fact_jobs_active ON fact_jobs(is_active);
```

### Dimension Tables

#### `dim_companies`
Company information with SCD Type 2 for tracking changes.

```sql
CREATE TABLE dim_companies (
    -- Surrogate Key
    company_sk SERIAL PRIMARY KEY,

    -- Natural Key
    company_id VARCHAR(100) NOT NULL,

    -- Attributes
    company_name VARCHAR(200) NOT NULL,
    company_name_normalized VARCHAR(200),
    industry VARCHAR(100),
    company_size VARCHAR(50),          -- 1-10, 11-50, 51-200, etc.
    founded_year INTEGER,
    website_url TEXT,
    logo_url TEXT,
    description TEXT,

    -- Location
    headquarters_city VARCHAR(100),
    headquarters_country VARCHAR(100),

    -- Metrics
    total_jobs_posted INTEGER DEFAULT 0,
    avg_salary INTEGER,

    -- SCD Type 2 Columns
    effective_date TIMESTAMP NOT NULL DEFAULT NOW(),
    expiration_date TIMESTAMP DEFAULT '9999-12-31',
    is_current BOOLEAN DEFAULT true,
    version INTEGER DEFAULT 1,

    -- Metadata
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_dim_companies_id ON dim_companies(company_id);
CREATE INDEX idx_dim_companies_name ON dim_companies(company_name);
CREATE INDEX idx_dim_companies_current ON dim_companies(is_current);
```

#### `dim_locations`
Geographic location hierarchy.

```sql
CREATE TABLE dim_locations (
    -- Surrogate Key
    location_sk SERIAL PRIMARY KEY,

    -- Hierarchical Attributes
    city VARCHAR(100),
    state_province VARCHAR(100),
    country VARCHAR(100) NOT NULL,
    region VARCHAR(100),               -- North America, Europe, Asia, etc.
    continent VARCHAR(50),

    -- Geocoding
    latitude DECIMAL(10, 8),
    longitude DECIMAL(11, 8),
    timezone VARCHAR(50),

    -- Classification
    location_type VARCHAR(50),         -- Remote, On-site, Hybrid
    is_remote BOOLEAN DEFAULT false,

    -- Metadata
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_dim_locations_city ON dim_locations(city);
CREATE INDEX idx_dim_locations_country ON dim_locations(country);
CREATE INDEX idx_dim_locations_remote ON dim_locations(is_remote);
```

#### `dim_categories`
Job categories and skills taxonomy.

```sql
CREATE TABLE dim_categories (
    -- Surrogate Key
    category_sk SERIAL PRIMARY KEY,

    -- Hierarchical Attributes
    category_id VARCHAR(100) UNIQUE NOT NULL,
    category_name VARCHAR(200) NOT NULL,
    parent_category_id VARCHAR(100),
    category_level INTEGER,            -- 1=Top, 2=Sub, 3=Leaf

    -- Classification
    category_type VARCHAR(50),         -- Job Function, Industry, Skill
    is_technical BOOLEAN DEFAULT false,

    -- Metadata
    description TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_dim_categories_name ON dim_categories(category_name);
CREATE INDEX idx_dim_categories_parent ON dim_categories(parent_category_id);
```

#### `dim_dates`
Date dimension for time-based analysis.

```sql
CREATE TABLE dim_dates (
    -- Surrogate Key
    date_sk INTEGER PRIMARY KEY,       -- Format: YYYYMMDD

    -- Date Attributes
    date_value DATE UNIQUE NOT NULL,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,          -- 1-4
    month INTEGER NOT NULL,            -- 1-12
    month_name VARCHAR(20),
    week INTEGER NOT NULL,             -- 1-53
    day_of_month INTEGER NOT NULL,     -- 1-31
    day_of_week INTEGER NOT NULL,      -- 1-7 (Monday=1)
    day_name VARCHAR(20),

    -- Business Calendar
    is_weekend BOOLEAN,
    is_holiday BOOLEAN DEFAULT false,
    holiday_name VARCHAR(100),
    is_working_day BOOLEAN,

    -- Fiscal Calendar (optional)
    fiscal_year INTEGER,
    fiscal_quarter INTEGER,

    -- Metadata
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_dim_dates_date ON dim_dates(date_value);
CREATE INDEX idx_dim_dates_year_month ON dim_dates(year, month);
```

#### `dim_sources`
Data source tracking.

```sql
CREATE TABLE dim_sources (
    -- Surrogate Key
    source_sk SERIAL PRIMARY KEY,

    -- Attributes
    source_id VARCHAR(100) UNIQUE NOT NULL,
    source_name VARCHAR(200) NOT NULL,
    source_type VARCHAR(50),           -- Job Board, Company Site, Aggregator
    source_url TEXT,
    source_country VARCHAR(100),

    -- Quality Metrics
    data_quality_score DECIMAL(3, 2),  -- 0.00-1.00
    avg_response_time INTEGER,         -- milliseconds
    success_rate DECIMAL(3, 2),

    -- Status
    is_active BOOLEAN DEFAULT true,
    last_scraped_at TIMESTAMP,

    -- Metadata
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_dim_sources_name ON dim_sources(source_name);
CREATE INDEX idx_dim_sources_active ON dim_sources(is_active);
```

### Bridge Tables (Many-to-Many)

#### `bridge_job_skills`
Links jobs to required skills.

```sql
CREATE TABLE bridge_job_skills (
    job_sk BIGINT REFERENCES fact_jobs(job_sk),
    skill_sk INTEGER REFERENCES dim_skills(skill_sk),
    skill_level VARCHAR(50),           -- Required, Preferred, Nice-to-have
    proficiency_level VARCHAR(50),     -- Beginner, Intermediate, Advanced
    PRIMARY KEY (job_sk, skill_sk)
);
```

#### `dim_skills`
Skills taxonomy.

```sql
CREATE TABLE dim_skills (
    skill_sk SERIAL PRIMARY KEY,
    skill_id VARCHAR(100) UNIQUE NOT NULL,
    skill_name VARCHAR(200) NOT NULL,
    skill_category VARCHAR(100),       -- Programming, Database, Cloud, etc.
    parent_skill_sk INTEGER REFERENCES dim_skills(skill_sk),
    is_technical BOOLEAN DEFAULT true,
    created_at TIMESTAMP DEFAULT NOW()
);
```

### Staging Tables

#### `staging_jobs`
Temporary staging for incremental loads.

```sql
CREATE TABLE staging_jobs (
    job_id VARCHAR(100) PRIMARY KEY,
    title VARCHAR(500),
    company VARCHAR(200),
    location VARCHAR(200),
    description TEXT,
    salary_min INTEGER,
    salary_max INTEGER,
    employment_type VARCHAR(50),
    source VARCHAR(50),
    source_url TEXT,
    published_at TIMESTAMP,
    scraped_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT NOW()
);
```

## ETL Processes

### 1. Deduplication Strategy

```sql
-- Identify duplicates based on description similarity
WITH duplicates AS (
    SELECT
        job_id,
        title,
        company,
        description_hash,
        ROW_NUMBER() OVER (
            PARTITION BY description_hash, company
            ORDER BY published_at DESC
        ) as rn
    FROM staging_jobs
)
DELETE FROM staging_jobs
WHERE job_id IN (
    SELECT job_id FROM duplicates WHERE rn > 1
);
```

### 2. Dimension Loading (SCD Type 2)

```sql
-- Update existing dimensions (expire old version)
UPDATE dim_companies
SET
    expiration_date = NOW(),
    is_current = false
WHERE company_id IN (
    SELECT DISTINCT company_id
    FROM staging_jobs
    WHERE company_name_has_changed
)
AND is_current = true;

-- Insert new dimension versions
INSERT INTO dim_companies (
    company_id, company_name, is_current, version, effective_date
)
SELECT
    company_id,
    company_name,
    true,
    COALESCE(MAX(version), 0) + 1,
    NOW()
FROM staging_jobs s
LEFT JOIN dim_companies d ON s.company_id = d.company_id
GROUP BY company_id, company_name;
```

### 3. Fact Loading

```sql
-- Insert new jobs
INSERT INTO fact_jobs (
    job_id,
    company_sk,
    location_sk,
    category_sk,
    date_sk,
    source_sk,
    salary_min,
    salary_max,
    employment_type,
    published_at,
    scraped_at
)
SELECT
    s.job_id,
    c.company_sk,
    l.location_sk,
    cat.category_sk,
    d.date_sk,
    src.source_sk,
    s.salary_min,
    s.salary_max,
    s.employment_type,
    s.published_at,
    s.scraped_at
FROM staging_jobs s
LEFT JOIN dim_companies c ON s.company = c.company_name AND c.is_current = true
LEFT JOIN dim_locations l ON s.location = l.city
LEFT JOIN dim_categories cat ON s.category = cat.category_name
LEFT JOIN dim_dates d ON DATE(s.published_at) = d.date_value
LEFT JOIN dim_sources src ON s.source = src.source_name
ON CONFLICT (job_id) DO UPDATE SET
    updated_at = NOW(),
    is_active = true;
```

## Data Quality Rules

### Constraints
- All foreign keys must exist in dimension tables
- Salary min <= salary max
- Published date <= scraped date
- All jobs must have a valid company and location

### Validation Queries

```sql
-- Check orphaned records
SELECT COUNT(*)
FROM fact_jobs
WHERE company_sk NOT IN (SELECT company_sk FROM dim_companies);

-- Check invalid salaries
SELECT COUNT(*)
FROM fact_jobs
WHERE salary_min > salary_max;

-- Check future dates
SELECT COUNT(*)
FROM fact_jobs
WHERE published_at > NOW();
```

## Aggregation Tables (Data Marts)

### `agg_jobs_by_company_daily`
Pre-aggregated metrics for performance.

```sql
CREATE TABLE agg_jobs_by_company_daily (
    company_sk INTEGER,
    date_sk INTEGER,
    total_jobs INTEGER,
    new_jobs INTEGER,
    avg_salary_min INTEGER,
    avg_salary_max INTEGER,
    PRIMARY KEY (company_sk, date_sk)
);
```

### `agg_market_trends_weekly`
Market intelligence aggregates.

```sql
CREATE TABLE agg_market_trends_weekly (
    week_start_date DATE,
    category_sk INTEGER,
    location_sk INTEGER,
    total_jobs INTEGER,
    avg_salary INTEGER,
    top_skills TEXT[],
    PRIMARY KEY (week_start_date, category_sk, location_sk)
);
```

## Sample Queries

### Top Companies by Job Postings
```sql
SELECT
    c.company_name,
    COUNT(*) as job_count,
    AVG((f.salary_min + f.salary_max) / 2) as avg_salary
FROM fact_jobs f
JOIN dim_companies c ON f.company_sk = c.company_sk
WHERE f.is_active = true
  AND c.is_current = true
GROUP BY c.company_name
ORDER BY job_count DESC
LIMIT 10;
```

### Jobs by Location and Category
```sql
SELECT
    l.country,
    l.city,
    cat.category_name,
    COUNT(*) as job_count
FROM fact_jobs f
JOIN dim_locations l ON f.location_sk = l.location_sk
JOIN dim_categories cat ON f.category_sk = cat.category_sk
WHERE f.is_active = true
GROUP BY l.country, l.city, cat.category_name
ORDER BY job_count DESC;
```

### Trending Skills
```sql
SELECT
    s.skill_name,
    COUNT(DISTINCT f.job_sk) as job_count,
    AVG((f.salary_min + f.salary_max) / 2) as avg_salary
FROM fact_jobs f
JOIN bridge_job_skills bjs ON f.job_sk = bjs.job_sk
JOIN dim_skills s ON bjs.skill_sk = s.skill_sk
WHERE f.published_at >= NOW() - INTERVAL '30 days'
GROUP BY s.skill_name
ORDER BY job_count DESC
LIMIT 20;
```

## Maintenance

### Partitioning Strategy
```sql
-- Partition fact table by date for better performance
CREATE TABLE fact_jobs_2025_01 PARTITION OF fact_jobs
FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');

CREATE TABLE fact_jobs_2025_02 PARTITION OF fact_jobs
FOR VALUES FROM ('2025-02-01') TO ('2025-03-01');
```

### Archive Old Data
```sql
-- Move old jobs to archive table
INSERT INTO fact_jobs_archive
SELECT * FROM fact_jobs
WHERE published_at < NOW() - INTERVAL '2 years';

DELETE FROM fact_jobs
WHERE published_at < NOW() - INTERVAL '2 years';
```

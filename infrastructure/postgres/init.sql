-- =============================================================================
-- Analygen SmartCity Intelligence Platform
-- PostgreSQL Init Script
-- =============================================================================
-- Creates:
--   - analygen database schemas (operational, metadata, airflow)
--   - Core reference tables (regions, cities, providers)
--   - Metadata tables (pipeline runs, data quality scores)
-- =============================================================================

-- Airflow gets its own database
CREATE DATABASE airflow;
CREATE DATABASE metabase;

\c analygen;

-- =============================================================================
-- SCHEMAS
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS operational;    -- Live transactional data
CREATE SCHEMA IF NOT EXISTS metadata;       -- Pipeline + lineage metadata
CREATE SCHEMA IF NOT EXISTS reference;      -- Ghana geography, providers, etc.
CREATE SCHEMA IF NOT EXISTS quality;        -- Data quality scores + history

-- =============================================================================
-- REFERENCE DATA: Ghana Geography
-- =============================================================================
CREATE TABLE reference.regions (
    region_id       SERIAL PRIMARY KEY,
    region_code     VARCHAR(10) UNIQUE NOT NULL,
    region_name     VARCHAR(100) NOT NULL,
    capital_city    VARCHAR(100),
    population_est  INTEGER,
    area_sq_km      NUMERIC(10,2),
    is_coastal      BOOLEAN DEFAULT FALSE,
    created_at      TIMESTAMP DEFAULT NOW()
);

CREATE TABLE reference.cities (
    city_id         SERIAL PRIMARY KEY,
    region_id       INTEGER REFERENCES reference.regions(region_id),
    city_name       VARCHAR(100) NOT NULL,
    city_type       VARCHAR(20) CHECK (city_type IN ('metropolitan','urban','peri-urban','rural')),
    latitude        NUMERIC(10,6),
    longitude       NUMERIC(10,6),
    population_est  INTEGER,
    is_active       BOOLEAN DEFAULT TRUE,
    created_at      TIMESTAMP DEFAULT NOW()
);

-- =============================================================================
-- REFERENCE DATA: Mobile Money Providers
-- =============================================================================
CREATE TABLE reference.momo_providers (
    provider_id     SERIAL PRIMARY KEY,
    provider_code   VARCHAR(20) UNIQUE NOT NULL,  -- MTN_MOMO, TELECEL_CASH, etc.
    provider_name   VARCHAR(100) NOT NULL,
    parent_company  VARCHAR(100),
    market_share    NUMERIC(5,2),   -- approximate % of market
    is_active       BOOLEAN DEFAULT TRUE
);

-- =============================================================================
-- METADATA: Pipeline Run Tracking
-- =============================================================================
CREATE TABLE metadata.pipeline_runs (
    run_id              SERIAL PRIMARY KEY,
    pipeline_name       VARCHAR(200) NOT NULL,
    dag_id              VARCHAR(200),
    run_type            VARCHAR(50) CHECK (run_type IN ('batch','streaming','backfill','manual')),
    status              VARCHAR(50) CHECK (status IN ('running','success','failed','skipped')),
    records_read        BIGINT DEFAULT 0,
    records_written     BIGINT DEFAULT 0,
    records_failed      BIGINT DEFAULT 0,
    start_time          TIMESTAMP NOT NULL,
    end_time            TIMESTAMP,
    duration_seconds    NUMERIC(10,2),
    source_path         TEXT,
    target_path         TEXT,
    error_message       TEXT,
    created_at          TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_pipeline_runs_name_status ON metadata.pipeline_runs(pipeline_name, status);
CREATE INDEX idx_pipeline_runs_start_time  ON metadata.pipeline_runs(start_time DESC);

-- =============================================================================
-- METADATA: Schema Version Registry (simulates Confluent Schema Registry)
-- =============================================================================
CREATE TABLE metadata.schema_registry (
    schema_id       SERIAL PRIMARY KEY,
    topic_name      VARCHAR(200) NOT NULL,
    schema_version  INTEGER NOT NULL,
    schema_json     JSONB NOT NULL,
    is_current      BOOLEAN DEFAULT TRUE,
    registered_at   TIMESTAMP DEFAULT NOW(),
    registered_by   VARCHAR(100),
    UNIQUE(topic_name, schema_version)
);

-- =============================================================================
-- QUALITY: Data Quality Scores
-- =============================================================================
CREATE TABLE quality.quality_scores (
    score_id            SERIAL PRIMARY KEY,
    dataset_name        VARCHAR(200) NOT NULL,
    layer               VARCHAR(20) CHECK (layer IN ('bronze','silver','gold')),
    run_date            DATE NOT NULL,
    completeness_score  NUMERIC(5,2),  -- 0-100
    uniqueness_score    NUMERIC(5,2),
    freshness_score     NUMERIC(5,2),
    validity_score      NUMERIC(5,2),
    overall_score       NUMERIC(5,2),
    total_rows          BIGINT,
    failed_rows         BIGINT,
    checks_passed       INTEGER,
    checks_failed       INTEGER,
    details_json        JSONB,
    created_at          TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_quality_scores_dataset_date ON quality.quality_scores(dataset_name, run_date DESC);

-- =============================================================================
-- REFERENCE DATA: Seed Data for Ghana
-- =============================================================================
INSERT INTO reference.regions (region_code, region_name, capital_city, population_est, is_coastal) VALUES
    ('GHA-GA',  'Greater Accra',    'Accra',      3500000, TRUE),
    ('GHA-AH',  'Ashanti',          'Kumasi',     3400000, FALSE),
    ('GHA-WE',  'Western',          'Takoradi',   1200000, TRUE),
    ('GHA-CE',  'Central',          'Cape Coast', 1200000, TRUE),
    ('GHA-EA',  'Eastern',          'Koforidua',  1100000, FALSE),
    ('GHA-NR',  'Northern',         'Tamale',     1200000, FALSE),
    ('GHA-VO',  'Volta',            'Ho',          800000, FALSE),
    ('GHA-BA',  'Brong-Ahafo',      'Sunyani',    1200000, FALSE),
    ('GHA-UP',  'Upper East',       'Bolgatanga',  600000, FALSE),
    ('GHA-UW',  'Upper West',       'Wa',          450000, FALSE);

INSERT INTO reference.cities (region_id, city_name, city_type, latitude, longitude, population_est) VALUES
    (1, 'Accra',        'metropolitan', 5.6037,  -0.1870,  2200000),
    (1, 'Tema',         'urban',        5.6698,  -0.0166,   290000),
    (1, 'Kasoa',        'urban',        5.5313,  -0.4198,   180000),
    (2, 'Kumasi',       'metropolitan', 6.6885,  -1.6244,   900000),
    (2, 'Obuasi',       'urban',        6.2023,  -1.6617,    90000),
    (3, 'Takoradi',     'urban',        4.8845,  -1.7554,   200000),
    (3, 'Tarkwa',       'urban',        5.3099,  -1.9864,    80000),
    (4, 'Cape Coast',   'urban',        5.1054,  -1.2466,   170000),
    (5, 'Koforidua',    'urban',        6.0940,  -0.2548,   100000),
    (6, 'Tamale',       'urban',        9.4033,  -0.8424,   350000);

INSERT INTO reference.momo_providers (provider_code, provider_name, parent_company, market_share) VALUES
    ('MTN_MOMO',      'MTN Mobile Money',  'MTN Ghana',          56.0),
    ('TELECEL_CASH',  'Telecel Cash',      'Telecel Ghana',      22.0),
    ('AIRTELTIGO',    'AirtelTigo Money',  'AirtelTigo Ghana',   18.0),
    ('ZEEPAY',        'Zeepay',            'Zeepay Ghana',        3.0),
    ('OTHER_MOMO',    'Other MoMo',        NULL,                  1.0);

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA operational TO analygen;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA metadata TO analygen;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA reference TO analygen;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA quality TO analygen;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA operational TO analygen;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA metadata TO analygen;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA reference TO analygen;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA quality TO analygen;

-- Raw tables for Meta and Google Ads API payloads (run after 01-create-databases.sql)
\c attribution

-- Meta Insights: one row per API data row; full response stored in payload
-- Primary key (ingestion_date, date_start, date_stop) enables ON CONFLICT DO NOTHING for idempotent loads
CREATE TABLE IF NOT EXISTS raw.meta_insights (
    ingestion_date DATE NOT NULL,
    date_start DATE NOT NULL,
    date_stop DATE NOT NULL,
    campaign_id TEXT,
    campaign_name TEXT,
    impressions BIGINT,
    clicks BIGINT,
    spend DOUBLE PRECISION,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (ingestion_date, date_start, date_stop)
);

CREATE INDEX IF NOT EXISTS ix_meta_insights_ingestion_date
    ON raw.meta_insights (ingestion_date);

-- Google Ads campaign insights: one row per report row; full row in payload
-- Primary key (ingestion_date, date, campaign_id) enables ON CONFLICT DO NOTHING for idempotent loads
CREATE TABLE IF NOT EXISTS raw.google_ads_insights (
    ingestion_date DATE NOT NULL,
    date DATE NOT NULL,
    campaign_id TEXT,
    campaign_name TEXT,
    impressions BIGINT,
    clicks BIGINT,
    spend DOUBLE PRECISION,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (ingestion_date, date, campaign_id)
);

CREATE INDEX IF NOT EXISTS ix_google_ads_insights_ingestion_date
    ON raw.google_ads_insights (ingestion_date);

\c postgres

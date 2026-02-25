-- Predictions tables for ML outputs (run after 01-create-databases.sql)
\c attribution

-- Campaign efficiency: predicted clicks/spend per date, platform, campaign
-- Re-runs upsert by (date, platform, campaign_id)
CREATE TABLE IF NOT EXISTS predictions.campaign_efficiency (
    date DATE NOT NULL,
    platform TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    predicted_efficiency DOUBLE PRECISION NOT NULL,
    actual_efficiency DOUBLE PRECISION,
    created_at TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (date, platform, campaign_id)
);

-- Attribution: Shapley-value-weighted attributed conversions per date, platform, campaign
CREATE TABLE IF NOT EXISTS predictions.attribution_results (
    date DATE NOT NULL,
    platform TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    attributed_conversions DOUBLE PRECISION NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (date, platform, campaign_id)
);

\c postgres

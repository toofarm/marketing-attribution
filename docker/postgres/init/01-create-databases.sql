-- Create databases: airflow for Airflow metadata, attribution for pipeline data
CREATE DATABASE airflow;
CREATE DATABASE attribution;

-- Connect to attribution and create schemas (raw, staging, marts, predictions)
\c attribution

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS predictions;

\c postgres

#!/bin/bash
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d capstone <<'SQL'
\getenv cdc CDC_PASSWORD
\getenv ingest INGEST_DB_PASSWORD
\getenv app APP_DB_PASSWORD
\getenv airflow AIRFLOW_DB_PASSWORD
\getenv lite LITELLM_DB_PASSWORD
\getenv lang LANGFUSE_DB_PASSWORD
\getenv agent AGENT_DB_PASSWORD
CREATE EXTENSION vector;
CREATE ROLE cdc LOGIN REPLICATION PASSWORD :'cdc';
CREATE ROLE ingest LOGIN PASSWORD :'ingest';
CREATE ROLE agent_app LOGIN PASSWORD :'app';
CREATE ROLE airflow LOGIN PASSWORD :'airflow';
CREATE ROLE litellm LOGIN PASSWORD :'lite';
CREATE ROLE langfuse LOGIN PASSWORD :'lang';
CREATE ROLE agent_state LOGIN PASSWORD :'agent';
CREATE DATABASE agent OWNER agent_state;
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE SCHEMA crm;
CREATE SCHEMA erp;
CREATE SCHEMA serving;
CREATE TABLE crm.accounts (
 id text PRIMARY KEY, display_name text NOT NULL, region text NOT NULL,
 segment text NOT NULL CHECK(segment IN ('sme','mid','enterprise')),
 status text NOT NULL CHECK(status IN ('active','paused','pending')),
 credit_vnd bigint NOT NULL CHECK(credit_vnd>=0), updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE erp.orders (
 id text PRIMARY KEY, account_id text NOT NULL REFERENCES crm.accounts ON DELETE CASCADE,
 amount_vnd bigint NOT NULL CHECK(amount_vnd>=0),
 status text NOT NULL CHECK(status IN ('draft','confirmed','paid')), updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE erp.credit_requests (
 id text PRIMARY KEY, account_id text NOT NULL REFERENCES crm.accounts ON DELETE CASCADE,
 requested_vnd bigint NOT NULL CHECK(requested_vnd>0), reason text NOT NULL,
 status text NOT NULL CHECK(status IN ('submitted','approved','rejected')),
 idempotency_key text UNIQUE NOT NULL, updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE serving.account_features (
 account_id text PRIMARY KEY, display_name text, region text, segment text, credit_vnd bigint,
 confirmed_orders bigint, confirmed_total_vnd bigint, open_requests bigint, gold_version bigint NOT NULL);
COPY crm.accounts FROM '/seed/accounts.csv' CSV;
COPY erp.orders FROM '/seed/orders.csv' CSV;
COPY erp.credit_requests FROM '/seed/credit_requests.csv' CSV;
CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
GRANT USAGE ON SCHEMA crm,erp TO cdc,agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm,erp TO cdc,agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;
GRANT USAGE ON SCHEMA serving TO ingest,agent_app;
GRANT SELECT ON serving.account_features TO agent_app;
GRANT SELECT,INSERT,UPDATE,DELETE ON serving.account_features TO ingest;
SQL

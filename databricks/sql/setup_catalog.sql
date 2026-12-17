-- Catalog, schemas and volumes for the ERP change-data pipeline. Safe to re-run.
CREATE CATALOG IF NOT EXISTS erp COMMENT 'Synthetic SAP-style change data (portfolio project)';
CREATE SCHEMA IF NOT EXISTS erp.landing COMMENT 'Volumes: delivered files, manifests, answer key, stream state';
CREATE SCHEMA IF NOT EXISTS erp.bronze COMMENT 'Every delivered row, as received, append-only';
CREATE SCHEMA IF NOT EXISTS erp.silver COMMENT 'Typed, current state after applying changes; customer history';
CREATE SCHEMA IF NOT EXISTS erp.gold COMMENT 'Reporting tables';
CREATE SCHEMA IF NOT EXISTS erp.ops COMMENT 'Reconciliation, data quality and freshness results';
CREATE VOLUME IF NOT EXISTS erp.landing.files COMMENT 'Data files, one folder per object';
CREATE VOLUME IF NOT EXISTS erp.landing.manifests COMMENT 'Control totals, one folder per drop';
CREATE VOLUME IF NOT EXISTS erp.landing.checkpoints COMMENT 'Auto Loader schema and checkpoint state';
CREATE VOLUME IF NOT EXISTS erp.landing.truth COMMENT 'Answer key from the generator';

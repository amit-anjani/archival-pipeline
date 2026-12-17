-- Source tables for the archival pipeline. Safe to re-run.
CREATE SCHEMA IF NOT EXISTS archival;

CREATE TABLE IF NOT EXISTS archival.archive_records (
    id           BIGSERIAL PRIMARY KEY,
    record_key   TEXT        NOT NULL,
    entity_type  TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Where each source stopped publishing, so a restart resumes instead of re-sending everything.
CREATE TABLE IF NOT EXISTS archival.source_checkpoint (
    source_name  TEXT PRIMARY KEY,
    last_id      BIGINT      NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

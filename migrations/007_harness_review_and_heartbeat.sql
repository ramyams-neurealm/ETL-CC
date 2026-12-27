-- Harness: human-in-the-loop review queue and worker heartbeats.
-- Additive and safe to re-run.
-- Replace demooc28 with the deployment's configured PG_SCHEMA if different.

CREATE TABLE IF NOT EXISTS demooc28.human_review_etl (
    id BIGSERIAL PRIMARY KEY,
    workflow_run_id BIGINT NOT NULL
        REFERENCES demooc28.workflow_run_etl(id) ON DELETE CASCADE,
    migration_workflow_id VARCHAR(100),
    etl_object_id BIGINT
        REFERENCES demooc28.etl_object_etl(id) ON DELETE SET NULL,
    stage VARCHAR(30) NOT NULL,
    reason_code VARCHAR(60) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    status VARCHAR(30) NOT NULL DEFAULT 'PENDING',
    reviewer VARCHAR(200),
    comment TEXT,
    decided_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ck_human_review_etl_status
        CHECK (status IN ('PENDING', 'APPROVED', 'REJECTED', 'CHANGES_REQUESTED'))
);

CREATE INDEX IF NOT EXISTS ix_human_review_etl_status
    ON demooc28.human_review_etl (status);
CREATE INDEX IF NOT EXISTS ix_demooc28_human_review_etl_workflow_run_id
    ON demooc28.human_review_etl (workflow_run_id);
CREATE INDEX IF NOT EXISTS ix_demooc28_human_review_etl_migration_workflow_id
    ON demooc28.human_review_etl (migration_workflow_id);
CREATE INDEX IF NOT EXISTS ix_demooc28_human_review_etl_etl_object_id
    ON demooc28.human_review_etl (etl_object_id);

CREATE TABLE IF NOT EXISTS demooc28.worker_heartbeat_etl (
    worker_id VARCHAR(200) PRIMARY KEY,
    process_name VARCHAR(60) NOT NULL,
    host_name VARCHAR(200),
    process_id INTEGER,
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    started_at TIMESTAMPTZ NOT NULL,
    last_seen_at TIMESTAMPTZ NOT NULL
);

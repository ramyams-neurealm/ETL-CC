-- Harness context management: store what each agent prompt contained.
-- Additive and safe to re-run.
-- Replace demooc28 with the deployment's configured PG_SCHEMA if different.

ALTER TABLE demooc28.agent_response_etl
    ADD COLUMN IF NOT EXISTS context_manifest JSONB NOT NULL
        DEFAULT '{}'::jsonb;

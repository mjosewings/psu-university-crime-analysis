CREATE TABLE IF NOT EXISTS incident_quarantine (
    quarantine_id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES ingestion_runs (run_id),
    source_record_key TEXT NOT NULL,
    incident_number TEXT,
    raw_source_payload JSONB NOT NULL,
    normalized_payload JSONB NOT NULL,
    issue_codes JSONB NOT NULL DEFAULT '[]'::jsonb,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'reviewed', 'resolved')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    reviewed_at TIMESTAMPTZ,
    review_notes TEXT,
    CONSTRAINT uq_incident_quarantine_run_source
        UNIQUE (run_id, source_record_key)
);

CREATE INDEX IF NOT EXISTS ix_incident_quarantine_status_created
    ON incident_quarantine (status, created_at DESC);

CREATE INDEX IF NOT EXISTS ix_incident_quarantine_run
    ON incident_quarantine (run_id);
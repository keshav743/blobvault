CREATE TABLE IF NOT EXISTS replication_jobs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    bucket_id       UUID NOT NULL,
    version_id      UUID NOT NULL,
    source_region   TEXT NOT NULL,
    target_region   TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    attempts        INTEGER DEFAULT 0,
    created_at      TIMESTAMPTZ DEFAULT now(),
    updated_at      TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX idx_replication_jobs_status ON replication_jobs(status, created_at);
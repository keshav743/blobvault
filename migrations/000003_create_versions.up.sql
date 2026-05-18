CREATE TABLE IF NOT EXISTS versions (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    object_id    UUID NOT NULL REFERENCES objects(id),
    bucket_id    UUID NOT NULL,
    size_bytes   BIGINT NOT NULL DEFAULT 0,
    content_type TEXT,
    etag         TEXT,
    status       TEXT NOT NULL DEFAULT 'pending',
    created_at   TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX idx_versions_object ON versions(object_id);
CREATE TABLE IF NOT EXISTS objects (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    bucket_id         UUID NOT NULL REFERENCES buckets(id),
    key               TEXT NOT NULL,
    latest_version_id UUID,
    created_at        TIMESTAMPTZ DEFAULT now(),
    UNIQUE(bucket_id, key)
);

CREATE INDEX idx_objects_bucket_key ON objects(bucket_id, key);
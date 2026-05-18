CREATE TABLE IF NOT EXISTS buckets (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT UNIQUE NOT NULL,
    region    TEXT NOT NULL,
    versioning  BOOLEAN DEFAULT false,
    created_at  TIMESTAMPTZ DEFAULT now()
);
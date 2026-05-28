CREATE TABLE IF NOT EXISTS chunk_replication (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    chunk_id TEXT NOT NULL,
    version_id UUID NOT NULL,
    bucket_id UUID NOT NULL,
    node_id TEXT NOT NULL,
    attempts INTEGER DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (chunk_id, node_id)
);

-- find all pending replications quickly
CREATE INDEX idx_chunk_replication_status 
ON chunk_replication(status, created_at);

-- find all replications for a version (used by CommitObject)
CREATE INDEX idx_chunk_replication_version 
ON chunk_replication(version_id);

-- find under-replicated chunks (used by repair job)
CREATE INDEX idx_chunk_replication_chunk 
ON chunk_replication(chunk_id);
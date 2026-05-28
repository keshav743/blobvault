CREATE TABLE IF NOT EXISTS chunk_manifests (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    version_id UUID NOT NULL REFERENCES versions(id),
    bucket_id UUID NOT NULL,
    chunk_index INTEGER NOT NULL,
    chunk_id TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    checksum_crc BIGINT NOT NULL,
    node_ids TEXT[] NOT NULL,
    UNIQUE(version_id, chunk_index)
);

CREATE INDEX idx_chunk_manifests_version ON chunk_manifests(version_id);
CREATE INDEX idx_chunk_manifests_node_ids ON chunk_manifests USING GIN (node_ids);
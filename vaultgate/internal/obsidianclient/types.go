package obsidianclient

type ChunkEntry struct {
	ChunkIndex  int32
	ChunkID     string
	SizeBytes   int64
	ChecksumCRC uint32
	NodeIDs     []string
}

type CommitRequest struct {
	VersionID string
	ObjectID  string
	BucketID  string
	ETag      string
	SizeBytes int64
	Chunks    []ChunkEntry
}

type ManifestResponse struct {
	VersionID string
	ETag      string
	SizeBytes int64
	Chunks    []ChunkEntry
}

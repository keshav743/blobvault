package types

import "time"

const (
	ReplicationStatusPending  = "pending"
	ReplicationStatusComplete = "complete"
	ReplicationStatusFailed   = "failed"
)

type Bucket struct {
	ID         string
	Name       string
	Region     string
	Versioning bool
	CreatedAt  time.Time
}

type Object struct {
	ID              string // primary key
	BucketID        string // which bucket
	Key             string // user-facing key e.g. "videos/cat.mp4"
	LatestVersionID string // pointer to current live version
	CreatedAt       time.Time
}

type Version struct {
	ID          string // primary key — UUID v7 (time ordered)
	ObjectID    string // which object this version belongs to
	BucketID    string // denormalized — for future Postgres sharding by bucket_id
	SizeBytes   int64  // total blob size — known after streaming completes
	ContentType string // "image/jpeg", "video/mp4" etc
	ETag        string // MD5 of full blob — S3 compat, set on CommitObject
	Status      string // pending | complete | deleted
	CreatedAt   time.Time
}

type ChunkManifest struct {
	ID          string   // primary key
	VersionID   string   // which version this chunk belongs to
	BucketID    string   // denormalized — for future sharding
	ChunkIndex  int      // 0, 1, 2... order matters for reassembly
	ChunkID     string   // derived ID matching what Granite stores
	SizeBytes   int64    // actual bytes in this chunk
	ChecksumCRC uint32   // CRC32C — for repair verification in Phase 3
	NodeIDs     []string // ["granite-1", "granite-2", "granite-3"] RF=3
}

type ChunkReplication struct {
	ID            string
	ChunkID       string
	VersionID     string
	BucketID      string
	NodeID        string
	Status        string // pending | complete | failed
	Attempts      int
	CompleteCount int64
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

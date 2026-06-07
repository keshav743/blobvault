package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/blobvault/internal/types"
	"github.com/blobvault/obsidian/config"
	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/lib/pq"
	_ "github.com/lib/pq"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

var ErrNotFound = errors.New("not found")

type Store interface {
	CreateBucketIfNotExists(ctx context.Context, bucket types.Bucket) error
	GetBucket(ctx context.Context, bucketName string) (*types.Bucket, error)

	CreateObjectIfNotExists(ctx context.Context, object types.Object) error
	GetObject(ctx context.Context, bucketID, key string) (*types.Object, error)
	UpdateObjectLatestVersion(ctx context.Context, objectID, versionID string) error

	CreateVersion(ctx context.Context, version types.Version) error
	CommitVersion(ctx context.Context, versionID, etag string, sizeBytes int64) error
	GetLatestVersion(ctx context.Context, objectID string) (*types.Version, error)
	DeleteVersion(ctx context.Context, versionID string) error

	CreateChunkManifests(ctx context.Context, chunkManifests []types.ChunkManifest) error
	GetChunkManifests(ctx context.Context, versionID string) ([]types.ChunkManifest, error)

	CreateChunkReplications(ctx context.Context, records []types.ChunkReplication) error
	UpdateChunkReplicationStatus(ctx context.Context, chunkID, nodeID, status string) error
	GetPendingReplications(ctx context.Context, status string, olderThan time.Duration, limit, offset int64) ([]types.ChunkReplication, error)
	GetUnderReplicatedChunks(ctx context.Context, rf, limit, offset int64) ([]types.ChunkReplication, error)

	GetChunkManifestByChunkID(ctx context.Context, chunkID string) (*types.ChunkManifest, error)
	GetHealthyReplicaForChunk(ctx context.Context, chunkID string) (string, error)
	IncrementReplicationAttempts(ctx context.Context, chunkID, nodeID string) (int, error)

	Close() error
}

type postgresImpl struct {
	cfg    config.Config
	db     *sql.DB
	logger *zap.Logger
}

func RegisterLifecycle(lc fx.Lifecycle, store Store) {
	lc.Append(fx.Hook{
		OnStop: func(ctx context.Context) error {
			return store.Close()
		},
	})

}

func NewStore(cfg config.Config, logger *zap.Logger) (Store, error) {
	db, err := sql.Open("postgres", cfg.PostgresDSN)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}

	// verify connection
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	// connection pool settings
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	store := &postgresImpl{
		cfg:    cfg,
		db:     db,
		logger: logger,
	}

	// run migrations on startup
	if err := store.migrate(); err != nil {
		return nil, fmt.Errorf("run migrations: %w", err)
	}

	logger.Info("postgres connected and migrations applied")
	return store, nil
}

func (s *postgresImpl) CreateBucketIfNotExists(ctx context.Context, bucket types.Bucket) error {
	_, err := s.db.ExecContext(ctx, `
        INSERT INTO buckets (id, name, region, versioning, created_at)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (name) DO NOTHING
    `, bucket.ID, bucket.Name, bucket.Region, false, time.Now())
	return err
}

func (s *postgresImpl) GetBucket(ctx context.Context, bucketName string) (*types.Bucket, error) {
	var bucket types.Bucket
	row := s.db.QueryRowContext(ctx, `
		SELECT id, name, region, versioning, created_at FROM buckets
		WHERE name = $1
	`, bucketName)

	if err := row.Scan(
		&bucket.ID,
		&bucket.Name,
		&bucket.Region,
		&bucket.Versioning,
		&bucket.CreatedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("failed to get bucket: %w", err)
	}

	return &bucket, nil
}

func (s *postgresImpl) CreateObjectIfNotExists(ctx context.Context, object types.Object) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO objects (id, bucket_id, key, created_at)
		VALUES ($1, $2, $3, NOW())
		ON CONFLICT (bucket_id, key) DO NOTHING
    `, object.ID, object.BucketID, object.Key)
	return err
}

func (s *postgresImpl) GetObject(ctx context.Context, bucketID, key string) (*types.Object, error) {
	var latestVersionID sql.NullString
	var object types.Object
	row := s.db.QueryRowContext(ctx, `
		SELECT id, bucket_id, key, latest_version_id, created_at
		FROM objects
		WHERE bucket_id = $1 AND key = $2
	`, bucketID, key)

	if err := row.Scan(
		&object.ID,
		&object.BucketID,
		&object.Key,
		&latestVersionID,
		&object.CreatedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("failed to get object: %w", err)
	}

	// Can be null, if the object is just created and doesn't have any versions
	if latestVersionID.Valid {
		object.LatestVersionID = latestVersionID.String
	}

	return &object, nil
}

func (s *postgresImpl) UpdateObjectLatestVersion(ctx context.Context, objectID, versionID string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE objects
		SET latest_version_id = $1
		WHERE id = $2
    `, versionID, objectID)
	if err != nil {
		return fmt.Errorf("update object latest version: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("update object latest version rows affected: %w", err)
	}
	if rows == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *postgresImpl) CreateVersion(ctx context.Context, version types.Version) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO versions (id, object_id, bucket_id, size_bytes, content_type, etag, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
    `, version.ID, version.ObjectID, version.BucketID, version.SizeBytes, version.ContentType, version.ETag, version.Status)
	return err
}

func (s *postgresImpl) DeleteVersion(ctx context.Context, versionID string) error {
	result, err := s.db.ExecContext(ctx, `
        UPDATE versions
        SET status = 'deleted'
        WHERE id = $1
    `, versionID)
	if err != nil {
		return fmt.Errorf("delete version: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *postgresImpl) CommitVersion(ctx context.Context, versionID, etag string, sizeBytes int64) error {
	result, err := s.db.ExecContext(ctx, `
        UPDATE versions
        SET status = 'complete', etag = $1, size_bytes = $2
        WHERE id = $3
    `, etag, sizeBytes, versionID)
	if err != nil {
		return fmt.Errorf("commit version: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("commit version rows affected: %w", err)
	}
	if rows == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *postgresImpl) GetLatestVersion(ctx context.Context, objectID string) (*types.Version, error) {
	var contentType, etag sql.NullString
	var objVersion types.Version
	row := s.db.QueryRowContext(ctx, `
		SELECT v.id, v.object_id, v.bucket_id, v.size_bytes, v.content_type, v.etag, v.status, v.created_at
		FROM versions v
		JOIN objects o ON o.latest_version_id = v.id
		WHERE o.id = $1
		AND v.status != 'deleted'
	`, objectID)

	if err := row.Scan(
		&objVersion.ID,
		&objVersion.ObjectID,
		&objVersion.BucketID,
		&objVersion.SizeBytes,
		&contentType,
		&etag,
		&objVersion.Status,
		&objVersion.CreatedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("failed to get latest version of object: %w", err)
	}

	if contentType.Valid {
		objVersion.ContentType = contentType.String
	}
	if etag.Valid {
		objVersion.ETag = etag.String
	}

	return &objVersion, nil
}

func (s *postgresImpl) CreateChunkManifests(ctx context.Context, chunkManifests []types.ChunkManifest) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to create tx to upload chunk manifests: %w", err)
	}

	for _, chunk := range chunkManifests {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO chunk_manifests (id, version_id, bucket_id, chunk_index, chunk_id, size_bytes, checksum_crc, node_ids)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		`, chunk.ID, chunk.VersionID, chunk.BucketID, chunk.ChunkIndex, chunk.ChunkID, chunk.SizeBytes, chunk.ChecksumCRC, pq.Array(chunk.NodeIDs))
		if err != nil {
			if err != nil {
				tx.Rollback() // best effort, ignore rollback error
				return fmt.Errorf("insert chunk manifest %d: %w", chunk.ChunkIndex, err)
			}
		}
	}
	return tx.Commit()
}

func (s *postgresImpl) GetChunkManifests(ctx context.Context, versionID string) ([]types.ChunkManifest, error) {
	rows, err := s.db.QueryContext(ctx, `
        SELECT id, version_id, bucket_id, chunk_index, chunk_id, size_bytes, checksum_crc, node_ids
        FROM chunk_manifests
        WHERE version_id = $1
        ORDER BY chunk_index ASC
    `, versionID)
	if err != nil {
		return nil, fmt.Errorf("get chunk manifests: %w", err)
	}

	defer rows.Close()
	var manifests []types.ChunkManifest
	for rows.Next() {
		var m types.ChunkManifest
		if err := rows.Scan(
			&m.ID,
			&m.VersionID,
			&m.BucketID,
			&m.ChunkIndex,
			&m.ChunkID,
			&m.SizeBytes,
			&m.ChecksumCRC,
			pq.Array(&m.NodeIDs),
		); err != nil {
			return nil, fmt.Errorf("scan chunk manifest: %w", err)
		}
		manifests = append(manifests, m)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate chunk manifests: %w", err)
	}

	return manifests, nil
}

func (s *postgresImpl) CreateChunkReplications(ctx context.Context, records []types.ChunkReplication) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to create tx to upload chunk replicaiton records: %w", err)
	}

	for _, record := range records {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO chunk_replication (id, chunk_id, version_id, bucket_id, node_id, attempts, status)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
		`, record.ID, record.ChunkID, record.VersionID, record.BucketID, record.NodeID, record.Attempts, record.Status)
		if err != nil {
			tx.Rollback() // best effort, ignore rollback error
			return fmt.Errorf("insert chunk replication record %s: %w", record.ID, err)
		}
	}
	return tx.Commit()
}

func (s *postgresImpl) UpdateChunkReplicationStatus(ctx context.Context, chunkID, nodeID, status string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE chunk_replication
		SET status = $1
		WHERE chunk_id = $2 AND node_id = $3
	`, status, chunkID, nodeID)
	if err != nil {
		return fmt.Errorf("update chunk replication: %w", err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("update chunk replication rows affected: %w", err)
	}
	if rows == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *postgresImpl) GetPendingReplications(ctx context.Context, status string, olderThan time.Duration, limit, offset int64) ([]types.ChunkReplication, error) {
	cutoff := time.Now().Add(-olderThan)
	rows, err := s.db.QueryContext(ctx, `
        SELECT id, chunk_id, version_id, bucket_id, node_id, status, attempts, created_at, updated_at
        FROM chunk_replication
        WHERE status = $1 AND created_at <= $2
        ORDER BY created_at ASC
		LIMIT $3 OFFSET $4
    `, status, cutoff, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("get pending replications: %w", err)
	}

	defer rows.Close()
	var jobs []types.ChunkReplication
	for rows.Next() {
		var job types.ChunkReplication
		if err := rows.Scan(
			&job.ID,
			&job.ChunkID,
			&job.VersionID,
			&job.BucketID,
			&job.NodeID,
			&job.Status,
			&job.Attempts,
			&job.CreatedAt,
			&job.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan chunk replication record: %w", err)
		}
		jobs = append(jobs, job)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate chunk replcaition record: %w", err)
	}

	return jobs, nil
}

func (s *postgresImpl) GetUnderReplicatedChunks(ctx context.Context, rf, limit, offset int64) ([]types.ChunkReplication, error) {
	rows, err := s.db.QueryContext(ctx, `
        SELECT chunk_id, version_id, bucket_id, COUNT(*) FILTER (WHERE status = 'complete') as complete_count
        FROM chunk_replication
        GROUP BY chunk_id, version_id, bucket_id
        HAVING COUNT(*) FILTER (WHERE status = 'complete') < $1
		LIMIT $2 OFFSET $3
    `, rf, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("get under replicated chunks: %w", err)
	}

	defer rows.Close()
	var candidates []types.ChunkReplication
	for rows.Next() {
		var c types.ChunkReplication
		if err := rows.Scan(
			&c.ChunkID,
			&c.VersionID,
			&c.BucketID,
			&c.CompleteCount,
		); err != nil {
			return nil, fmt.Errorf("scan under replicated chunk: %w", err)
		}
		candidates = append(candidates, c)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate under replicated chunks: %w", err)
	}
	return candidates, nil
}

func (s *postgresImpl) GetChunkManifestByChunkID(ctx context.Context, chunkID string) (*types.ChunkManifest, error) {
	var m types.ChunkManifest
	row := s.db.QueryRowContext(ctx, `
		SELECT id, version_id, bucket_id, chunk_index, chunk_id, size_bytes, checksum_crc, node_ids
		FROM chunk_manifests
		WHERE chunk_id = $1
	`, chunkID)
	if err := row.Scan(
		&m.ID,
		&m.VersionID,
		&m.BucketID,
		&m.ChunkIndex,
		&m.ChunkID,
		&m.SizeBytes,
		&m.ChecksumCRC,
		pq.Array(&m.NodeIDs),
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get chunk manifest by chunk_id: %w", err)
	}
	return &m, nil
}

// GetHealthyReplicaForChunk returns the node_id of one complete replica for the given chunk.
func (s *postgresImpl) GetHealthyReplicaForChunk(ctx context.Context, chunkID string) (string, error) {
	var nodeID string
	row := s.db.QueryRowContext(ctx, `
		SELECT node_id FROM chunk_replication
		WHERE chunk_id = $1 AND status = 'complete'
		LIMIT 1
	`, chunkID)
	if err := row.Scan(&nodeID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", ErrNotFound
		}
		return "", fmt.Errorf("get healthy replica for chunk %s: %w", chunkID, err)
	}
	return nodeID, nil
}

// IncrementReplicationAttempts atomically increments the attempt counter and returns the new value.
func (s *postgresImpl) IncrementReplicationAttempts(ctx context.Context, chunkID, nodeID string) (int, error) {
	var newAttempts int
	row := s.db.QueryRowContext(ctx, `
		UPDATE chunk_replication
		SET attempts = attempts + 1, updated_at = NOW()
		WHERE chunk_id = $1 AND node_id = $2
		RETURNING attempts
	`, chunkID, nodeID)
	if err := row.Scan(&newAttempts); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, ErrNotFound
		}
		return 0, fmt.Errorf("increment replication attempts: %w", err)
	}
	return newAttempts, nil
}

func (s *postgresImpl) migrate() error {
	driver, err := postgres.WithInstance(s.db, &postgres.Config{})
	if err != nil {
		return fmt.Errorf("migration driver: %w", err)
	}

	m, err := migrate.NewWithDatabaseInstance(
		"file://migrations",
		"postgres",
		driver,
	)
	if err != nil {
		return fmt.Errorf("init migrations: %w", err)
	}

	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("apply migrations: %w", err)
	}

	return nil
}

func (s *postgresImpl) Close() error {
	return s.db.Close()
}

package chunkstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/blobvault/genproto"
	"github.com/blobvault/granite/config"
	_ "modernc.org/sqlite" // Blank import registers the driver
)

type SQLiteStore struct {
	db *sql.DB
}

func NewSQLiteStore(cfg config.Config) (Store, error) {
	path := filepath.Join(cfg.DataDir, "chunks.db")
	dsn := fmt.Sprintf("%s?_journal_mode=WAL&_foreign_keys=ON&_busy_timeout=5000", path)

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}

	// SQLite does not handle concurrent writers well even in WAL mode.
	// Single writer connection prevents "database is locked" errors.
	db.SetMaxOpenConns(1)
	store := &SQLiteStore{db: db}

	if err := store.migrate(); err != nil {
		store.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}

	return store, nil
}

func (s *SQLiteStore) Put(ctx context.Context, meta ChunkMeta) error {
	_, err := s.db.ExecContext(ctx, `
	INSERT INTO chunks (chunk_id, blob_id, chunk_index, size_bytes, checksum_crc, status, created_at)
	VALUES (?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(chunk_id) DO NOTHING
`,
		meta.ChunkID,
		meta.BlobID,
		meta.ChunkIndex,
		meta.SizeBytes,
		meta.ChecksumCRC,
		meta.Status.String(),
		meta.CreatedAt.UTC().Unix(),
	)
	if err != nil {
		return fmt.Errorf("put chunk %s: %w", meta.ChunkID, err)
	}
	return nil
}

func (s *SQLiteStore) Get(ctx context.Context, chunkID string) (*ChunkMeta, error) {
	var m ChunkMeta
	var status string
	var createdAt int64

	row := s.db.QueryRowContext(ctx, `
		SELECT chunk_id, blob_id, chunk_index, size_bytes, checksum_crc, status, created_at
		FROM chunks WHERE chunk_id = ?
	`, chunkID)

	err := row.Scan(
		&m.ChunkID,
		&m.BlobID,
		&m.ChunkIndex,
		&m.SizeBytes,
		&m.ChecksumCRC,
		&status,
		&createdAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("scan chunk: %w", err)
	}

	convertedStatus, ok := genproto.ChunkStatus_value[status]
	if !ok {
		return nil, fmt.Errorf("unknown chunk status %q", status)
	}
	m.Status = genproto.ChunkStatus(convertedStatus)
	m.CreatedAt = time.Unix(createdAt, 0).UTC()
	return &m, nil
}

func (s *SQLiteStore) Delete(ctx context.Context, chunkID string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM chunks WHERE chunk_id = ?`, chunkID)
	if err != nil {
		return fmt.Errorf("delete chunk %s: %w", chunkID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *SQLiteStore) Stats(ctx context.Context) (Stats, error) {
	stats := Stats{}
	row := s.db.QueryRowContext(ctx, `SELECT
		COUNT(*) FILTER (WHERE status = 'healthy') AS healthy_chunks,
		COUNT(*) FILTER (WHERE status = 'corrupt') AS corrupt_chunks,
		COUNT(*) FILTER (WHERE status = 'pending_delete') AS pending_delete,
		COALESCE(SUM(size_bytes) FILTER (WHERE status = 'healthy'), 0) AS used_bytes,
		COALESCE(SUM(size_bytes) FILTER (WHERE status = 'corrupt'), 0) AS corrupt_bytes,
		COALESCE(SUM(size_bytes) FILTER (WHERE status = 'pending_delete'), 0) AS reclaimable_bytes
	FROM chunks`)

	err := row.Scan(
		&stats.HealthyChunks,
		&stats.CorruptChunks,
		&stats.PendingDelete,
		&stats.UsedBytes,
		&stats.CorruptBytes,
		&stats.ReclaimableBytes,
	)
	if err != nil {
		return stats, fmt.Errorf("chunk stats: %w", err)
	}

	return stats, nil
}

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

func (s *SQLiteStore) migrate() error {
	_, err := s.db.Exec(`
		CREATE TABLE IF NOT EXISTS chunks (
			chunk_id     TEXT    PRIMARY KEY,
			blob_id      TEXT    NOT NULL,
			chunk_index  INTEGER NOT NULL,
			size_bytes   INTEGER NOT NULL,
			checksum_crc INTEGER NOT NULL,
			status       TEXT    NOT NULL DEFAULT 'CHUNK_STATUS_HEALTHY',
			created_at   INTEGER NOT NULL
		);

		CREATE INDEX IF NOT EXISTS idx_chunks_blob_id ON chunks(blob_id);
	`)
	if err != nil {
		return fmt.Errorf("create schema: %w", err)
	}
	return nil
}

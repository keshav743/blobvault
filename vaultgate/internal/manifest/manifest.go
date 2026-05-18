package manifest

import (
	"errors"
	"sync"
)

var (
	ManifestNotFoundError = errors.New("object manifest not found")
)

type ManifestEntry struct {
	ChunkIDs []string
	ETag     string
}

// Temp impl till: Obsidian is in place (claude's idea of building in phases lol)
type Manifest struct {
	mu      sync.RWMutex
	entries map[string]ManifestEntry // "bucket/key" → ManifestEntry
}

func NewManifest() *Manifest {
	return &Manifest{
		entries: make(map[string]ManifestEntry),
	}
}

func (m *Manifest) Put(bucket, key string, chunkIDs []string, etag string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries[manifestKey(bucket, key)] = ManifestEntry{
		ChunkIDs: chunkIDs,
		ETag:     etag,
	}
}

func (m *Manifest) Get(bucket, key string) (ManifestEntry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	entry, ok := m.entries[manifestKey(bucket, key)]
	if !ok {
		return ManifestEntry{}, ManifestNotFoundError
	}
	return entry, nil
}

func (m *Manifest) Delete(bucket, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := manifestKey(bucket, key)
	if _, ok := m.entries[k]; !ok {
		return ManifestNotFoundError
	}
	delete(m.entries, k)
	return nil
}

func manifestKey(bucket, key string) string {
	return bucket + "/" + key
}

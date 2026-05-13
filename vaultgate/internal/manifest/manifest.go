package manifest

import (
	"fmt"
	"sync"
)

// Temp impl till: Obsidian is in place (claude's idea of building in phases lol)
type Manifest struct {
	mu      sync.RWMutex
	entries map[string][]string // "bucket/key" → []chunkID
}

func NewManifest() *Manifest {
	return &Manifest{
		entries: make(map[string][]string),
	}
}

func (m *Manifest) Put(bucket, key string, chunkIDs []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries[manifestKey(bucket, key)] = chunkIDs
}

func (m *Manifest) Get(bucket, key string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	chunks, ok := m.entries[manifestKey(bucket, key)]
	if !ok {
		return nil, fmt.Errorf("object not found: %s/%s", bucket, key)
	}
	return chunks, nil
}

func (m *Manifest) Delete(bucket, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := manifestKey(bucket, key)
	if _, ok := m.entries[k]; !ok {
		return fmt.Errorf("object not found: %s/%s", bucket, key)
	}
	delete(m.entries, k)
	return nil
}

func manifestKey(bucket, key string) string {
	return bucket + "/" + key
}

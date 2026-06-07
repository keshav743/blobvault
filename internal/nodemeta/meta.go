package nodemeta

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/blobvault/granite/types"
	"github.com/google/uuid"
)

func LoadOrCreateNodeMeta(dataDir string) (types.NodeMeta, error) {
	path := filepath.Join(dataDir, types.NodeMetaFile)

	// Try reading existing
	data, err := os.ReadFile(path)
	if err == nil {
		var meta types.NodeMeta
		if err := json.Unmarshal(data, &meta); err != nil {
			return types.NodeMeta{}, fmt.Errorf("corrupt node.meta: %w", err)
		}
		return meta, nil
	}

	// First boot — generate and persist
	if !errors.Is(err, os.ErrNotExist) {
		return types.NodeMeta{}, fmt.Errorf("reading node.meta: %w", err)
	}

	meta := types.NodeMeta{
		NodeID:    uuid.NewString(),
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}

	data, _ = json.MarshalIndent(meta, "", "  ")
	if err := os.WriteFile(path, data, 0644); err != nil {
		return types.NodeMeta{}, fmt.Errorf("writing node.meta: %w", err)
	}

	return meta, nil
}

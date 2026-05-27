package graniteclient

import (
	"sync"

	"github.com/blobvault/genproto"
	"go.uber.org/zap"
)

type client struct {
	mu     sync.RWMutex
	conns  map[string]genproto.GraniteClient
	logger *zap.Logger
}

type ChunkData struct {
	Reader   *graniteStreamReader
	Checksum uint32
	Size     int64
}

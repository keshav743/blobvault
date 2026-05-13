package graniteclient

import (
	"github.com/blobvault/genproto"
	"go.uber.org/zap"
)

type client struct {
	client genproto.GraniteClient
	logger *zap.Logger
}

type ChunkData struct {
	Reader   *graniteStreamReader
	Checksum uint32
	Size     int64
}

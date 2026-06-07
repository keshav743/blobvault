package graniteclient

import "io"

type ChunkData struct {
	Reader   io.Reader
	Checksum uint32
	Size     int64
}

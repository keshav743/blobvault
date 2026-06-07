package graniteclient

import (
	"fmt"
	"io"

	"github.com/blobvault/genproto"
)

// streamReader implements io.Reader over a gRPC GetChunk stream.
// buf holds any leftover bytes from a frame that didn't fit into the last Read call.
// We copy whatever we can, and store the rest, and serve it first before proceeding to read from the stream --> (from claude again)
type streamReader struct {
	stream genproto.Granite_GetChunkClient
	buf    []byte
}

func (r *streamReader) Read(p []byte) (int, error) {
	if len(r.buf) > 0 {
		n := copy(p, r.buf)
		r.buf = r.buf[n:]
		return n, nil
	}

	msg, err := r.stream.Recv()
	if err == io.EOF {
		return 0, io.EOF
	}
	if err != nil {
		return 0, fmt.Errorf("recv chunk frame: %w", err)
	}

	chunk, ok := msg.Data.(*genproto.GetChunkResponse_Chunk)
	if !ok {
		return 0, fmt.Errorf("expected chunk data frame")
	}

	n := copy(p, chunk.Chunk)
	if n < len(chunk.Chunk) {
		r.buf = chunk.Chunk[n:]
	}
	return n, nil
}

package graniteclient

import (
	"fmt"
	"io"

	"github.com/blobvault/genproto"
)

// graniteStreamReader acts as the helper to stream the chunk stream response that we get to transform into a reader like pattern
// buf is needed to hold the bytes whcih we were not able to fill when user sends a smallsize p which is much lesser than 1MB (grpc chunk frame size)
// We copy whatever we can, and store the rest, and sevre it first before proceeding to read from the stream --> (from claude again)
type graniteStreamReader struct {
	stream genproto.Granite_GetChunkClient
	buf    []byte
}

func (r *graniteStreamReader) Read(p []byte) (int, error) {
	// if we have leftover bytes from previous frame, serve those first
	if len(r.buf) > 0 {
		n := copy(p, r.buf)
		r.buf = r.buf[n:]
		return n, nil
	}

	// fetch next frame from stream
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

	// copy what fits into p, save the rest in buf
	n := copy(p, chunk.Chunk)
	if n < len(chunk.Chunk) {
		r.buf = chunk.Chunk[n:]
	}

	return n, nil
}

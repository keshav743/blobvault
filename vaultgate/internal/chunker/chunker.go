package chunker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"

	"github.com/blobvault/granite/config"
)

type Chunk struct {
	ID    string
	Index int64
	Data  []byte
}

type Chunker struct {
	chunkSize int64 // per chunk size
}

func NewChunker(cfg config.Config) *Chunker {
	return &Chunker{
		chunkSize: cfg.PerChunkSizeInBytes,
	}
}

// Stream reads the reader, and splits in to smaller chunks of configured size and tries to call the
// function that's passed simulatenesously while it reads. This prevents from accumulating the entire file in memory all
// at once, and at the same time, it doesn't go far ahead, as the process is controlled by a channel of size 4
// meaning - the upload will atmost be atmost 4 chunks ahead of reads.
func (c *Chunker) Stream(ctx context.Context, r io.Reader, bucket, key, versionID string, fn func(context.Context, Chunk) error) error {
	type result struct {
		chunk Chunk
		err   error
	}

	// cancel lets consumer signal producer to stop
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// buffer of 4 = one chunk read-ahead
	resultCh := make(chan result, 4)
	go func() {
		defer close(resultCh)
		buf := make([]byte, c.chunkSize)
		index := int64(0)
		for {
			n, err := io.ReadFull(r, buf)
			if n > 0 {
				data := make([]byte, n)
				copy(data, buf[:n])
				chunk := Chunk{
					ID:    DeriveChunkID(bucket, key, versionID, index),
					Index: index,
					Data:  data,
				}

				// send with cancellation — don't block forever
				select {
				case resultCh <- result{chunk: chunk}:
				case <-ctx.Done():
					return
				}
				index++
			}
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return // clean finish
			}
			if err != nil {
				resultCh <- result{err: fmt.Errorf("read chunk %d: %w", index, err)
				return
			}
		}
	}()

	// Consumer — main goroutine
	for res := range resultCh {
		if res.err != nil {
			return res.err // producer errored — cancel fires via defer
		}
		if err := fn(ctx, res.chunk); err != nil {
			return err // consumer errored — cancel fires via defer
		}
	}

	return nil
}

func DeriveChunkID(bucket, key, versionID string, index int64) string {
	h := sha256.Sum256([]byte(
		fmt.Sprintf("%s/%s/%s/%d", bucket, key, versionID, index),
	))
	return hex.EncodeToString(h[:16]) // 32 hex chars
}

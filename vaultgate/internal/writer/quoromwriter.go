package writer

import (
	"context"
	"fmt"
	"sync"

	"github.com/blobvault/vaultgate/internal/chunker"
	"github.com/blobvault/vaultgate/internal/graniteclient"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type QuoromWriter struct {
	graniteClient graniteclient.Client
	logger        *zap.Logger

	wg sync.WaitGroup
}

func NewQuoromWriter(graniteClient graniteclient.Client, logger *zap.Logger) *QuoromWriter {
	return &QuoromWriter{graniteClient: graniteClient, logger: logger}
}

func RegisterQuoromWriterLifecycle(lifecycle fx.Lifecycle, w *QuoromWriter) {
	lifecycle.Append(fx.Hook{
		OnStop: func(ctx context.Context) error {
			// wait for all background goroutines to finish
			// with timeout from ctx
			done := make(chan struct{})
			go func() {
				w.wg.Wait()
				close(done)
			}()
			select {
			case <-done:
				w.logger.Info("all background writes completed")
			case <-ctx.Done():
				w.logger.Warn("shutdown timeout — some background writes may be incomplete")
			}
			return nil
		},
	})
}

// returns results for ALL nodes (including background ones that finish after quorum)
// caller uses this to build replication records
func (w *QuoromWriter) Write(ctx context.Context, chunk chunker.Chunk, blobID string, nodeAddrs []string, expectedChecksum uint32) ([]WriteResult, error) {
	quorum := len(nodeAddrs)/2 + 1
	resultCh := make(chan WriteResult, len(nodeAddrs))
	for _, nodeAddr := range nodeAddrs {
		w.wg.Add(1)
		go func(addr string) {
			defer w.wg.Done()
			checksum, err := w.graniteClient.PutChunk(ctx, chunk, blobID, addr)
			resultCh <- WriteResult{NodeAddr: addr, Checksum: checksum, Error: err}
		}(nodeAddr)
	}

	// collect all results
	var results []WriteResult
	var successful []WriteResult
	var toCleanup []WriteResult

	for i := 0; i < len(nodeAddrs); i++ {
		r := <-resultCh
		results = append(results, r)
		if r.Error == nil && r.Checksum == expectedChecksum {
			successful = append(successful, r)
		}
		if r.Checksum != expectedChecksum {
			toCleanup = append(toCleanup, r)
		}
		if len(successful) >= quorum {
			w.cleanup(ctx, chunk.ID, toCleanup)
			return results, nil
		}
	}

	// all results in, quorum not met — cleanup and fail
	toCleanup = append(toCleanup, successful...)
	w.cleanup(ctx, chunk.ID, toCleanup)
	return results, fmt.Errorf("quorum not met: %d/%d required", (successful), quorum)
}

func (w *QuoromWriter) cleanup(ctx context.Context, chunkID string, candidates []WriteResult) {
	for _, r := range candidates {
		if err := w.graniteClient.DeleteChunk(ctx, chunkID, r.NodeAddr); err != nil {
			w.logger.Warn("cleanup failed after failed/malformed writes",
				zap.String("chunk_id", chunkID),
				zap.String("node", r.NodeAddr),
				zap.Error(err),
			)
		}
	}
}

func collectErrors(failed []WriteResult) []string {
	errs := make([]string, len(failed))
	for i, r := range failed {
		errs[i] = fmt.Sprintf("%s: %v", r.NodeAddr, r.Error)
	}
	return errs
}

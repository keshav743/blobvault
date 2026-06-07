package writer

// use this to define the interface for the writer
// type Writer interface {
// 	Write(ctx context.Context, chunk chunker.Chunk, blobID string, nodeAddrs []string) ([]WriteResult, error)
// }

type WriteResult struct {
	NodeAddr string
	Checksum uint32
	Error    error
}

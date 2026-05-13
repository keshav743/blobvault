package chunker

type Chunk struct {
	ID    string
	Index int64
	Data  []byte
}

type Chunker struct {
	chunkSize int64 // per chunk size
}

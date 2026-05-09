package checksum

import (
	"hash"
	"hash/crc32"
)

type StreamingChecksum interface {
	Hasher() hash.Hash32
}

// CRC32C implements CRC32C (Castagnoli) hashing.
// Since Granite streams chunk bytes, callers typically use Hasher() and Sum32().
type CRC32C struct {
	hashTable *crc32.Table
}

func NewCRC32C() StreamingChecksum {
	return &CRC32C{
		hashTable: crc32.MakeTable(crc32.Castagnoli),
	}
}

func (c *CRC32C) Hasher() hash.Hash32 {
	return crc32.New(c.hashTable)
}

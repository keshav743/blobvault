```
1. PutObject
grpcurl -plaintext -d '{
  "bucket": "test-bucket",
  "key": "dog.jpg",
  "version_id": "b0c24468-ac0e-4805-b5c6-afc38a50c091",
  "content_type": "image/jpeg"
}' localhost:9000 obsidian.Obsidian/PutObject
# expect: { "versionId": "v1-test" }

2. GetChunkPlacement
grpcurl -plaintext -d '{
  "version_id": "b0c24468-ac0e-4805-b5c6-afc38a50c091",
  "chunk_index": 0,
  "chunk_size": 2024
}' localhost:9000 obsidian.Obsidian/GetChunkPlacement
# expect: { "chunkId": "abc123...", "nodeAddrs": ["granite-1:50051"] }

3. CommitObject
grpcurl -plaintext -d '{
  "version_id": "b0c24468-ac0e-4805-b5c6-afc38a50c091",
  "object_id": "85f2af6b-adff-4a9c-b0ec-beee49def449",
  "bucket_id": "de11a086-6304-44ba-bc43-ec6af0da8c54",
  "etag": "abc123",
  "size_bytes": 2024,
  "chunks": [{
    "chunk_index": 0,
    "chunk_id": "de11a086-6304-44ba-bc43-ec6af0da8c54",
    "size_bytes": 1024,
    "checksum_crc": 12345,
    "node_ids": ["granite-1"]
  }]
}' localhost:9000 obsidian.Obsidian/CommitObject
# expect: { "versionId": "v1-test" }

4. GetChunkManifest
grpcurl -plaintext -d '{
  "bucket": "test-bucket",
  "key": "dog.jpg"
}' localhost:9000 obsidian.Obsidian/GetChunkManifest
# expect: chunks array with the chunk we committed

5. DeleteObject
grpcurl -plaintext -d '{
  "bucket": "test-bucket",
  "key": "dog.jpg"
}' localhost:9000 obsidian.Obsidian/DeleteObject

# expect: { "chunkIds": ["<chunk_id>"] }

6. GetChunkManifest after delete — should return NotFound
grpcurl -plaintext -d '{
  "bucket": "test-bucket",
  "key": "cat.jpg"
}' localhost:9000 obsidian.v1.ObsidianService/GetChunkManifest
# expect: NOT_FOUND error
```
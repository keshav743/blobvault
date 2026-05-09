#### Run from docker

```
docker build -f granite/Dockerfile -t granite:dev . ; docker run -d --rm -p 7001:7001 granite:dev
```

#### Proto generation

```
protoc --go_out=genproto --go-grpc_out=genproto ./proto/granite.proto
```

#### List / Describe available methods

```
> grpcurl -plaintext localhost:7001 list

  granite.Granite
  grpc.reflection.v1.ServerReflection
  grpc.reflection.v1alpha.ServerReflection

> grpcurl -plaintext localhost:7001 describe

  granite.Granite is a service:
  service Granite {
    rpc DeleteChunk ( .granite.DeleteChunkRequest ) returns ( .granite.DeleteChunkResponse );
    rpc GetChunk ( .granite.GetChunkRequest ) returns ( stream .granite.ChunkData );
    rpc NodeHealth ( .granite.HealthRequest ) returns ( .granite.HealthResponse );
    rpc PutChunk ( .granite.PutChunkRequest ) returns ( .granite.PutChunkResponse );
    rpc ScrubVolume ( .granite.ScrubRequest ) returns ( stream .granite.ScrubEvent );
    rpc StatChunk ( .granite.StatChunkRequest ) returns ( .granite.ChunkStatResponse );
  }
```

#### Sample GRPC Call and Response

```
> grpcurl -plaintext localhost:7001 granite.Granite/GetChunk

  ERROR:
    Code: Unimplemented
    Message: method GetChunk not implemented 
```

#### Put Chunk and Get Chunk Calls

```
> echo "hello from blob-vault" > /tmp/test.txt
> BYTES=$(base64 < /tmp/test.txt)
> [PUT CHUNK] grpcurl -plaintext \
  -d @ \
  localhost:7001 granite.Granite/PutChunk <<EOF
{
  "meta": {
    "chunk_id": "ab1234567890abce",
    "blob_id": "blob-test-001",
    "chunk_index": 0,
    "size_bytes": $(wc -c < /tmp/test.txt)
  }
}
{
  "chunk": "$BYTES"
}
EOF

> [GET CHUNK] grpcurl -plaintext -d '{"chunk_id": "ab1234567890abce"}' localhost:7001 granite.Granite/GetChunk  
> echo "<Chunk Data>" | base64 -d
```

#### Logging into sqlite database

```
> sqlite3
sqlite> .open chunks.db
sqlite> .tables 
chunks
sqlite> select * from chunks;
ab1234567890abcd|blob-test-001|0|0|0|healthy|1778355398
ab1234567890abce|blob-test-001|0|22|1885020139|healthy|1778355485
```


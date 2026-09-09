# LitoDB

A small, hobby key-value store in Go.

## Status

In-memory KV backed by a durable write-ahead log (WAL). On restart the store
replays the WAL to recover all acknowledged writes. Writes are batch-synced to
disk, reads are pure in-memory. Tested with the Go race detector.

## Build

```
go build ./...
```

## Run

```
go run ./cmd/kv
```

## Usage

```go
import "github.com/NAbinav/LitoDB/store"

db, err := store.Open("wal.log")
if err != nil {
    log.Fatal(err)
}
defer db.Close()

db.Put([]byte("name"), []byte("alice"))
v, _ := db.Get([]byte("name"))
db.Exists([]byte("name")) // true
db.Delete([]byte("name"))
```

## Test

```
go test ./...
go test -race ./...
```

## Benchmark

```
go run ./cmd/stress
```

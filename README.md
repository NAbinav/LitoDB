# LitoDB

A small LSM-tree key-value store in Go with WAL, SSTables, sharding, and a TCP server.

## About

LitoDB is a hobby key-value store written in Go. Writes go to an in-memory memtable backed by a write-ahead log, and flush to SSTables on disk. It can be used as a Go library or as a TCP server.

## Features

- LSM-tree storage: memtable + SSTables
- WAL-backed writes, replayed on restart
- 16 shards for concurrent reads and writes
- Simple TCP protocol: PING, SET, GET, DELETE
- Go library API via `store.Open`

## Install

```
go install github.com/NAbinav/LitoDB/cmd/server@latest
```

## Usage

```go
db, err := store.Open("wal.log")
if err != nil {
	log.Fatal(err)
}
defer db.Close()

db.Put([]byte("name"), []byte("alice"))
v, _ := db.Get([]byte("name"))
fmt.Println(string(v))
```

## Architecture

LitoDB is an LSM-tree key-value store. Writes go to an in-memory memtable, which is flushed to disk as SSTables when it fills. Reads check the memtable first, then SSTables from newest to oldest, so the latest value for a key wins.

Every write is first appended to a WAL (write-ahead log) and replayed on restart, so acknowledged data survives a crash. The WAL is buffered and synced every 10 ms.

The store is split into 16 shards. A key is hashed to one shard, and each shard has its own WAL, memtable, and SSTables.

Clients can also connect over TCP. Frames use a fixed layout:

```
Magic | Version | OP | Payload | Checksum
```

Ops are PING, SET, GET, and DELETE. The header is 7 bytes: magic `0xAB`, version `0x01`, opcode, and payload length (4-byte big-endian). A 4-byte CRC32 checksum (big-endian, IEEE) follows the payload and covers header + payload.

| Opcode | Name | Payload |
|---|---|---|
| `0x01` | PING | empty; replies `PONG` |
| `0x02` | SET | key length (4-byte big-endian) + key + value |
| `0x03` | GET | raw key |
| `0x04` | DELETE | raw key |

Responses use the same frame format. The response payload starts with a status byte — `0x00` OK, `0x01` not found, `0x02` error — followed by the value for GET and PING.

## License

MIT

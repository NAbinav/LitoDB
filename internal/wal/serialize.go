package wal

import (
	"encoding/binary"
	"hash/crc32"
)

func Serialize(seq uint64, key []byte, value []byte) []byte {
	record := make([]byte, 0, 16+len(key)+len(value)+4)
	record = binary.BigEndian.AppendUint64(record, seq)
	record = binary.BigEndian.AppendUint32(record, uint32(len(key)))
	record = binary.BigEndian.AppendUint32(record, uint32(len(value)))
	record = append(record, key...)
	record = append(record, value...)
	record = binary.BigEndian.AppendUint32(record, crc32.ChecksumIEEE(record))
	return record
}

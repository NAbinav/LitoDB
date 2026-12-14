package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/NAbinav/LitoDB/internal/engine"
)

const (
	MagicByte   byte = 0xAB
	Version1    byte = 0x01
	HeaderSize  int  = 1 + 1 + 1 + 4
	ChecksumLen int  = 4

	setKeyLenSize = 4
	statusLen     = 1

	MaxPayload uint32 = setKeyLenSize + engine.MaxKeySize + engine.MaxValueSize
)

type OpCode byte

const (
	OpPing   OpCode = 0x01
	OpSet    OpCode = 0x02
	OpGet    OpCode = 0x03
	OpDelete OpCode = 0x04
)

const (
	StatusOK       byte = 0x00
	StatusNotFound byte = 0x01
	StatusError    byte = 0x02
)

type Message struct {
	Version byte
	Op      OpCode
	Payload []byte
}

func Encode(w io.Writer, payload Message) error {
	payloadLen := uint32(len(payload.Payload))
	if payloadLen > MaxPayload {
		return errors.New("payload exceeds max size")
	}
	totalSize := HeaderSize + int(payloadLen) + ChecksumLen
	buf := make([]byte, totalSize)

	buf[0] = MagicByte
	buf[1] = payload.Version
	buf[2] = byte(payload.Op)
	binary.BigEndian.PutUint32(buf[3:HeaderSize], payloadLen)
	copy(buf[HeaderSize:HeaderSize+int(payloadLen)], payload.Payload)
	checksum := crc32.ChecksumIEEE(buf[:HeaderSize+int(payloadLen)])
	binary.BigEndian.PutUint32(buf[HeaderSize+int(payloadLen):], checksum)
	_, err := w.Write(buf)
	return err
}

func Decode(r io.Reader) (Message, error) {
	var msg Message
	var header [HeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return msg, err
	}
	if header[0] != MagicByte {
		return msg, fmt.Errorf("invalid magic byte: 0x%x", header[0])
	}
	msg.Version = header[1]
	if msg.Version != Version1 {
		return msg, fmt.Errorf("unsupported version: 0x%x", msg.Version)
	}
	msg.Op = OpCode(header[2])
	payloadLen := binary.BigEndian.Uint32(header[3:HeaderSize])
	if payloadLen > MaxPayload {
		return msg, fmt.Errorf("payload too large: %d bytes", payloadLen)
	}
	bodyAndCRC := make([]byte, int(payloadLen)+ChecksumLen)
	if _, err := io.ReadFull(r, bodyAndCRC); err != nil {
		return msg, err
	}

	payload := bodyAndCRC[:payloadLen]
	expectedCRC := binary.BigEndian.Uint32(bodyAndCRC[payloadLen:])
	sum := crc32.ChecksumIEEE(header[:])
	sum = crc32.Update(sum, crc32.IEEETable, payload)
	if sum != expectedCRC {
		return msg, errors.New("checksum mismatch")
	}
	msg.Payload = payload
	return msg, nil
}

func EncodeSetPayload(key, value []byte) []byte {
	buf := make([]byte, setKeyLenSize+len(key)+len(value))
	binary.BigEndian.PutUint32(buf[:setKeyLenSize], uint32(len(key)))
	copy(buf[setKeyLenSize:], key)
	copy(buf[setKeyLenSize+len(key):], value)
	return buf
}

func DecodeSetPayload(payload []byte) (key, value []byte, err error) {
	if len(payload) < setKeyLenSize {
		return nil, nil, errors.New("wire: SET payload too short")
	}
	keyLen := binary.BigEndian.Uint32(payload[:setKeyLenSize])
	if uint64(keyLen) > uint64(len(payload)-setKeyLenSize) {
		return nil, nil, errors.New("wire: SET key length exceeds payload")
	}
	key = payload[setKeyLenSize : setKeyLenSize+int(keyLen)]
	value = payload[setKeyLenSize+int(keyLen):]
	return key, value, nil
}

func encodeResponse(w io.Writer, op OpCode, status byte, value []byte) error {
	payloadLen := statusLen + len(value)
	if uint32(payloadLen) > MaxPayload {
		return fmt.Errorf("wire: response payload too large: %d bytes", payloadLen)
	}
	buf := make([]byte, HeaderSize+payloadLen+ChecksumLen)
	buf[0] = MagicByte
	buf[1] = Version1
	buf[2] = byte(op)
	binary.BigEndian.PutUint32(buf[3:HeaderSize], uint32(payloadLen))
	buf[HeaderSize] = status
	copy(buf[HeaderSize+statusLen:], value)
	body := HeaderSize + payloadLen
	binary.BigEndian.PutUint32(buf[body:], crc32.ChecksumIEEE(buf[:body]))
	_, err := w.Write(buf)
	return err
}

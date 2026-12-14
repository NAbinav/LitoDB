package wire

import (
	"errors"
	"io"
	"log"
	"net"

	"github.com/NAbinav/LitoDB/internal/engine"
)

var pongPayload = []byte("PONG")

func handle(conn net.Conn, store *engine.Store) {
	defer conn.Close()
	for {
		msg, err := Decode(conn)
		if err != nil {
			if err != io.EOF {
				log.Printf("wire: decode from %s: %v", conn.RemoteAddr(), err)
			}
			return
		}

		status := StatusOK
		var value []byte
		switch msg.Op {
		case OpPing:
			value = pongPayload
		case OpSet:
			key, val, err := DecodeSetPayload(msg.Payload)
			if err != nil {
				status = StatusError
				break
			}
			if err := store.Put(key, val); err != nil {
				status = StatusError
			}
		case OpGet:
			v, err := store.Get(msg.Payload)
			switch {
			case errors.Is(err, engine.ErrNotFound):
				status = StatusNotFound
			case err != nil:
				status = StatusError
			default:
				value = v
			}
		case OpDelete:
			if err := store.Delete(msg.Payload); err != nil {
				status = StatusError
			}
		default:
			status = StatusError
		}

		if err := encodeResponse(conn, msg.Op, status, value); err != nil {
			log.Printf("wire: respond to %s: %v", conn.RemoteAddr(), err)
			return
		}
	}
}

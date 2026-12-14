package wire

import (
	"fmt"
	"log"
	"net"

	"github.com/NAbinav/LitoDB/internal/engine"
)

const (
	defaultAddr   = "localhost:4321"
	defaultDBPath = "./wal.log"
)

func Run() error {
	store, err := engine.New(defaultDBPath)
	if err != nil {
		return fmt.Errorf("wire: open store: %w", err)
	}
	defer store.Close()

	l, err := net.Listen("tcp", defaultAddr)
	if err != nil {
		return fmt.Errorf("wire: listen %s: %w", defaultAddr, err)
	}
	defer l.Close()

	log.Printf("wire: listening on %s (db %s)", defaultAddr, defaultDBPath)
	for {
		conn, err := l.Accept()
		if err != nil {
			log.Printf("wire: accept: %v", err)
			continue
		}
		go handle(conn, store)
	}
}

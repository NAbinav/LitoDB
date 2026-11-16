package main

import (
	"fmt"
	"log"

	"github.com/NAbinav/LitoDB/internal/engine"
)

func main() {
	store, err := engine.New("wal.log")
	if err != nil {
		log.Fatal("Cant start the engine")
	}
	defer store.Close()
	store.Put([]byte("name"), []byte("alice"))

	value, err := store.Get([]byte("name"))
	if err == nil {
		fmt.Println(string(value))
	}

}

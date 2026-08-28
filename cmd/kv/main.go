package main

import (
	"fmt"

	"github.com/NAbinav/LitoDB/internal/engine"
)

func main() {
	store := engine.New()
	store.Put([]byte("name"), []byte("alice"))

	value, ok := store.Get([]byte("name"))
	if ok {
		fmt.Println(string(value))
	}

}

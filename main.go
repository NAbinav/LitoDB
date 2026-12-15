package main

import (
	"log"

	"github.com/NAbinav/LitoDB/internal/wire"
)

func main() {
	if err := wire.Run(); err != nil {
		log.Fatal(err)
	}
}

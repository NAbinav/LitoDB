.PHONY: build run test test-race vet fmt stress clean

build:
	go build ./...

run:
	go run ./cmd/kv

test:
	go test ./... -count=1

test-race:
	go test ./... -race -count=1

vet:
	go vet ./...

fmt:
	gofmt -l -w .

stress:
	go run ./cmd/stress

clean:
	rm -f wal.log

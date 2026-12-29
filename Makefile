.PHONY: run-coordinator run-worker test build

build:
	go build -o bin/scheduler ./cmd/scheduler

run-coordinator:
	go run ./cmd/scheduler coordinator

run-worker:
	go run ./cmd/scheduler worker

test:
	go test ./...


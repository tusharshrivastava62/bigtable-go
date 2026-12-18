.PHONY: proto build test bench bench-quick

proto:
	buf generate

build:
	go build ./...

test:
	go test -race ./...

# Full benchmark run: Section 7 workloads, YCSB A/B/F and recovery, with fsync
# on and a three-node Raft lock service on disk. Takes about four minutes.
bench:
	go run ./cmd/bench -out bench/results.json

# The same with the commit log's fsync off, to show what fsync costs.
bench-nosync:
	go run ./cmd/bench -no-sync -out bench/results-nosync.json

# A small run to check that the harness works.
bench-quick:
	go run ./cmd/bench -rows 5000 -duration 2s -clients 16 -recovery-rows 3000

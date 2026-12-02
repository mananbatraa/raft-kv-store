.PHONY: build test race lint bench bench-cluster up down smoke

build:
	go build -o bin/ ./cmd/...

test:
	go test ./...

race:
	go test -race -count=1 ./...

lint:
	golangci-lint run ./...

bench:
	go test ./kv/ -run '^$$' -bench . -benchtime 3s

up:
	docker compose up -d --build

down:
	docker compose --profile join down -v

smoke:
	./scripts/smoke.sh

bench-cluster: build
	./bin/kvbench -clients 16 -duration 10s -reads 0.5

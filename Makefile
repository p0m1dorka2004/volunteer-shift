SHELL := /bin/bash

.PHONY: test test-integration cover lint tidy proto

test:
	go test ./... -race

test-integration:
	TEST_DB_SHARDS="postgres://volunteer:volunteer@volunteer-db-0:5432/volunteer?sslmode=disable,postgres://volunteer:volunteer@volunteer-db-1:5432/volunteer?sslmode=disable" TEST_REDIS_ADDR=redis:6379 go test ./... -cover

cover:
	go test ./... -race -coverprofile=coverage.out -covermode=atomic

lint:
	golangci-lint run ./...

tidy:
	go mod tidy

proto:
	buf lint
	buf generate --path proto/event --path proto/volunteer --path proto/notification

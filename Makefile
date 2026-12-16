SHELL := /bin/bash

.PHONY: test cover lint tidy proto

test:
	go test ./... -race

cover:
	go test ./... -race -coverprofile=coverage.out -covermode=atomic

lint:
	golangci-lint run ./...

tidy:
	go mod tidy

proto:
	buf lint
	buf generate --path proto/event --path proto/volunteer --path proto/notification

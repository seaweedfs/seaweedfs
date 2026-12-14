SHELL := /bin/bash

.PHONY: fmt test test-race build docs check lint vuln

fmt:
	go fmt ./...
	terraform -chdir=examples/basic fmt

test:
	go test ./...

test-race:
	go test -race ./...

build:
	go build ./...

docs:
	go generate ./...

check: fmt test build

lint:
	go vet ./...

vuln:
	govulncheck ./...

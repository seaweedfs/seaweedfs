SHELL := /bin/bash

.PHONY: fmt test test-race build docs check lint vuln hooks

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

hooks:
	git config core.hooksPath .githooks
	pre-commit install --install-hooks --hook-dir .githooks

GO := /tmp/opencode/go/bin/go
export PATH := /tmp/opencode/go/bin:$(PATH)
export GOPATH := /tmp/opencode/gopath
export GOCACHE := /tmp/opencode/gocache

.PHONY: tidy build test vet lint run-validate

tidy:
	$(GO) mod tidy

build:
	$(GO) build ./...

test:
	$(GO) test ./...

vet:
	$(GO) vet ./...

run-validate:
	$(GO) run ./cmd/rpcstream --config pipeline.yaml config-validate

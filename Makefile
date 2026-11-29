VERSION ?= dev
PKG := github.com/pantacor/pantahub-devmode-mqtt-agent
LDFLAGS := -s -w -X $(PKG)/internal/config.Version=$(VERSION)

.PHONY: build build-arm64 build-arm test vendor
build:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -mod=vendor -trimpath -ldflags '$(LDFLAGS)' -o bin/pantahub-devmode-agent-amd64 ./cmd/pantahub-devmode-agent
build-arm64:
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -mod=vendor -trimpath -ldflags '$(LDFLAGS)' -o bin/pantahub-devmode-agent-arm64 ./cmd/pantahub-devmode-agent
build-arm:
	CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 go build -mod=vendor -trimpath -ldflags '$(LDFLAGS)' -o bin/pantahub-devmode-agent-arm ./cmd/pantahub-devmode-agent
test:
	go vet ./... && go test ./...
vendor:
	go mod tidy && go mod vendor

BINARY     := grok-gateway
DIST_DIR   := dist
PKG        := ./...
CMD_PKG    := ./cmd/server
LDFLAGS    := -s -w
TARGET     ?= all

.PHONY: help fmt lint test ci build docker-build clean

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[1m%-14s\033[0m %s\n", $$1, $$2}'

fmt: ## Format Go code via golangci-lint (gofumpt + goimports)
	golangci-lint fmt

lint: ## Verify linter config and run static analysis
	golangci-lint config verify
	golangci-lint run

test: ## Run all unit and integration tests with race detector
	go test -race -count=1 $(PKG)

ci: lint test ## Run full quality gate (lint + race tests)

build: ## Build static binaries (TARGET=all|linux|darwin|windows, default: all)
	@mkdir -p $(DIST_DIR)
	@case "$(TARGET)" in \
		all) \
			CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/$(BINARY)-linux-amd64 $(CMD_PKG) && \
			CGO_ENABLED=0 GOOS=darwin  GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/$(BINARY)-darwin-arm64 $(CMD_PKG) && \
			CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/$(BINARY)-windows-amd64.exe $(CMD_PKG) ;; \
		linux) \
			CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/$(BINARY)-linux-amd64 $(CMD_PKG) ;; \
		darwin) \
			CGO_ENABLED=0 GOOS=darwin  GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/$(BINARY)-darwin-arm64 $(CMD_PKG) ;; \
		windows) \
			CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/$(BINARY)-windows-amd64.exe $(CMD_PKG) ;; \
		*) \
			echo "Unsupported TARGET='$(TARGET)'. Use: all | linux | darwin | windows" >&2; exit 1 ;; \
	esac
	@ls -lh $(DIST_DIR)/$(BINARY)-*

docker-build: ## Build production scratch Docker image (grok-gateway:latest)
	docker build -t $(BINARY):latest .

clean: ## Remove built binaries
	rm -rf $(DIST_DIR)

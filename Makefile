GO ?= go
GOLANGCI_LINT_VERSION ?= v2.15.0

.PHONY: test test-race vet fmt tidy check-boundary lint

test:
	$(GO) test ./...
	cd hertz && $(GO) test ./...

test-race:
	$(GO) test -race ./...
	cd hertz && $(GO) test -race ./...

vet:
	$(GO) vet ./...
	cd hertz && $(GO) vet ./...

fmt:
	$(GO) fmt ./...
	cd hertz && $(GO) fmt ./...

tidy:
	$(GO) mod tidy
	@echo "hertz 按发布 tag 引用核心库；核心库 tag 推送后执行: cd hertz && $(GO) mod tidy"

check-boundary:
	@if $(GO) list -deps ./... | grep -q 'github.com/cloudwego/hertz'; then \
		echo "core module must not depend on hertz"; \
		exit 1; \
	fi
	@echo "boundary ok"

lint:
	$(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...
	cd hertz && $(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...

GO ?= go

.PHONY: test test-race vet fmt tidy check-boundary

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
	cd hertz && $(GO) mod tidy

check-boundary:
	@if $(GO) list -deps ./... | grep -q 'github.com/cloudwego/hertz'; then \
		echo "core module must not depend on hertz"; \
		exit 1; \
	fi
	@echo "boundary ok"

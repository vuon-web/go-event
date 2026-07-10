# Dev tasks for the go-event module itself. For NATS cluster operations
# (streams, consumers, pub/sub against the local docker cluster), see
# docker/Makefile instead.

# Packages held to the coverage gate below. pkg/broker is pure interfaces
# (nothing to unit test) and is excluded rather than trivially "covered".
# pkg/transport/nats and examples/quickstart are deliberately excluded too:
# their uncovered code (Publish/Subscribe/Request, New, main) only exercises
# meaningfully against a live broker, which is covered by manually running
# examples/quickstart against the local NATS cluster (see CONTRIBUTING.md),
# not by this unit-test gate.
COVER_PKGS := ./pkg/event/... ./pkg/config/... ./pkg/middleware/... ./pkg/serializer/... ./pkg/retry/...
COVER_THRESHOLD := 90
COVER_PROFILE := coverage.out

.PHONY: build test vet fmt fmt-check lint tidy cover cover-check

build:
	go build ./...

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

fmt-check:
	@fmt_out="$$(gofmt -l .)"; \
	if [ -n "$$fmt_out" ]; then \
		echo "The following files are not gofmt-formatted:"; \
		echo "$$fmt_out"; \
		exit 1; \
	fi

lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run; \
	else \
		echo "golangci-lint not installed; skipping (see https://golangci-lint.run/welcome/install/)"; \
	fi

tidy:
	go mod tidy

cover:
	go test -coverprofile=$(COVER_PROFILE) $(COVER_PKGS)
	go tool cover -func=$(COVER_PROFILE) | tail -1

cover-check: cover
	@total=$$(go tool cover -func=$(COVER_PROFILE) | tail -1 | awk '{print $$3}' | tr -d '%'); \
	echo "Core package coverage: $$total% (threshold: $(COVER_THRESHOLD)%)"; \
	awk -v t="$$total" -v th="$(COVER_THRESHOLD)" 'BEGIN { exit !(t + 0 >= th + 0) }' || { \
		echo "Coverage $$total% is below the $(COVER_THRESHOLD)% threshold for: $(COVER_PKGS)"; \
		exit 1; \
	}

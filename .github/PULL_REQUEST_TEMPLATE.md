## What does this change do, and why?

<!-- Explain the motivation, not just the mechanics. -->

## How was this tested?

<!-- go test ./... ? Run against the local NATS cluster? A new example? -->

## Checklist

- [ ] `gofmt -l .` is clean
- [ ] `go vet ./...` is clean
- [ ] `go test ./...` passes
- [ ] `make cover-check` passes (if you touched pkg/event, pkg/config,
      pkg/middleware, pkg/serializer, or pkg/retry)
- [ ] New/changed behavior has test coverage or a runnable example

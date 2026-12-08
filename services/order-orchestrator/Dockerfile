# syntax=docker/dockerfile:1
# Order Orchestrator image (Task 32). Multi-stage: build with the pinned Go toolchain, run a
# static binary on distroless as non-root. Readable tags are in the comments; the digests pin.

# golang:1.26 (Go 1.26.11, Debian 13), matching `toolchain go1.26.11` in go.mod
FROM golang@sha256:dd1390438221f8eeb6ac8d2c298a22a55a7212a09d2e66bee100f6103e036d62 AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-trimpath GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY cmd ./cmd
COPY internal ./internal
# The production build has NO test hooks (no -tags testhooks).
RUN go build -ldflags="-s -w" -o /out/orchestrator ./cmd/orchestrator \
 && go build -ldflags="-s -w" -o /out/healthcheck ./cmd/healthcheck

# gcr.io/distroless/static-debian12:nonroot (uid 65532, no shell, no package manager)
FROM gcr.io/distroless/static-debian12@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/orchestrator /orchestrator
COPY --from=build /out/healthcheck /healthcheck
USER 65532:65532
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=6 CMD ["/healthcheck", "http://127.0.0.1:8080/readyz"]
ENTRYPOINT ["/orchestrator"]

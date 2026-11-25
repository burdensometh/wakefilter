ARG GO_IMAGE=golang:1.24.2-bookworm
FROM ${GO_IMAGE} AS builder
ARG GO_BIN_DIR=/usr/local/go/bin
ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN mkdir -p /out/state && PATH="${GO_BIN_DIR}:$PATH" go build -trimpath -ldflags="-s -w" -o /out/wakefilter ./cmd/wakefilter

FROM scratch
COPY --from=builder /out/wakefilter /wakefilter
COPY --from=builder --chown=65532:65532 /out/state /state
USER 65532:65532
ENTRYPOINT ["/wakefilter"]
CMD ["-state-dir", "/state"]

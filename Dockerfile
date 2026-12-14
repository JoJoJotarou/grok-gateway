FROM golang:1.26-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/
COPY web/ ./web/

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/grok-gateway ./cmd/server \
    && mkdir -p /out/data \
    && chown 10001:10001 /out/data

# Pure scratch runtime image: zero extra base image downloads, ~12MB total size.
# Timezone data is embedded via _ "time/tzdata" in Go; CA certs come straight from builder.
FROM scratch

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder --chown=10001:10001 /out/data /data
COPY --from=builder /out/grok-gateway /grok-gateway

USER 10001:10001
WORKDIR /data
VOLUME ["/data"]
EXPOSE 8090

ENV LISTEN_ADDR=0.0.0.0:8090 \
    DB_PATH=/data/gateway.db

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/grok-gateway", "-healthcheck"]

ENTRYPOINT ["/grok-gateway"]

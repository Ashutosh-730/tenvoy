FROM golang:1.27-alpine AS builder

WORKDIR /src
RUN apk add --no-cache ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/controlplane ./cmd/controlplane
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker

FROM alpine:3.21 AS controlplane
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 appuser
USER appuser
COPY --from=builder /out/controlplane /usr/local/bin/controlplane
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/controlplane"]

FROM alpine:3.21 AS worker
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 appuser
USER appuser
COPY --from=builder /out/worker /usr/local/bin/worker
ENTRYPOINT ["/usr/local/bin/worker"]

FROM golang:1.26-alpine AS builder

RUN apk add --no-cache ca-certificates && mkdir -p /data

WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /rss-feed-parser .

FROM scratch

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /rss-feed-parser /rss-feed-parser
COPY --from=builder --chown=65532:65532 /data /data

USER 65532:65532
ENTRYPOINT ["/rss-feed-parser"]

FROM golang:1.26-alpine AS builder
ARG GOPROXY
ENV GOPROXY=${GOPROXY}

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gorelay ./cmd/gorelay

FROM builder AS legacy-tools
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/publisher ./cmd/publisher \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/mcp-check ./cmd/mcp-check

FROM alpine:3.21 AS runtime-base

ENV GORELAY_ENV=production

RUN apk add --no-cache ca-certificates
RUN addgroup -S gorelay && adduser -S gorelay -G gorelay

WORKDIR /app
COPY --from=builder /out/gorelay /app/gorelay
COPY configs /app/configs
COPY web /app/web

RUN mkdir -p /app/data/snapshots && chown -R gorelay:gorelay /app
USER gorelay

EXPOSE 8080
CMD ["/app/gorelay", "--role=all"]

FROM runtime-base AS legacy-runtime
COPY --from=legacy-tools /out/publisher /app/publisher
COPY --from=legacy-tools /out/worker /app/worker
COPY --from=legacy-tools /out/mcp-check /app/mcp-check

FROM runtime-base AS runtime

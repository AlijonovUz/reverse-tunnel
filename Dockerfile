FROM golang:1.27-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/reverse-tunnel ./cmd/server

FROM alpine:3.21

RUN apk add --no-cache ca-certificates \
    && adduser -D -H -u 10001 app

COPY --from=builder /out/reverse-tunnel /usr/local/bin/reverse-tunnel

USER app

ENV LISTEN_ADDR=":8080"
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/reverse-tunnel"]

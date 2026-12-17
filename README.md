# Reverse Tunnel

Self-hosted 1-to-1 reverse tunnel modeled after `cloudflared`, written in Go. Exposes a local HTTP service through a WebSocket tunnel protected by `X-Tunnel-Key`.

## Architecture

- `cmd/server` — starts the stateless tunnel server using environment variables.
- `cmd/client` — CLI (`reverse-tunnel`) for initializing (`~/.reverse-tunnel/config.json`) and running the tunnel client.
- `internal/config` — `.env` and config loading, saving, validation, and key generation.
- `internal/tunnel` — WebSocket handshake (`X-Tunnel-Key`), request/response forwarding, reconnection, and logging.

## Install & Build

Install the `reverse-tunnel` client binary into `~/.local/bin` (or set `INSTALL_DIR` to a custom directory):

```bash
chmod +x install.sh
./install.sh
```

Or build binaries manually into `bin/`:

```bash
go build -o bin/tunnel-server ./cmd/server
go build -o bin/tunnel-client ./cmd/client
```

## Server Usage (Environment Variables)

The server is stateless and reads configuration from environment variables (and `.env` if loaded):

- `TUNNEL_KEY` (required) — shared secret key checked against `X-Tunnel-Key` on `/ws`.
- `LISTEN_ADDR` (required) — listen address for HTTP and `/ws` traffic (for example, `:8080` or `127.0.0.1:8080`).

```bash
TUNNEL_KEY="your-secret-key" LISTEN_ADDR=":8080" ./bin/tunnel-server
```

## Client Usage (Config File)

Client configuration is stored at `~/.reverse-tunnel/config.json` by default.

### 1. Initialize config (`init`)

Generate a new tunnel key automatically:

```bash
reverse-tunnel init \
  --server ws://127.0.0.1:8080/ws \
  --local http://127.0.0.1:8000
```

Or provide an existing key from the server:

```bash
reverse-tunnel init \
  --server wss://tunnel.example.com/ws \
  --local http://127.0.0.1:8000 \
  --key "your-secret-key"
```

### 2. Run tunnel (`run`)

```bash
reverse-tunnel run
```

To use a custom config path:

```bash
reverse-tunnel run --config /path/to/config.json
```

To point to a different local port later, update `"local_addr"` in `~/.reverse-tunnel/config.json` and restart `reverse-tunnel run`.

## Notes

- Keep `~/.reverse-tunnel/config.json`, `.env`, and `TUNNEL_KEY` out of version control.
- When running behind a reverse proxy (such as Nginx) with TLS, connect the client over `wss://<domain>/ws` so the public URL is shown as `https://<domain>`.

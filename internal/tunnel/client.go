package tunnel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"reverse-tunnel/internal/config"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// client maintains the WebSocket connection to the tunnel server and forwards requests locally.
type client struct {
	serverAddr string       // Tunnel server WebSocket URL
	localAddr  string       // Base URL of the local service receiving forwarded requests
	tunnelKey  string       // Secret key sent during the WebSocket handshake
	httpClient *http.Client // HTTP client with timeout for calling the local service
	writeMu    sync.Mutex   // Serializes WebSocket writes across concurrent request goroutines
}

// RunClient validates cfg and maintains a persistent reconnect loop until ctx is canceled.
func RunClient(ctx context.Context, cfg config.Config) error {
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}

	c := &client{
		serverAddr: strings.TrimSpace(cfg.ServerAddr),
		localAddr:  strings.TrimRight(strings.TrimSpace(cfg.LocalAddr), "/"),
		tunnelKey:  strings.TrimSpace(cfg.TunnelKey),
		// Cap each local service request at 30 seconds to match the server tunnel timeout.
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}

	publicURL := wsToHTTPURL(c.serverAddr)
	log.Printf("[client] starting tunnel %s -> %s", publicURL, c.localAddr)

	for {
		if ctx.Err() != nil {
			log.Printf("[client] stopped")
			return nil
		}

		if err := c.connectAndServe(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("[ws] connection error: %v", err)
		}

		// Back off 2 seconds before reconnecting after a dropped connection.
		select {
		case <-ctx.Done():
			log.Printf("[client] stopped")
			return nil
		case <-time.After(2 * time.Second):
			log.Printf("[ws] reconnecting to %s...", c.serverAddr)
		}
	}
}

// connectAndServe dials the tunnel server and dispatches incoming requests concurrently.
func (c *client) connectAndServe(ctx context.Context) error {
	log.Printf("[ws] connecting to %s", c.serverAddr)

	opts := &websocket.DialOptions{
		HTTPHeader: http.Header{
			tunnelKeyHeader: []string{c.tunnelKey},
		},
	}

	conn, _, err := websocket.Dial(ctx, c.serverAddr, opts)
	if err != nil {
		return fmt.Errorf("failed to WebSocket dial: %w", err)
	}
	defer conn.CloseNow()

	log.Printf("[ws] connected to %s", c.serverAddr)
	defer log.Printf("[ws] disconnected from %s", c.serverAddr)

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}

		var req request
		if err := json.Unmarshal(data, &req); err != nil {
			log.Printf("[tunnel] failed to decode incoming request: %v", err)
			continue
		}

		// Handle each request in its own goroutine so slow local responses do not block the read loop.
		go c.handleRequest(ctx, conn, req)
	}
}

// handleRequest replays a tunneled request against localAddr and sends the response back to the server.
func (c *client) handleRequest(ctx context.Context, conn *websocket.Conn, req request) {
	start := time.Now()
	targetURL := c.localAddr + req.Path

	httpReq, err := http.NewRequestWithContext(ctx, req.Method, targetURL, bytes.NewReader(req.Body))
	if err != nil {
		log.Printf("[forward] [%s] %s %s -> err: %v", req.ID, req.Method, req.Path, err)
		c.sendResponse(ctx, conn, response{
			ID:     req.ID,
			Status: http.StatusBadGateway,
			Body:   []byte("failed to create local request"),
		})
		return
	}

	httpReq.Header = http.Header(req.Headers).Clone()
	// Strip hop-by-hop headers so the local HTTP client manages its own transport connection.
	httpReq.Header.Del("Connection")
	httpReq.Header.Del("Upgrade")

	// Return 502 Bad Gateway if the local service is unreachable or fails to respond.
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		log.Printf("[forward] [%s] %s %s -> 502 (%s): %v", req.ID, req.Method, req.Path, time.Since(start).Round(time.Millisecond), err)
		c.sendResponse(ctx, conn, response{
			ID:     req.ID,
			Status: http.StatusBadGateway,
			Body:   []byte("local service unreachable"),
		})
		return
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		log.Printf("[forward] [%s] %s %s -> 502 (%s): %v", req.ID, req.Method, req.Path, time.Since(start).Round(time.Millisecond), err)
		c.sendResponse(ctx, conn, response{
			ID:     req.ID,
			Status: http.StatusBadGateway,
			Body:   []byte("failed to read local response"),
		})
		return
	}

	if int64(len(respBody)) > maxBodyBytes {
		log.Printf("[forward] [%s] %s %s -> 502 (%s): local response too large", req.ID, req.Method, req.Path, time.Since(start).Round(time.Millisecond))
		c.sendResponse(ctx, conn, response{
			ID:     req.ID,
			Status: http.StatusBadGateway,
			Body:   []byte("local response too large"),
		})
		return
	}

	log.Printf("[forward] [%s] %s %s -> %d (%s)", req.ID, req.Method, req.Path, resp.StatusCode, time.Since(start).Round(time.Millisecond))
	c.sendResponse(ctx, conn, response{
		ID:      req.ID,
		Status:  resp.StatusCode,
		Headers: resp.Header.Clone(),
		Body:    respBody,
	})
}

// sendResponse marshals resp to JSON and writes it to the WebSocket connection safely.
func (c *client) sendResponse(ctx context.Context, conn *websocket.Conn, resp response) {
	raw, err := json.Marshal(resp)
	if err != nil {
		log.Printf("[ws] [%s] marshal response error: %v", resp.ID, err)
		return
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if err := conn.Write(ctx, websocket.MessageText, raw); err != nil {
		log.Printf("[ws] [%s] write response error: %v", resp.ID, err)
	}
}

// wsToHTTPURL converts a ws/wss WebSocket URL into an http/https URL for display in logs.
func wsToHTTPURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	switch {
	case strings.HasPrefix(trimmed, "wss://"):
		trimmed = "https://" + strings.TrimPrefix(trimmed, "wss://")
	case strings.HasPrefix(trimmed, "ws://"):
		trimmed = "http://" + strings.TrimPrefix(trimmed, "ws://")
	}

	return strings.TrimSuffix(trimmed, "/ws")
}

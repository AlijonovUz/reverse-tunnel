package tunnel

import (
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

// clientStream holds the request body writer and cancellation handle for an in-flight tunneled request.
type clientStream struct {
	bodyWriter *io.PipeWriter
	cancel     context.CancelFunc
}

// client maintains the WebSocket connection to the tunnel server and forwards requests locally.
type client struct {
	serverAddr string                   // Tunnel server WebSocket URL
	localAddr  string                   // Base URL of the local service receiving forwarded requests
	tunnelKey  string                   // Secret key sent during the WebSocket handshake
	httpClient *http.Client             // HTTP client used to call the local service
	writeMu    sync.Mutex               // Serializes WebSocket writes across concurrent streams
	mu         sync.Mutex               // Guards concurrent access to streams
	streams    map[string]*clientStream // Active incoming request streams keyed by request ID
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
		// Do not set a hard client timeout on streaming bodies; rely on per-request contexts.
		httpClient: &http.Client{},
		streams:    make(map[string]*clientStream),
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

// connectAndServe dials the tunnel server and routes incoming TunnelFrames to per-request streams.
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
	defer func() {
		// Cancel all in-flight local requests when the tunnel connection drops.
		c.mu.Lock()
		for reqID, st := range c.streams {
			st.cancel()
			_ = st.bodyWriter.CloseWithError(errors.New("tunnel disconnected"))
			delete(c.streams, reqID)
		}
		c.mu.Unlock()
		log.Printf("[ws] disconnected from %s", c.serverAddr)
	}()

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}

		var frame TunnelFrame
		if err := json.Unmarshal(data, &frame); err != nil {
			log.Printf("[tunnel] failed to decode incoming frame: %v", err)
			continue
		}

		switch frame.Type {
		case frameReqStart:
			pr, pw := io.Pipe()
			reqCtx, cancel := context.WithTimeout(ctx, tunnelResponseTimeout)

			st := &clientStream{
				bodyWriter: pw,
				cancel:     cancel,
			}

			c.mu.Lock()
			if old, exists := c.streams[frame.ReqID]; exists {
				old.cancel()
				_ = old.bodyWriter.CloseWithError(errors.New("replaced by new request"))
			}
			c.streams[frame.ReqID] = st
			c.mu.Unlock()

			go c.handleStreamRequest(reqCtx, conn, frame, pr, pw)

		case frameReqChunk:
			c.mu.Lock()
			st, ok := c.streams[frame.ReqID]
			c.mu.Unlock()
			if !ok {
				continue
			}
			if len(frame.Data) > 0 {
				if _, err := st.bodyWriter.Write(frame.Data); err != nil {
					_ = st.bodyWriter.CloseWithError(err)
				}
			}

		case frameReqEnd:
			c.mu.Lock()
			st, ok := c.streams[frame.ReqID]
			c.mu.Unlock()
			if !ok {
				continue
			}
			if frame.Error != "" {
				_ = st.bodyWriter.CloseWithError(errors.New(frame.Error))
			} else {
				_ = st.bodyWriter.Close()
			}

		case frameCancel:
			c.mu.Lock()
			st, ok := c.streams[frame.ReqID]
			if ok {
				delete(c.streams, frame.ReqID)
			}
			c.mu.Unlock()
			if ok {
				st.cancel()
				errMsg := frame.Error
				if errMsg == "" {
					errMsg = "request canceled by server"
				}
				_ = st.bodyWriter.CloseWithError(errors.New(errMsg))
			}
		}
	}
}

// handleStreamRequest forwards a streamed request to localAddr and streams the response back.
func (c *client) handleStreamRequest(
	ctx context.Context,
	conn *websocket.Conn,
	startFrame TunnelFrame,
	bodyReader *io.PipeReader,
	bodyWriter *io.PipeWriter,
) {
	start := time.Now()
	reqID := startFrame.ReqID

	defer func() {
		c.mu.Lock()
		delete(c.streams, reqID)
		c.mu.Unlock()
		_ = bodyReader.Close()
		_ = bodyWriter.Close()
	}()

	targetURL := c.localAddr + startFrame.PathQuery
	httpReq, err := http.NewRequestWithContext(ctx, startFrame.Method, targetURL, bodyReader)
	if err != nil {
		log.Printf("[forward] [%s] %s %s -> err: %v", reqID, startFrame.Method, startFrame.PathQuery, err)
		_ = c.sendFrame(ctx, conn, TunnelFrame{
			Type:  frameRespStart,
			ReqID: reqID,
			Error: "failed to create local request",
		})
		return
	}

	httpReq.Header = http.Header(startFrame.Headers).Clone()
	// Strip hop-by-hop headers so the local HTTP client manages its own transport connection.
	httpReq.Header.Del("Connection")
	httpReq.Header.Del("Upgrade")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		log.Printf("[forward] [%s] %s %s -> 502 (%s): %v", reqID, startFrame.Method, startFrame.PathQuery, time.Since(start).Round(time.Millisecond), err)
		_ = c.sendFrame(ctx, conn, TunnelFrame{
			Type:  frameRespStart,
			ReqID: reqID,
			Error: "local service unreachable",
		})
		return
	}
	defer resp.Body.Close()

	// Send response status and headers first so the server can start streaming immediately.
	if err := c.sendFrame(ctx, conn, TunnelFrame{
		Type:    frameRespStart,
		ReqID:   reqID,
		Status:  resp.StatusCode,
		Headers: resp.Header.Clone(),
	}); err != nil {
		log.Printf("[ws] [%s] resp_start write error: %v", reqID, err)
		return
	}

	// Stream the local response body in framed chunks instead of buffering it in memory.
	limitedBody := io.LimitReader(resp.Body, maxBodyBytes)
	err = pumpReaderToFrame(
		ctx,
		reqID,
		frameRespChunk,
		frameRespEnd,
		limitedBody,
		defaultChunkSize,
		func(f TunnelFrame) error {
			return c.sendFrame(ctx, conn, f)
		},
	)
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		log.Printf("[forward] [%s] response pump error: %v", reqID, err)
		_ = c.sendFrame(context.Background(), conn, TunnelFrame{
			Type:  frameCancel,
			ReqID: reqID,
			Error: err.Error(),
		})
		return
	}

	log.Printf("[forward] [%s] %s %s -> %d (%s)", reqID, startFrame.Method, startFrame.PathQuery, resp.StatusCode, time.Since(start).Round(time.Millisecond))
}

// sendFrame marshals and writes a single TunnelFrame to the WebSocket connection safely.
func (c *client) sendFrame(ctx context.Context, conn *websocket.Conn, frame TunnelFrame) error {
	raw, err := json.Marshal(frame)
	if err != nil {
		log.Printf("[ws] [%s] marshal frame error: %v", frame.ReqID, err)
		return err
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if err := conn.Write(ctx, websocket.MessageText, raw); err != nil {
		log.Printf("[ws] [%s] write frame error: %v", frame.ReqID, err)
		return err
	}
	return nil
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

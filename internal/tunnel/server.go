package tunnel

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"reverse-tunnel/internal/config"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// server manages the active tunnel client WebSocket connection and dispatches incoming HTTP requests.
type server struct {
	tunnelKey string                   // Expected secret key for authenticating client WebSocket connections
	mu        sync.Mutex               // Guards concurrent access to conn and pending
	conn      *websocket.Conn          // Currently active tunnel client WebSocket connection
	writeMu   sync.Mutex               // Serializes WebSocket writes across concurrent HTTP handlers
	pending   map[string]chan response // In-flight requests awaiting a client response, keyed by request ID
	reqSeq    atomic.Uint64            // Monotonic counter for generating unique request IDs
}

// RunServer starts the HTTP/WebSocket server on listenAddr and shuts down gracefully when ctx is canceled.
func RunServer(ctx context.Context, cfg config.Config, listenAddr string) error {
	if strings.TrimSpace(cfg.TunnelKey) == "" {
		return errors.New("tunnel key cannot be empty")
	}

	listenAddr = strings.TrimSpace(listenAddr)
	if listenAddr == "" {
		return errors.New("listen address cannot be empty")
	}

	s := &server{
		tunnelKey: cfg.TunnelKey,
		pending:   make(map[string]chan response),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.handleWS)
	mux.HandleFunc("/", s.handleHTTP)

	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		<-ctx.Done()
		log.Printf("[server] shutdown signal received, stopping %s", listenAddr)
		// Allow up to 5 seconds for active requests to finish during graceful shutdown.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		errCh <- srv.Shutdown(shutdownCtx)
	}()

	log.Printf("[server] listening on %s (ws: /ws, http: /)", listenAddr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("failed to start tunnel server: %w", err)
	}

	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("failed to shut down tunnel server: %w", err)
	}

	log.Printf("[server] stopped cleanly")
	return nil
}

// handleWS authenticates the tunnel client, registers its connection, and routes incoming responses.
func (s *server) handleWS(w http.ResponseWriter, r *http.Request) {
	clientKey := strings.TrimSpace(r.Header.Get(tunnelKeyHeader))
	if clientKey == "" || subtle.ConstantTimeCompare([]byte(clientKey), []byte(s.tunnelKey)) != 1 {
		log.Printf("[ws] unauthorized connection attempt from %s", r.RemoteAddr)
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		log.Printf("[ws] accept error from %s: %v", r.RemoteAddr, err)
		return
	}
	conn.SetReadLimit(16 * 1024 * 1024)
	defer conn.CloseNow()

	s.mu.Lock()
	// Close any existing client connection so only one active tunnel session runs at a time.
	if s.conn != nil {
		log.Printf("[ws] replacing existing client connection with %s", r.RemoteAddr)
		s.conn.Close(websocket.StatusNormalClosure, "replaced by new client")
	}
	s.conn = conn
	s.mu.Unlock()

	log.Printf("[ws] client connected from %s", r.RemoteAddr)

	defer func() {
		s.mu.Lock()
		// Clear s.conn only if it still points to this connection (not already replaced).
		if s.conn == conn {
			s.conn = nil
		}
		s.mu.Unlock()
		log.Printf("[ws] client disconnected (%s)", r.RemoteAddr)
	}()

	for {
		_, data, err := conn.Read(r.Context())
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				log.Printf("[ws] read error from %s: %v", r.RemoteAddr, err)
			}
			return
		}

		var resp response
		if err := json.Unmarshal(data, &resp); err != nil {
			log.Printf("[ws] invalid response payload from %s: %v", r.RemoteAddr, err)
			continue
		}

		s.mu.Lock()
		ch, ok := s.pending[resp.ID]
		if ok {
			delete(s.pending, resp.ID)
		}
		s.mu.Unlock()

		// Deliver the response to the waiting HTTP handler.
		if ok {
			ch <- resp
			close(ch)
		}
	}
}

// handleHTTP forwards an incoming public HTTP request over WebSocket and writes the tunneled response.
func (s *server) handleHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	reqID := fmt.Sprintf("req-%d", s.reqSeq.Add(1))
	uri := r.URL.RequestURI()

	log.Printf("[http] [%s] -> %s %s from %s", reqID, r.Method, uri, r.RemoteAddr)

	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()

	// Return 502 Bad Gateway when no tunnel client is connected.
	if conn == nil {
		log.Printf("[http] [%s] <- 502 no active client connected", reqID)
		http.Error(w, "no active tunnel client connected", http.StatusBadGateway)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			log.Printf("[http] [%s] <- 413 request body too large", reqID)
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}

		log.Printf("[http] [%s] <- 400 failed to read body: %v", reqID, err)
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}

	respCh := make(chan response, 1)

	s.mu.Lock()
	s.pending[reqID] = respCh
	s.mu.Unlock()

	// Ensure the pending entry is removed on return (response received, cancel, or timeout).
	defer func() {
		s.mu.Lock()
		delete(s.pending, reqID)
		s.mu.Unlock()
	}()

	reqPayload := request{
		ID:      reqID,
		Method:  r.Method,
		Path:    uri,
		Headers: r.Header.Clone(),
		Body:    body,
	}

	rawReq, err := json.Marshal(reqPayload)
	if err != nil {
		log.Printf("[http] [%s] <- 500 marshal error: %v", reqID, err)
		http.Error(w, "failed to encode tunnel request", http.StatusInternalServerError)
		return
	}

	s.writeMu.Lock()
	writeErr := conn.Write(r.Context(), websocket.MessageText, rawReq)
	s.writeMu.Unlock()
	if writeErr != nil {
		log.Printf("[http] [%s] <- 502 ws write error: %v", reqID, writeErr)
		http.Error(w, "failed to forward request to client", http.StatusBadGateway)
		return
	}

	// Wait for the client response, caller cancellation, or a 30-second tunnel timeout.
	select {
	case resp := <-respCh:
		for k, vals := range resp.Headers {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.Status)
		_, _ = w.Write(resp.Body)
		log.Printf("[http] [%s] <- %d (%s)", reqID, resp.Status, time.Since(start).Round(time.Millisecond))
	case <-r.Context().Done():
		log.Printf("[http] [%s] <- 504 request canceled (%s)", reqID, time.Since(start).Round(time.Millisecond))
		http.Error(w, "request canceled", http.StatusGatewayTimeout)
	case <-time.After(30 * time.Second):
		log.Printf("[http] [%s] <- 504 tunnel response timeout (%s)", reqID, time.Since(start).Round(time.Millisecond))
		http.Error(w, "tunnel response timeout", http.StatusGatewayTimeout)
	}
}

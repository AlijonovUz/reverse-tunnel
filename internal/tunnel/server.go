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

const tunnelResponseTimeout = 30 * time.Second

// respHead carries response metadata (status code, headers, or error) from handleWS to handleHTTP.
type respHead struct {
	status  int
	headers map[string][]string
	err     string
}

// serverStream holds the response header channel and io.Pipe pair for a single in-flight HTTP request.
type serverStream struct {
	headCh     chan respHead
	bodyWriter *io.PipeWriter
	bodyReader *io.PipeReader
}

// server manages the active tunnel client WebSocket connection and dispatches incoming HTTP requests.
type server struct {
	tunnelKey string                   // Expected secret key for authenticating client WebSocket connections
	mu        sync.Mutex               // Guards concurrent access to conn and pending
	conn      *websocket.Conn          // Currently active tunnel client WebSocket connection
	writeMu   sync.Mutex               // Serializes WebSocket writes across concurrent HTTP handlers
	pending   map[string]*serverStream // In-flight requests awaiting a streamed response, keyed by request ID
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
		pending:   make(map[string]*serverStream),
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

// handleWS authenticates the tunnel client, registers its connection, and routes incoming frames.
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

		// Fail all in-flight streams so HTTP handlers do not block after a disconnect.
		for reqID, st := range s.pending {
			_ = st.bodyWriter.CloseWithError(errors.New("tunnel client disconnected"))
			select {
			case st.headCh <- respHead{err: "tunnel client disconnected"}:
			default:
			}
			delete(s.pending, reqID)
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

		var frame TunnelFrame
		if err := json.Unmarshal(data, &frame); err != nil {
			log.Printf("[ws] invalid frame payload from %s: %v", r.RemoteAddr, err)
			continue
		}

		s.mu.Lock()
		st, ok := s.pending[frame.ReqID]
		s.mu.Unlock()
		if !ok {
			continue
		}

		switch frame.Type {
		case frameRespStart:
			select {
			case st.headCh <- respHead{
				status:  frame.Status,
				headers: frame.Headers,
				err:     frame.Error,
			}:
			default:
			}

		case frameRespChunk:
			if len(frame.Data) > 0 {
				if _, err := st.bodyWriter.Write(frame.Data); err != nil {
					_ = st.bodyWriter.CloseWithError(err)
				}
			}

		case frameRespEnd:
			if frame.Error != "" {
				_ = st.bodyWriter.CloseWithError(errors.New(frame.Error))
			} else {
				_ = st.bodyWriter.Close()
			}

			s.mu.Lock()
			delete(s.pending, frame.ReqID)
			s.mu.Unlock()

		case frameCancel:
			errMsg := frame.Error
			if errMsg == "" {
				errMsg = "stream canceled by client"
			}

			_ = st.bodyWriter.CloseWithError(errors.New(errMsg))
			select {
			case st.headCh <- respHead{err: errMsg}:
			default:
			}

			s.mu.Lock()
			delete(s.pending, frame.ReqID)
			s.mu.Unlock()
		}
	}
}

// handleHTTP streams an incoming HTTP request over WebSocket and pipes the tunneled response back.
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
	pr, pw := io.Pipe()
	st := &serverStream{
		headCh:     make(chan respHead, 1),
		bodyWriter: pw,
		bodyReader: pr,
	}

	s.mu.Lock()
	s.pending[reqID] = st
	s.mu.Unlock()

	// Ensure pending state and pipe descriptors are cleaned up on every exit path.
	defer func() {
		s.mu.Lock()
		delete(s.pending, reqID)
		s.mu.Unlock()
		_ = pr.Close()
		_ = pw.Close()
	}()

	// Announce the request metadata before streaming body chunks.
	if err := s.sendFrame(r.Context(), conn, TunnelFrame{
		Type:      frameReqStart,
		ReqID:     reqID,
		Method:    r.Method,
		PathQuery: uri,
		Headers:   r.Header.Clone(),
	}); err != nil {
		log.Printf("[http] [%s] <- 502 req_start write error: %v", reqID, err)
		http.Error(w, "failed to forward request to client", http.StatusBadGateway)
		return
	}

	respCtx, cancelResp := context.WithTimeout(r.Context(), tunnelResponseTimeout)
	defer cancelResp()

	pumpCtx, cancelPump := context.WithCancel(respCtx)
	defer cancelPump()

	// Stream the request body concurrently so headers/responses can flow without buffering.
	go func() {
		err := pumpReaderToFrame(
			pumpCtx,
			reqID,
			frameReqChunk,
			frameReqEnd,
			r.Body,
			defaultChunkSize,
			func(f TunnelFrame) error {
				return s.sendFrame(pumpCtx, conn, f)
			},
		)
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			log.Printf("[http] [%s] request body pump error: %v", reqID, err)
		}
	}()

	select {
	case head := <-st.headCh:
		if head.err != "" {
			log.Printf("[http] [%s] <- 502 upstream error: %s", reqID, head.err)
			http.Error(w, head.err, http.StatusBadGateway)
			return
		}
		for k, vals := range head.headers {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		status := head.status
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		if _, err := io.Copy(w, st.bodyReader); err != nil {
			log.Printf("[http] [%s] response stream copy error: %v", reqID, err)
		}
		log.Printf("[http] [%s] <- %d (%s)", reqID, status, time.Since(start).Round(time.Millisecond))

	case <-respCtx.Done():
		cancelPump()
		reason := respCtx.Err().Error()
		msg := "request canceled"
		if errors.Is(respCtx.Err(), context.DeadlineExceeded) {
			reason = "tunnel response timeout"
			msg = "tunnel response timeout"
		}
		_ = s.sendFrame(context.Background(), conn, TunnelFrame{
			Type:  frameCancel,
			ReqID: reqID,
			Error: reason,
		})
		log.Printf("[http] [%s] <- 504 %s (%s)", reqID, msg, time.Since(start).Round(time.Millisecond))
		http.Error(w, msg, http.StatusGatewayTimeout)
	}
}

// sendFrame marshals and writes a single TunnelFrame to WebSocket under writeMu.
func (s *server) sendFrame(ctx context.Context, conn *websocket.Conn, frame TunnelFrame) error {
	raw, err := json.Marshal(frame)
	if err != nil {
		return err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return conn.Write(ctx, websocket.MessageText, raw)
}

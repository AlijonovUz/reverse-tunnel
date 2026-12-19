package tunnel

const (
	tunnelKeyHeader = "X-Tunnel-Key" // HTTP header used to authenticate the client WebSocket handshake
	maxBodyBytes    = 10 << 20       // Maximum allowed request/response body size (10 MiB)

	defaultChunkSize = 64 * 1024 // Default streaming chunk size (64 KiB)

	frameReqStart  = "req_start"  // Marks the start of a tunneled HTTP request and carries its metadata
	frameReqChunk  = "req_chunk"  // Carries a sequential chunk of the request body
	frameReqEnd    = "req_end"    // Signals completion (or read failure) of the request body stream
	frameRespStart = "resp_start" // Marks the start of a tunneled HTTP response (status and headers)
	frameRespChunk = "resp_chunk" // Carries a sequential chunk of the response body
	frameRespEnd   = "resp_end"   // Signals completion (or read failure) of the response body stream
	frameCancel    = "cancel"     // Aborts an in-flight streamed request/response on timeout or disconnect
)

// TunnelFrame represents a single framed message exchanged over the tunnel WebSocket connection.
type TunnelFrame struct {
	Type      string              `json:"type"`                 // Frame discriminator (req_start, resp_chunk, cancel, etc.)
	ReqID     string              `json:"req_id"`               // Correlation ID linking frames to a single HTTP exchange
	Seq       int64               `json:"seq,omitempty"`        // Monotonic 1-based sequence number for body chunks
	Method    string              `json:"method,omitempty"`     // HTTP method (used on req_start)
	PathQuery string              `json:"path_query,omitempty"` // Request URI path and query string (used on req_start)
	Status    int                 `json:"status,omitempty"`     // HTTP status code (used on resp_start)
	Headers   map[string][]string `json:"headers,omitempty"`    // HTTP headers for the request or response head
	Data      []byte              `json:"data,omitempty"`       // Raw chunk payload for req_chunk and resp_chunk frames
	Error     string              `json:"error,omitempty"`      // Stream or upstream error message, if any
}

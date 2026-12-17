package tunnel

const (
	tunnelKeyHeader = "X-Tunnel-Key" // HTTP header used to authenticate the client WebSocket handshake
	maxBodyBytes    = 10 << 20       // Maximum allowed request/response body size (10 MiB)
)

// request represents an incoming HTTP request forwarded from the server to the client over WebSocket.
type request struct {
	ID      string              `json:"id"`      // Unique identifier used to correlate request and response
	Method  string              `json:"method"`  // HTTP method (GET, POST, etc.)
	Path    string              `json:"path"`    // Request URI path and query string
	Headers map[string][]string `json:"headers"` // Original HTTP request headers
	Body    []byte              `json:"body"`    // Raw HTTP request body
}

// response represents the local service's HTTP response returned from the client to the server.
type response struct {
	ID      string              `json:"id"`      // Correlation ID matching the originating request
	Status  int                 `json:"status"`  // HTTP status code returned by the local service
	Headers map[string][]string `json:"headers"` // HTTP response headers from the local service
	Body    []byte              `json:"body"`    // Raw HTTP response body
}

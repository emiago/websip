package websip

import "net/http"

// ServerHandler adapts WebSIP connections to net/http. Each successful
// WebSocket upgrade gets its own UA and Server; OnConnection installs the
// handlers for that connection.
//
// ServerHandler can be mounted on an http.ServeMux or used directly as an
// http.Server.Handler. HTTP listener lifecycle, TLS, and graceful shutdown
// remain the responsibility of net/http.
type ServerHandler struct {
	OnConnection func(*Server, *http.Request)
	Options      []ServerOption
}

// NewServerHandler creates an HTTP handler for incoming WebSIP connections.
// onConnection is called after the WebSocket upgrade and should return after
// installing the connection's request and dialog handlers.
func NewServerHandler(onConnection func(*Server, *http.Request), options ...ServerOption) *ServerHandler {
	return &ServerHandler{
		OnConnection: onConnection,
		Options:      append([]ServerOption(nil), options...),
	}
}

// ListenAndServe is a convenience wrapper around http.ListenAndServe. Use an
// http.Server with this handler when TLS, timeouts, or graceful shutdown need
// to be configured.
func (h *ServerHandler) ListenAndServe(addr string) error {
	return http.ListenAndServe(addr, h)
}

// ServeHTTP upgrades the request to WebSocket and serves one WebSIP
// connection until the peer disconnects or the request context is cancelled.
func (h *ServerHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h == nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}

	conn, err := AcceptWebSocket(w, r)
	if err != nil {
		// AcceptWebSocket writes the HTTP error response.
		return
	}

	ua, err := newUAWithConn(conn, h.Options...)
	if err != nil {
		_ = conn.Close()
		return
	}
	server, err := NewServer(ua)
	if err != nil {
		_ = ua.Close()
		return
	}
	if h.OnConnection != nil {
		h.OnConnection(server, r)
	}
	_ = server.Serve(r.Context())
}

var _ http.Handler = (*ServerHandler)(nil)

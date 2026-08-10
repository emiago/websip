package websip

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"nhooyr.io/websocket"
)

// WebSocketSubprotocol is the negotiated WebSIP WebSocket subprotocol.
const WebSocketSubprotocol = "websip.v1"

// WebSocketConn adapts nhooyr.io/websocket to MessageConn. Each WebSocket
// message maps to exactly one WebSIP message.
type WebSocketConn struct{ conn *websocket.Conn }

// WebSocketDialer is the default client dialer. It supports both ws:// and
// wss:// targets and keeps one connection per target.
type WebSocketDialer struct {
	HTTPClient *http.Client
	Header     http.Header
	// Scheme controls host targets ("ws" by default; use "wss" for TLS).
	Scheme string

	mu     sync.Mutex
	conns  map[string]MessageConn
	closed bool
}

func NewWebSocketDialer() *WebSocketDialer { return &WebSocketDialer{} }

func (t *WebSocketDialer) Dial(ctx context.Context, target string) (MessageConn, error) {
	key := target
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, ErrClosed
	}
	if t.conns == nil {
		t.conns = make(map[string]MessageConn)
	}
	if conn := t.conns[key]; conn != nil {
		t.mu.Unlock()
		return conn, nil
	}
	// Keep the lock during dialing so concurrent requests for one destination
	// cannot create duplicate WebSockets.
	url := websocketTarget(target, t.Scheme)
	conn, _, err := DialWebSocketWithHTTPClient(ctx, url, t.Header, t.HTTPClient)
	if err != nil {
		t.mu.Unlock()
		return nil, err
	}
	t.conns[key] = conn
	t.mu.Unlock()
	return conn, nil
}

func websocketTarget(target, scheme string) string {
	if strings.HasPrefix(target, "ws://") || strings.HasPrefix(target, "wss://") {
		return target
	}
	if target == "" {
		return target
	}
	if scheme == "" {
		scheme = "ws"
	}
	return fmt.Sprintf("%s://%s/websip", scheme, target)
}

// Close closes every pooled connection. Connections remain open until this is
// called, even when no dialogs are active.
func (t *WebSocketDialer) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	conns := make([]MessageConn, 0, len(t.conns))
	for key, conn := range t.conns {
		conns = append(conns, conn)
		delete(t.conns, key)
	}
	t.mu.Unlock()
	var first error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (*WebSocketDialer) pooledDialer() {}

// WebSocketTransport is retained as a compatibility alias. New code should
// use WebSocketDialer.
type WebSocketTransport = WebSocketDialer

// NewWebSocketTransport is retained as a compatibility constructor.
func NewWebSocketTransport() *WebSocketDialer { return NewWebSocketDialer() }

func NewWebSocketConn(conn *websocket.Conn) *WebSocketConn {
	return &WebSocketConn{conn: conn}
}

// DialWebSocket opens a WebSIP WebSocket connection and negotiates websip.v1.
func DialWebSocket(ctx context.Context, url string, header http.Header) (*WebSocketConn, *http.Response, error) {
	return DialWebSocketWithHTTPClient(ctx, url, header, nil)
}

// DialWebSocketWithHTTPClient is DialWebSocket with a custom HTTP client for
// proxy, certificate, or connection-pool configuration.
func DialWebSocketWithHTTPClient(ctx context.Context, url string, header http.Header, client *http.Client) (*WebSocketConn, *http.Response, error) {
	conn, response, err := websocket.Dial(ctx, url, &websocket.DialOptions{
		HTTPHeader:   header,
		HTTPClient:   client,
		Subprotocols: []string{WebSocketSubprotocol},
	})
	if err != nil {
		return nil, response, err
	}
	return NewWebSocketConn(conn), response, nil
}

// AcceptWebSocket accepts a WebSIP WebSocket connection and negotiates
// websip.v1. The caller should validate Origin and authentication policy.
func AcceptWebSocket(w http.ResponseWriter, r *http.Request) (*WebSocketConn, error) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols: []string{WebSocketSubprotocol},
	})
	if err != nil {
		return nil, err
	}
	return NewWebSocketConn(conn), nil
}

func (c *WebSocketConn) ReadMessage(ctx context.Context) ([]byte, error) {
	_, data, err := c.conn.Read(ctx)
	return data, err
}

func (c *WebSocketConn) WriteMessage(ctx context.Context, data []byte) error {
	return c.conn.Write(ctx, websocket.MessageText, data)
}

func (c *WebSocketConn) Close() error {
	return c.conn.Close(websocket.StatusNormalClosure, "")
}

package websip

import (
	"context"
	"net/http"

	"nhooyr.io/websocket"
)

// WebSocketSubprotocol is the negotiated WebSIP WebSocket subprotocol.
const WebSocketSubprotocol = "websip.v1"

// WebSocketConn adapts nhooyr.io/websocket to MessageConn. Each WebSocket
// message maps to exactly one WebSIP message.
type WebSocketConn struct{ conn *websocket.Conn }

// WebSocketTransport is the default client transport. It supports both
// ws:// and wss:// targets.
type WebSocketTransport struct {
	HTTPClient *http.Client
	Header     http.Header
}

func NewWebSocketTransport() *WebSocketTransport { return &WebSocketTransport{} }

func (t *WebSocketTransport) Dial(ctx context.Context, target string) (MessageConn, error) {
	conn, _, err := DialWebSocketWithHTTPClient(ctx, target, t.Header, t.HTTPClient)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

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

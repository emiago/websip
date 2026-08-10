package websip

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/emiago/sipgo/sip"
)

// SIPTracer wraps a MessageConn and dumps parsed SIP messages as they cross
// the connection. It is intended for local diagnostics, not production
// logging; traces may contain bearer tokens and SDP.
type SIPTracer struct {
	Conn   MessageConn
	Parser *sip.Parser
	Writer io.Writer

	mu sync.Mutex
}

// NewSIPTracer wraps conn and writes traces to os.Stderr.
func NewSIPTracer(conn MessageConn) *SIPTracer {
	return &SIPTracer{Conn: conn, Parser: sip.NewParser(), Writer: os.Stderr}
}

func (t *SIPTracer) ReadMessage(ctx context.Context) ([]byte, error) {
	if t == nil || t.Conn == nil {
		return nil, ErrClosed
	}
	data, err := t.Conn.ReadMessage(ctx)
	if err == nil {
		t.dump("IN", data)
	}
	return data, err
}

func (t *SIPTracer) WriteMessage(ctx context.Context, data []byte) error {
	if t == nil || t.Conn == nil {
		return ErrClosed
	}
	if err := t.Conn.WriteMessage(ctx, data); err != nil {
		return err
	}
	t.dump("OUT", data)
	return nil
}

func (t *SIPTracer) Close() error {
	if t == nil || t.Conn == nil {
		return nil
	}
	return t.Conn.Close()
}

func (t *SIPTracer) dump(direction string, data []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	w := t.Writer
	if w == nil {
		w = os.Stderr
	}
	message := string(data)
	parser := t.Parser
	if parser == nil {
		parser = sip.NewParser()
	}
	if parsed, err := parser.ParseSIP(data); err == nil {
		message = parsed.String()
	}
	fmt.Fprintf(w, "\n--- WebSIP %s %s ---\n%s\n", direction, time.Now().Format(time.RFC3339Nano), message)
}

var _ MessageConn = (*SIPTracer)(nil)

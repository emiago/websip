package websip

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

type tracerConn struct {
	read  []byte
	wrote []byte
}

func (c *tracerConn) ReadMessage(context.Context) ([]byte, error) { return c.read, nil }
func (c *tracerConn) WriteMessage(_ context.Context, data []byte) error {
	c.wrote = append(c.wrote[:0], data...)
	return nil
}
func (*tracerConn) Close() error { return nil }

func TestSIPTracerDumpsMessages(t *testing.T) {
	conn := &tracerConn{}
	tracer := NewSIPTracer(conn)
	var trace bytes.Buffer
	tracer.Writer = &trace

	data := []byte("OPTIONS sip:example.com SIP/2.0\r\nTID: trace-1\r\nCSeq: 1 OPTIONS\r\n\r\n")
	conn.read = data
	if err := tracer.WriteMessage(context.Background(), data); err != nil {
		t.Fatal(err)
	}
	if _, err := tracer.ReadMessage(context.Background()); err != nil {
		t.Fatal(err)
	}
	output := trace.String()
	if !strings.Contains(output, "WebSIP OUT") || !strings.Contains(output, "WebSIP IN") {
		t.Fatalf("trace directions missing: %q", output)
	}
	if !strings.Contains(output, "OPTIONS sip:example.com SIP/2.0") {
		t.Fatalf("parsed SIP message missing: %q", output)
	}
}

package websip

import (
	"context"
	"sync"
)

// MemoryConn is a small in-memory MessageConn useful for tests and embedding.
// It preserves the one-message-per-read/write semantics of WebSocket.
type MemoryConn struct {
	in, out chan []byte
	pair    *memoryPair
}

type memoryPair struct {
	closed chan struct{}
	once   sync.Once
}

func NewMemoryConnPair() (*MemoryConn, *MemoryConn) {
	p := &memoryPair{closed: make(chan struct{})}
	a := make(chan []byte, 32)
	b := make(chan []byte, 32)
	return &MemoryConn{in: a, out: b, pair: p}, &MemoryConn{in: b, out: a, pair: p}
}

func (c *MemoryConn) ReadMessage(ctx context.Context) ([]byte, error) {
	select {
	case data := <-c.in:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.pair.closed:
		return nil, ErrClosed
	}
}

func (c *MemoryConn) WriteMessage(ctx context.Context, data []byte) error {
	copyData := append([]byte(nil), data...)
	select {
	case c.out <- copyData:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.pair.closed:
		return ErrClosed
	}
}

func (c *MemoryConn) Close() error {
	c.pair.once.Do(func() { close(c.pair.closed) })
	return nil
}

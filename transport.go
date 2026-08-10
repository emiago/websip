package websip

import "context"

// Transport creates or returns a WebSIP message connection for a target
// endpoint. Implementations may pool connections; callers should not close a
// returned connection directly.
type Transport interface {
	Dial(context.Context, string) (MessageConn, error)
	Close() error
}

// TransportCloser is implemented by transports that own the lifetime of
// their connections. UA.Close calls it after stopping its endpoints.
type TransportCloser interface {
	Close() error
}

// TransportFunc adapts a function into a Transport.
type TransportFunc func(context.Context, string) (MessageConn, error)

func (f TransportFunc) Dial(ctx context.Context, target string) (MessageConn, error) {
	return f(ctx, target)
}

func (TransportFunc) Close() error { return nil }

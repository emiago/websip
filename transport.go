package websip

import "context"

// Dialer creates or returns a WebSIP message connection for a target. It is
// the WebSIP equivalent of net.Dialer: implementations may pool connections,
// and callers should not close a returned connection directly.
type Dialer interface {
	Dial(context.Context, string) (MessageConn, error)
	Close() error
}

// Transport is retained as a compatibility alias. New code should use Dialer.
type Transport = Dialer

// DialerCloser is implemented by dialers that own the lifetime of their
// connections. UA.Close calls it after stopping its endpoints.
type DialerCloser interface {
	Close() error
}

// TransportCloser is retained as a compatibility alias.
type TransportCloser = DialerCloser

// DialFunc adapts a function into a Dialer.
type DialFunc func(context.Context, string) (MessageConn, error)

func (f DialFunc) Dial(ctx context.Context, target string) (MessageConn, error) {
	return f(ctx, target)
}

func (DialFunc) Close() error { return nil }

// TransportFunc is retained as a compatibility alias.
type TransportFunc = DialFunc

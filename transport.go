package websip

import "context"

// Transport creates one WebSIP message connection for a target endpoint.
// Client owns the resulting connection and closes it with Client.Close.
type Transport interface {
	Dial(context.Context, string) (MessageConn, error)
}

// TransportFunc adapts a function into a Transport.
type TransportFunc func(context.Context, string) (MessageConn, error)

func (f TransportFunc) Dial(ctx context.Context, target string) (MessageConn, error) {
	return f(ctx, target)
}

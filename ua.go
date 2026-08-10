package websip

import (
	"context"
	"fmt"
	"net/http"
	"sync"

	"github.com/emiago/sipgo/sip"
)

// UA is the shared user-agent handle. It owns a transport and lazily creates
// one endpoint per destination. Client and Server are lightweight role
// handles built on top of the same UA, matching sipgo's shape.
type UA struct {
	*Endpoint

	mu          sync.RWMutex
	transport   Transport
	parser      *sip.Parser
	endpoints   map[string]*Endpoint
	owned       map[*Endpoint]bool
	routers     []requestRouter
	identity    sip.Uri
	registrar   sip.Uri
	provisional func(*sip.Response)
	onRequest   func(*sip.Request)
	requestEp   sync.Map // *sip.Request -> *Endpoint
	done        chan struct{}
	close       sync.Once
	closed      bool
}

type requestRouter interface {
	routeRequest(*sip.Request)
}

type uaConfig struct {
	parser    *sip.Parser
	transport Transport
	identity  sip.Uri
	registrar sip.Uri
	header    http.Header
}

// UAOption configures a UA. The same options are accepted by NewClient and
// NewServer for convenience when a handle is created after the UA.
type UAOption func(*uaConfig)

// RequestHandler receives an incoming request transaction on a Server handle.
// Responses are written through tx.Respond, which is already bound to the
// connection selected by the transport demultiplexer.
type RequestHandler func(*Transaction)

// ClientOption and ServerOption are aliases for UAOption, as the connection,
// parser, and identity belong to the shared UA rather than a role handle.
type ClientOption = UAOption
type ServerOption = UAOption

func WithParser(parser *sip.Parser) UAOption {
	return func(c *uaConfig) { c.parser = parser }
}

func WithTransport(transport Transport) UAOption {
	return func(c *uaConfig) { c.transport = transport }
}

func WithIdentity(identity sip.Uri) UAOption {
	return func(c *uaConfig) { c.identity = identity }
}

func WithRegistrar(registrar sip.Uri) UAOption {
	return func(c *uaConfig) { c.registrar = registrar }
}

func WithHTTPHeader(header http.Header) UAOption {
	return func(c *uaConfig) { c.header = header }
}

// ServerWithParser is kept for callers that previously configured the parser
// through a server-specific option.
func ServerWithParser(parser *sip.Parser) ServerOption { return WithParser(parser) }

// NewUA creates a UA backed by a transport. Pass nil to use the default pooled
// WebSocket transport. For an accepted connection, use NewUAWithConn.
// The source parameter also accepts MessageConn for compatibility with older
// callers; new code should use NewUA(transport, ...).
func NewUA(source interface{}, options ...UAOption) (*UA, error) {
	cfg := uaConfig{}
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	var transport Transport
	var conn MessageConn
	switch v := source.(type) {
	case nil:
	case Transport:
		transport = v
	case MessageConn:
		conn = v
	default:
		return nil, ErrInvalidMessage
	}
	if transport == nil {
		transport = cfg.transport
	}
	if conn == nil && transport == nil {
		transport = &WebSocketTransport{Header: cfg.header}
	}
	return newUA(conn, transport, cfg), nil
}

// NewUAWithConn wraps an already-established connection, normally accepted by
// an HTTP WebSocket handler. It is also useful for in-memory tests.
func NewUAWithConn(conn MessageConn, options ...UAOption) (*UA, error) {
	if conn == nil {
		return nil, ErrInvalidMessage
	}
	return NewUA(conn, options...)
}

// DialUA is deprecated. Connections are now created lazily by Client through
// the UA transport; use NewUA followed by NewClient instead.
func DialUA(ctx context.Context, target string, options ...UAOption) (*UA, error) {
	ua, err := NewUA(nil, options...)
	if err != nil {
		return nil, err
	}
	if target == "" {
		return nil, ErrInvalidMessage
	}
	if _, err = ua.endpointFor(ctx, target); err != nil {
		_ = ua.Close()
		return nil, err
	}
	return ua, nil
}

func newUA(conn MessageConn, transport Transport, cfg uaConfig) *UA {
	u := &UA{
		transport: transport,
		parser:    cfg.parser,
		endpoints: make(map[string]*Endpoint),
		owned:     make(map[*Endpoint]bool),
		identity:  cfg.identity,
		registrar: cfg.registrar,
		done:      make(chan struct{}),
	}
	if conn != nil {
		u.Endpoint = u.attachEndpoint("", conn, cfg.parser)
	}
	return u
}

func (u *UA) attachEndpoint(key string, conn MessageConn, parser *sip.Parser) *Endpoint {
	ep := newEndpoint(conn, parser)
	ep.OnRequest(func(req *sip.Request) { u.dispatch(ep, req) })
	if u.provisional != nil {
		ep.OnProvisional(u.provisional)
	}
	u.mu.Lock()
	u.endpoints[key] = ep
	u.owned[ep] = false
	if u.Endpoint == nil {
		u.Endpoint = ep
	}
	u.mu.Unlock()
	return ep
}

func (u *UA) addAcceptedConn(conn MessageConn) *Endpoint {
	if conn == nil {
		return nil
	}
	return u.attachEndpoint("accepted:"+newUUID(), conn, u.parser)
}

func (u *UA) endpointFor(ctx context.Context, target string) (*Endpoint, error) {
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		return nil, ErrClosed
	}
	if ep := u.endpoints[target]; ep != nil {
		u.mu.Unlock()
		return ep, nil
	}
	if u.transport == nil {
		// An accepted connection is destination-independent.
		ep := u.endpoints[""]
		u.mu.Unlock()
		if ep == nil {
			return nil, ErrClosed
		}
		return ep, nil
	}
	conn, err := u.transport.Dial(ctx, target)
	if err != nil {
		u.mu.Unlock()
		return nil, err
	}
	ep := newEndpoint(conn, u.parser)
	ep.OnRequest(func(req *sip.Request) { u.dispatch(ep, req) })
	if u.provisional != nil {
		ep.OnProvisional(u.provisional)
	}
	u.endpoints[target] = ep
	u.owned[ep] = true
	if u.Endpoint == nil {
		u.Endpoint = ep
	}
	u.mu.Unlock()
	return ep, nil
}

func (u *UA) dispatch(ep *Endpoint, req *sip.Request) {
	if req == nil {
		return
	}
	u.requestEp.Store(req, ep)
	u.mu.RLock()
	raw := u.onRequest
	routers := append([]requestRouter(nil), u.routers...)
	u.mu.RUnlock()
	for _, router := range routers {
		router.routeRequest(req)
	}
	if raw != nil {
		go raw(req)
	}
}

func (u *UA) endpointForRequest(req *sip.Request) *Endpoint {
	if req == nil {
		return nil
	}
	if value, ok := u.requestEp.Load(req); ok {
		return value.(*Endpoint)
	}
	u.mu.RLock()
	ep := u.Endpoint
	u.mu.RUnlock()
	return ep
}

func (u *UA) transactionFor(req *sip.Request) *Transaction {
	if req == nil {
		return nil
	}
	return &Transaction{endpoint: u.endpointForRequest(req), Request: req}
}

func (u *UA) endpointForMessage(msg sip.Message) *Endpoint {
	if req, ok := msg.(*sip.Request); ok {
		if ep := u.endpointForRequest(req); ep != nil {
			return ep
		}
		ep, _ := u.endpointFor(context.Background(), requestTarget(req))
		return ep
	}
	u.mu.RLock()
	ep := u.Endpoint
	u.mu.RUnlock()
	return ep
}

// State returns the first endpoint's state for compatibility. Clients use
// destination-specific registration state internally.
func (u *UA) State() ConnectionState {
	u.mu.RLock()
	ep := u.Endpoint
	u.mu.RUnlock()
	if ep == nil {
		return StateConnecting
	}
	return ep.State()
}

func (u *UA) OnProvisional(handler func(*sip.Response)) {
	u.mu.Lock()
	u.provisional = handler
	for _, ep := range u.endpoints {
		ep.OnProvisional(handler)
	}
	u.mu.Unlock()
}

// OnRequest registers a low-level callback on every current and future
// endpoint without replacing the UA's internal dialog/router dispatch.
func (u *UA) OnRequest(handler func(*sip.Request)) {
	u.mu.Lock()
	u.onRequest = handler
	u.mu.Unlock()
}

func (u *UA) Do(ctx context.Context, req *sip.Request) (*sip.Response, error) {
	if req == nil {
		return nil, ErrInvalidMessage
	}
	ep, err := u.endpointFor(ctx, requestTarget(req))
	if err != nil {
		return nil, err
	}
	return ep.Do(ctx, req)
}

func (u *UA) Write(msg sip.Message) error {
	ep := u.endpointForMessage(msg)
	if ep == nil {
		return ErrClosed
	}
	return ep.Write(msg)
}

// Close stops all endpoints and closes the transport pool.
func (u *UA) Close() error {
	var first error
	u.close.Do(func() {
		close(u.done)
		u.mu.Lock()
		u.closed = true
		endpoints := make([]*Endpoint, 0, len(u.endpoints))
		for _, ep := range u.endpoints {
			endpoints = append(endpoints, ep)
		}
		transport := u.transport
		u.mu.Unlock()
		_, pooled := transport.(interface{ pooledTransport() })
		u.mu.RLock()
		owned := make(map[*Endpoint]bool, len(u.owned))
		for ep, value := range u.owned {
			owned[ep] = value
		}
		u.mu.RUnlock()
		for _, ep := range endpoints {
			var err error
			if pooled && owned[ep] {
				ep.fail(ErrClosed)
			} else {
				err = ep.Close()
			}
			if err != nil && first == nil {
				first = err
			}
		}
		if closer, ok := transport.(TransportCloser); ok {
			if err := closer.Close(); err != nil && first == nil {
				first = err
			}
		}
	})
	return first
}

func (u *UA) apply(options ...UAOption) {
	if len(options) == 0 {
		return
	}
	u.mu.RLock()
	cfg := uaConfig{identity: u.identity, registrar: u.registrar}
	u.mu.RUnlock()
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	u.mu.Lock()
	u.identity, u.registrar = cfg.identity, cfg.registrar
	u.mu.Unlock()
}

func (u *UA) addRouter(router requestRouter) {
	u.mu.Lock()
	u.routers = append(u.routers, router)
	u.mu.Unlock()
}

func (u *UA) Identity() sip.Uri {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.identity
}

func (u *UA) Registrar() sip.Uri {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.registrar
}

func (u *UA) requireIdentity() error {
	if u.Identity().Host == "" {
		return fmt.Errorf("%w: client identity is required", ErrInvalidMessage)
	}
	return nil
}

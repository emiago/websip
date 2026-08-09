package websip

import (
	"context"
	"fmt"
	"net/http"
	"sync"

	"github.com/emiago/sipgo/sip"
)

// UA is the shared user-agent handle for one WebSIP connection. Client and
// Server are lightweight role handles built on top of the same UA, matching
// sipgo's UserAgent -> Client/Server structure.
type UA struct {
	*Endpoint

	mu        sync.RWMutex
	routers   []requestRouter
	identity  sip.Uri
	registrar sip.Uri
	bearer    string
}

type requestRouter interface {
	routeRequest(*sip.Request)
}

type uaConfig struct {
	parser      *sip.Parser
	transport   Transport
	identity    sip.Uri
	registrar   sip.Uri
	bearerToken string
	header      http.Header
}

// UAOption configures a UA. The same options are accepted by NewClient and
// NewServer for convenience when a handle is created after the UA.
type UAOption func(*uaConfig)

// RequestHandler receives an incoming request on a Server handle. WebSIP
// does not expose an RFC 3261 transaction object; responses are correlated by
// TID and can be written with Server.Respond or UA.Write.
type RequestHandler func(*sip.Request)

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

func WithBearerToken(token string) UAOption {
	return func(c *uaConfig) { c.bearerToken = token }
}

func WithHTTPHeader(header http.Header) UAOption {
	return func(c *uaConfig) { c.header = header }
}

// ServerWithParser is kept for callers that previously configured the parser
// through a server-specific option.
func ServerWithParser(parser *sip.Parser) ServerOption { return WithParser(parser) }

// NewUA wraps an already-established message connection. A WebSocket server
// normally calls this after AcceptWebSocket; a client can use DialUA when it
// wants the default WebSocket transport.
func NewUA(conn MessageConn, options ...UAOption) (*UA, error) {
	if conn == nil {
		return nil, ErrInvalidMessage
	}
	cfg := uaConfig{}
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	return newUA(conn, cfg), nil
}

// DialUA creates the WebSIP connection through the configured Transport and
// returns the shared UA. The default transport supports ws:// and wss://.
func DialUA(ctx context.Context, target string, options ...UAOption) (*UA, error) {
	if target == "" {
		return nil, ErrInvalidMessage
	}
	cfg := uaConfig{}
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	if cfg.transport == nil {
		cfg.transport = &WebSocketTransport{Header: cfg.header}
	}
	conn, err := cfg.transport.Dial(ctx, target)
	if err != nil {
		return nil, err
	}
	return newUA(conn, cfg), nil
}

func newUA(conn MessageConn, cfg uaConfig) *UA {
	u := &UA{
		Endpoint:  newEndpoint(conn, cfg.parser),
		identity:  cfg.identity,
		registrar: cfg.registrar,
		bearer:    cfg.bearerToken,
	}
	u.Endpoint.OnRequest(u.dispatch)
	return u
}

func (u *UA) apply(options ...UAOption) {
	if len(options) == 0 {
		return
	}
	u.mu.RLock()
	cfg := uaConfig{identity: u.identity, registrar: u.registrar, bearerToken: u.bearer}
	u.mu.RUnlock()
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}
	u.mu.Lock()
	u.identity, u.registrar, u.bearer = cfg.identity, cfg.registrar, cfg.bearerToken
	u.mu.Unlock()
}

func (u *UA) addRouter(router requestRouter) {
	u.mu.Lock()
	u.routers = append(u.routers, router)
	u.mu.Unlock()
}

func (u *UA) dispatch(req *sip.Request) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	for _, router := range u.routers {
		router.routeRequest(req)
	}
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

func (u *UA) BearerToken() string {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.bearer
}

func (u *UA) requireIdentity() error {
	if u.Identity().Host == "" {
		return fmt.Errorf("%w: client identity is required", ErrInvalidMessage)
	}
	return nil
}

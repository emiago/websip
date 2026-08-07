package websip

import (
	"context"
	"fmt"
	"net/http"
	"sync"

	"github.com/emiago/sipgo/sip"
)

type ClientOption func(*clientConfig)

type clientConfig struct {
	parser      *sip.Parser
	transport   Transport
	identity    sip.Uri
	registrar   sip.Uri
	bearerToken string
	header      http.Header
}

func WithParser(parser *sip.Parser) ClientOption {
	return func(c *clientConfig) { c.parser = parser }
}

func WithTransport(transport Transport) ClientOption {
	return func(c *clientConfig) { c.transport = transport }
}

func WithIdentity(identity sip.Uri) ClientOption {
	return func(c *clientConfig) { c.identity = identity }
}

func WithRegistrar(registrar sip.Uri) ClientOption {
	return func(c *clientConfig) { c.registrar = registrar }
}

func WithBearerToken(token string) ClientOption {
	return func(c *clientConfig) { c.bearerToken = token }
}

func WithHTTPHeader(header http.Header) ClientOption {
	return func(c *clientConfig) { c.header = header }
}

// RequestOption customizes a request built by Client.Register or Client.Invite.
type RequestOption func(*sip.Request)

func WithHeader(header sip.Header) RequestOption {
	return func(req *sip.Request) {
		if header != nil {
			req.AppendHeader(header)
		}
	}
}

func WithBody(contentType string, body []byte) RequestOption {
	return func(req *sip.Request) {
		if contentType != "" && headerValue(req, "Content-Type") == "" {
			req.AppendHeader(sip.NewHeader("Content-Type", contentType))
		}
		req.SetBody(body)
	}
}

// Client is a WebSIP user-agent endpoint. NewClient creates its transport
// connection; NewClientWithConn is available for accepted connections and
// tests.
type Client struct {
	*Endpoint
	mu         sync.Mutex
	dialogs    map[string]*ClientDialog
	onInvite   func(*ClientDialog)
	onRequest  func(*sip.Request)
	registerMu sync.Mutex
	identity   sip.Uri
	registrar  sip.Uri
	bearer     string
}

// OnInvite receives an incoming INVITE on a READY client connection.
func (c *Client) OnInvite(handler func(*ClientDialog)) {
	c.mu.Lock()
	c.onInvite = handler
	c.mu.Unlock()
}

// OnRequest receives requests that are not consumed by a dialog-specific
// handler. The internal dispatcher remains installed.
func (c *Client) OnRequest(handler func(*sip.Request)) {
	c.mu.Lock()
	c.onRequest = handler
	c.mu.Unlock()
}

// Do sends one client request and waits for its final response. Before the
// connection is READY, only REGISTER is permitted.
func (c *Client) Do(ctx context.Context, req *sip.Request) (*sip.Response, error) {
	if req == nil {
		return nil, ErrInvalidMessage
	}
	if req.Method != sip.REGISTER && c.State() != StateReady {
		return nil, ErrNotRegistered
	}
	return c.Endpoint.Do(ctx, req)
}

func NewClient(ctx context.Context, target string, options ...ClientOption) (*Client, error) {
	cfg := clientConfig{}
	for _, option := range options {
		option(&cfg)
	}
	if target == "" {
		return nil, ErrInvalidMessage
	}
	if cfg.transport == nil {
		cfg.transport = &WebSocketTransport{HTTPClient: nil, Header: cfg.header}
	}
	conn, err := cfg.transport.Dial(ctx, target)
	if err != nil {
		return nil, err
	}
	return newClient(conn, cfg), nil
}

// NewClientWithConn wraps an already-created connection. Servers accepting a
// WebSocket and tests commonly use this constructor.
func NewClientWithConn(conn MessageConn, options ...ClientOption) *Client {
	cfg := clientConfig{}
	for _, option := range options {
		option(&cfg)
	}
	return newClient(conn, cfg)
}

func newClient(conn MessageConn, cfg clientConfig) *Client {
	c := &Client{
		Endpoint:  newEndpoint(conn, cfg.parser),
		dialogs:   make(map[string]*ClientDialog),
		identity:  cfg.identity,
		registrar: cfg.registrar,
		bearer:    cfg.bearerToken,
	}
	c.Endpoint.OnRequest(c.routeRequest)
	return c
}

// Register sends the one connection-scoped REGISTER request. A successful
// final response transitions the connection to READY.
func (c *Client) Register(ctx context.Context, options ...RequestOption) (*sip.Response, error) {
	if !c.registerMu.TryLock() {
		return nil, ErrCommandInProgress
	}
	defer c.registerMu.Unlock()
	if c.identity.Host == "" {
		return nil, fmt.Errorf("%w: client identity is required", ErrInvalidMessage)
	}
	recipient := c.registrar
	if recipient.Host == "" {
		recipient = c.identity
		recipient.User = ""
	}
	req := c.buildRequest(sip.REGISTER, recipient, options...)
	c.setState(StateRegistering)
	res, err := c.Endpoint.Do(ctx, req)
	if err != nil {
		c.setState(StateConnecting)
		return nil, err
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		c.setState(StateReady)
	} else {
		c.setState(StateConnecting)
	}
	return res, nil
}

// Invite builds and sends an INVITE to to, returning a dialog after a
// successful final response.
func (c *Client) Invite(ctx context.Context, to sip.Uri, options ...RequestOption) (*ClientDialog, *sip.Response, error) {
	if to.Host == "" {
		return nil, nil, ErrInvalidMessage
	}
	if c.identity.Host == "" {
		return nil, nil, fmt.Errorf("%w: client identity is required", ErrInvalidMessage)
	}
	req := c.buildRequest(sip.INVITE, to, options...)
	callID := ensureRequestIdentity(req, "", 1)
	c.mu.Lock()
	if _, exists := c.dialogs[callID]; exists {
		c.mu.Unlock()
		return nil, nil, ErrDialogExists
	}
	d := &ClientDialog{Dialog: newDialog(c.Endpoint, callID, DialogOutgoingPending), invite: req}
	d.recipient = req.Recipient
	c.dialogs[callID] = d
	c.mu.Unlock()
	res, err := c.Do(ctx, req)
	if err != nil {
		c.removeDialog(callID)
		return nil, nil, err
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		d.setState(DialogEstablished)
	} else {
		d.setState(DialogTerminated)
		c.removeDialog(callID)
	}
	return d, res, nil
}

func (c *Client) buildRequest(method sip.RequestMethod, recipient sip.Uri, options ...RequestOption) *sip.Request {
	req := sip.NewRequest(method, recipient)
	for _, option := range options {
		if option != nil {
			option(req)
		}
	}
	if headerValue(req, "From") == "" {
		req.AppendHeader(sip.NewHeader("From", sipAddress(c.identity)))
	}
	if headerValue(req, "To") == "" {
		to := recipient
		req.AppendHeader(sip.NewHeader("To", sipAddress(to)))
	}
	if c.bearer != "" && headerValue(req, "Authorization") == "" {
		req.AppendHeader(sip.NewHeader("Authorization", "Bearer "+c.bearer))
	}
	if req.CSeq() == nil {
		req.AppendHeader(&sip.CSeqHeader{SeqNo: 1, MethodName: method})
	}
	ensureTID(req)
	return req
}

func sipAddress(uri sip.Uri) string {
	if uri.Scheme == "" {
		uri.Scheme = "sip"
	}
	return "<" + uri.String() + ">"
}

func (c *Client) Dialog(callID string) (*ClientDialog, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := c.dialogs[callID]
	if d == nil {
		return nil, ErrDialogNotFound
	}
	return d, nil
}

func (c *Client) removeDialog(callID string) {
	c.mu.Lock()
	delete(c.dialogs, callID)
	c.mu.Unlock()
}

func (c *Client) routeRequest(req *sip.Request) {
	if req.CallID() == nil {
		return
	}
	c.mu.Lock()
	d := c.dialogs[req.CallID().Value()]
	h := c.onInvite
	c.mu.Unlock()
	if req.Method == sip.INVITE && d == nil {
		c.mu.Lock()
		if existing := c.dialogs[req.CallID().Value()]; existing != nil {
			d = existing
		} else {
			d = &ClientDialog{Dialog: newDialog(c.Endpoint, req.CallID().Value(), DialogIncomingPending), invite: req}
			d.recipient = req.Recipient
			c.dialogs[req.CallID().Value()] = d
		}
		h = c.onInvite
		c.mu.Unlock()
		if h != nil {
			go h(d)
			return
		}
	}
	if d != nil {
		d.dispatch(req)
	}
	c.mu.Lock()
	requestHandler := c.onRequest
	c.mu.Unlock()
	if requestHandler != nil {
		go requestHandler(req)
	}
}

func ensureRequestIdentity(req *sip.Request, callID string, seq uint32) string {
	if req.CallID() != nil {
		callID = req.CallID().Value()
	} else {
		if callID == "" {
			callID = newCallID()
		}
		callIDHeader := sip.CallIDHeader(callID)
		req.AppendHeader(&callIDHeader)
	}
	if req.CSeq() == nil {
		if seq == 0 {
			seq = 1
		}
		req.AppendHeader(&sip.CSeqHeader{SeqNo: seq, MethodName: req.Method})
	}
	ensureTID(req)
	return callID
}

func newTID() string {
	return newUUID()
}

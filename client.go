package websip

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/emiago/sipgo/sip"
)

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

// WithSDP adds an SDP offer body to a request. Client.Invite applies this
// automatically for its offer argument; the option is useful for UPDATE or
// other application-specific requests carrying SDP.
func WithSDP(offer []byte) RequestOption {
	return WithBody("application/sdp", offer)
}

// WithBearerToken adds an OAuth bearer credential to this request only. The
// token is deliberately not stored on UA or Client state.
func WithBearerToken(token string) RequestOption {
	return func(req *sip.Request) {
		if token != "" && headerValue(req, "Authorization") == "" {
			req.AppendHeader(sip.NewHeader("Authorization", "Bearer "+token))
		}
	}
}

// Client is the outgoing/UAC role handle for a shared UA. It follows sipgo's
// UserAgent -> Client shape; it creates dialogs and sends requests but does
// not route incoming requests. Attach a Server handle to the same UA when the
// user agent must accept dialogs as well. Use DialClient for the convenience
// path that also creates the WebSocket connection.
type Client struct {
	*UA
	mu         sync.Mutex
	dialogs    map[string]*Dialog
	ready      map[string]bool
	registerMu sync.Mutex
}

// Do sends one request and waits for its final response. Provisional 1xx
// responses such as 100 Trying and 180 Ringing are consumed while the request
// remains pending; register OnProvisional when the application needs to see
// them. Before the connection is READY, only REGISTER is permitted.
func (c *Client) Do(ctx context.Context, req *sip.Request, options ...RequestOption) (*sip.Response, error) {
	if req == nil {
		return nil, ErrInvalidMessage
	}
	for _, option := range options {
		if option != nil {
			option(req)
		}
	}
	target := requestTarget(req)
	if target == "" {
		return nil, ErrInvalidMessage
	}
	if req.Method != sip.REGISTER && !c.isReady(target) {
		return nil, ErrNotRegistered
	}
	ep, err := c.endpointFor(ctx, target)
	if err != nil {
		return nil, err
	}
	return ep.Do(ctx, req)
}

// WriteRequest sends a request that has no response transaction, such as
// ACK. Requests are still given a TID and validated by the UA endpoint.
func (c *Client) WriteRequest(req *sip.Request, options ...RequestOption) error {
	if req == nil {
		return ErrInvalidMessage
	}
	for _, option := range options {
		if option != nil {
			option(req)
		}
	}
	target := requestTarget(req)
	if target == "" {
		return ErrInvalidMessage
	}
	if req.Method != sip.REGISTER && !c.isReady(target) {
		return ErrNotRegistered
	}
	ep, err := c.endpointFor(context.Background(), target)
	if err != nil {
		return err
	}
	return ep.Write(req)
}

// NewClient creates a client role handle for an existing UA.
func NewClient(ua *UA, options ...ClientOption) (*Client, error) {
	if ua == nil {
		return nil, ErrInvalidMessage
	}
	ua.apply(options...)
	return newClient(ua), nil
}

// DialClient creates a UA and client role in one call. NewClient is the
// sipgo-shaped constructor when the UA is already available.
func DialClient(ctx context.Context, target string, options ...ClientOption) (*Client, error) {
	ua, err := NewUA(nil, options...)
	if err != nil {
		return nil, err
	}
	c, err := NewClient(ua)
	if err != nil {
		return nil, err
	}
	// target is retained for source compatibility. The client now dials when a
	// request identifies its destination, allowing one UA to reach many hosts.
	_ = ctx
	_ = target
	return c, nil
}

// NewClientWithConn wraps an already-created connection. It is convenient for
// accepted WebSockets and tests.
func NewClientWithConn(conn MessageConn, options ...ClientOption) *Client {
	ua, err := newUAWithConn(conn, options...)
	if err != nil {
		return nil
	}
	c, _ := NewClient(ua)
	return c
}

// newClientWithConn is retained for package-local source compatibility.
func newClientWithConn(conn MessageConn, options ...ClientOption) *Client {
	return NewClientWithConn(conn, options...)
}

func newClient(ua *UA) *Client {
	c := &Client{
		UA:      ua,
		dialogs: make(map[string]*Dialog),
		ready:   make(map[string]bool),
	}
	return c
}

// Register sends a REGISTER on the destination host. Each host has an
// independent pooled connection and registration state.
func (c *Client) Register(ctx context.Context, options ...RequestOption) (*sip.Response, error) {
	if !c.registerMu.TryLock() {
		return nil, ErrCommandInProgress
	}
	defer c.registerMu.Unlock()
	if err := c.requireIdentity(); err != nil {
		return nil, err
	}
	recipient := c.Registrar()
	if recipient.Host == "" {
		recipient = c.Identity()
		recipient.User = ""
	}
	req := c.buildRequest(sip.REGISTER, recipient, options...)
	target := requestTarget(req)
	ep, err := c.endpointFor(ctx, target)
	if err != nil {
		return nil, err
	}
	ep.setState(StateRegistering)
	res, err := ep.Do(ctx, req)
	if err != nil {
		ep.setState(StateConnecting)
		return nil, err
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		ep.setState(StateReady)
		c.mu.Lock()
		c.ready[target] = true
		c.mu.Unlock()
	} else {
		ep.setState(StateConnecting)
		c.mu.Lock()
		c.ready[target] = false
		c.mu.Unlock()
	}
	return res, nil
}

// Invite builds and sends an INVITE carrying an SDP offer, returning a dialog
// after a successful final response. Additional options can add authorization
// or headers and are applied after the default SDP body.
func (c *Client) Invite(ctx context.Context, to sip.Uri, offer []byte, options ...RequestOption) (*Dialog, *sip.Response, error) {
	if to.Host == "" {
		return nil, nil, ErrInvalidMessage
	}
	if len(offer) == 0 {
		return nil, nil, fmt.Errorf("%w: INVITE requires an SDP offer", ErrInvalidMessage)
	}
	if err := c.requireIdentity(); err != nil {
		return nil, nil, err
	}
	req := c.buildRequest(sip.INVITE, to, append([]RequestOption{WithSDP(offer)}, options...)...)
	target := requestTarget(req)
	ep, err := c.endpointFor(ctx, target)
	if err != nil {
		return nil, nil, err
	}
	callID := ensureRequestIdentity(req, "", 1)
	c.mu.Lock()
	if _, exists := c.dialogs[callID]; exists {
		c.mu.Unlock()
		return nil, nil, ErrDialogExists
	}
	d := newDialog(ep, callID, DialogOutgoingPending)
	d.setInvite(req)
	d.onEnd = func() { c.removeDialog(callID) }
	c.dialogs[callID] = d
	c.mu.Unlock()
	res, err := c.Do(ctx, req)
	if err != nil {
		c.removeDialog(callID)
		return nil, nil, err
	}
	d.InviteResponse = res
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
	identity := c.Identity()
	if headerValue(req, "From") == "" {
		req.AppendHeader(sip.NewHeader("From", sipAddress(identity)))
	}
	if headerValue(req, "To") == "" {
		req.AppendHeader(sip.NewHeader("To", sipAddress(recipient)))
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

func (c *Client) Dialog(callID string) (*Dialog, error) {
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

func newTID() string { return newUUID() }

func requestTarget(req *sip.Request) string {
	if req == nil {
		return ""
	}
	target := req.Recipient.Host
	if req.Recipient.Port != 0 {
		target += ":" + strconv.Itoa(req.Recipient.Port)
	}
	return target
}

func (c *Client) isReady(target string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ready[target]
}

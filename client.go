package websip

import (
	"context"
	"sync"

	"github.com/emiago/sipgo/sip"
)

type ClientOption func(*clientConfig)

type clientConfig struct{ parser *sip.Parser }

func WithParser(parser *sip.Parser) ClientOption {
	return func(c *clientConfig) { c.parser = parser }
}

// Client is a WebSIP user-agent endpoint. The underlying connection is
// already established; Register performs the connection-level discovery step.
type Client struct {
	*Endpoint
	mu         sync.Mutex
	dialogs    map[string]*ClientDialog
	onInvite   func(*ClientDialog)
	onRequest  func(*sip.Request)
	registerMu sync.Mutex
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

func NewClient(conn MessageConn, options ...ClientOption) *Client {
	cfg := clientConfig{}
	for _, option := range options {
		option(&cfg)
	}
	c := &Client{Endpoint: newEndpoint(conn, cfg.parser), dialogs: make(map[string]*ClientDialog)}
	c.Endpoint.OnRequest(c.routeRequest)
	return c
}

// Register sends the one connection-scoped REGISTER request. A successful
// final response transitions the connection to READY.
func (c *Client) Register(ctx context.Context, req *sip.Request) (*sip.Response, error) {
	if req == nil || req.Method != sip.REGISTER {
		return nil, ErrInvalidMessage
	}
	if !c.registerMu.TryLock() {
		return nil, ErrCommandInProgress
	}
	defer c.registerMu.Unlock()
	if req.CSeq() == nil {
		req.AppendHeader(&sip.CSeqHeader{SeqNo: 1, MethodName: req.Method})
	}
	ensureTID(req)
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

// Invite creates and returns a new client-side dialog after a successful
// INVITE response. Different Call-IDs always represent different dialogs.
func (c *Client) Invite(ctx context.Context, req *sip.Request) (*ClientDialog, *sip.Response, error) {
	if req == nil || req.Method != sip.INVITE {
		return nil, nil, ErrInvalidMessage
	}
	callID := ensureRequestIdentity(req, "", 1)
	c.mu.Lock()
	if _, exists := c.dialogs[callID]; exists {
		c.mu.Unlock()
		return nil, nil, ErrDialogExists
	}
	d := &ClientDialog{Dialog: newDialog(c.Endpoint, callID, DialogOutgoingPending), invite: req}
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

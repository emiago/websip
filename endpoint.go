package websip

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/emiago/sipgo/sip"
)

var (
	ErrClosed            = errors.New("websip: connection closed")
	ErrNotRegistered     = errors.New("websip: connection is not registered")
	ErrDialogExists      = errors.New("websip: dialog already exists")
	ErrDialogNotFound    = errors.New("websip: dialog not found")
	ErrInvalidMessage    = errors.New("websip: invalid message")
	ErrUnsupportedMethod = errors.New("websip: unsupported method")
	ErrCommandInProgress = errors.New("websip: command already in progress")
)

// MessageConn is one established message-oriented connection supplied by a
// Dialer. ReadMessage and WriteMessage each operate on one complete
// WebSocket-style message.
type MessageConn interface {
	ReadMessage(context.Context) ([]byte, error)
	WriteMessage(context.Context, []byte) error
	Close() error
}

// ConnectionState describes the connection-level registration lifecycle.
type ConnectionState uint8

const (
	StateConnecting ConnectionState = iota
	StateRegistering
	StateReady
	StateClosing
	StateClosed
)

func (s ConnectionState) String() string {
	switch s {
	case StateConnecting:
		return "connecting"
	case StateRegistering:
		return "registering"
	case StateReady:
		return "ready"
	case StateClosing:
		return "closing"
	case StateClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// Endpoint is the SIP protocol endpoint over one MessageConn. It owns parsing,
// request dispatch, and the small WebSIP transaction mux; it is not a network
// dialer or an RFC 3261 transaction layer.
type Endpoint struct {
	conn   MessageConn
	parser *sip.Parser

	writeMu sync.Mutex
	mu      sync.Mutex
	state   ConnectionState
	tx      *transactionLayer
	done    chan struct{}
	onReq   func(*sip.Request)
	onProv  func(*sip.Response)
	close   sync.Once
}

func newEndpoint(conn MessageConn, parser *sip.Parser) *Endpoint {
	if parser == nil {
		parser = sip.NewParser()
	}
	e := &Endpoint{
		conn:   conn,
		parser: parser,
		state:  StateConnecting,
		tx:     newTransactionLayer(),
		done:   make(chan struct{}),
	}
	go e.readLoop()
	return e
}

// NewEndpoint creates the low-level request/response dispatcher. It is useful
// for stateless forwarding code that wants to preserve Call-ID without
// creating dialog objects.
func NewEndpoint(conn MessageConn, parser *sip.Parser) *Endpoint {
	return newEndpoint(conn, parser)
}

// State returns the current connection state.
func (e *Endpoint) State() ConnectionState {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state
}

func (e *Endpoint) setState(state ConnectionState) {
	e.mu.Lock()
	e.state = state
	e.mu.Unlock()
}

// OnRequest registers the low-level request callback. The callback is invoked
// for every incoming request, including REGISTER and INVITE.
func (e *Endpoint) OnRequest(handler func(*sip.Request)) {
	e.mu.Lock()
	e.onReq = handler
	e.mu.Unlock()
}

// OnProvisional registers an optional callback for 1xx responses. Do still
// waits for the final response.
func (e *Endpoint) OnProvisional(handler func(*sip.Response)) {
	e.mu.Lock()
	e.onProv = handler
	e.mu.Unlock()
}

// Do sends one request and waits for its final response. Provisional 1xx
// responses do not complete the request and are optionally delivered through
// OnProvisional. Matching uses the request's opaque TID; Call-ID is used
// separately for dialog routing.
func (e *Endpoint) Do(ctx context.Context, req *sip.Request) (*sip.Response, error) {
	ensureTID(req)
	if err := validateRequest(req); err != nil {
		return nil, err
	}
	t, err := e.tx.start(req)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	if e.state == StateClosed || e.state == StateClosing {
		e.mu.Unlock()
		e.tx.cancel(t.tid)
		return nil, ErrClosed
	}
	e.mu.Unlock()

	if err := e.writeContext(ctx, req); err != nil {
		e.tx.cancel(t.tid)
		return nil, err
	}

	select {
	case result := <-t.final:
		return result.response, result.err
	case <-ctx.Done():
		e.tx.cancel(t.tid)
		return nil, ctx.Err()
	case <-e.done:
		return nil, ErrClosed
	}
}

// Write sends a request or response without installing a pending response.
// It is used for ACK-like messages and server responses.
func (e *Endpoint) Write(msg sip.Message) error {
	return e.WriteContext(context.Background(), msg)
}

// WriteContext sends a message without installing a response waiter. The
// context is useful for one-way requests such as ACK when the caller needs a
// bounded write.
func (e *Endpoint) WriteContext(ctx context.Context, msg sip.Message) error {
	if msg == nil {
		return ErrInvalidMessage
	}
	if req, ok := msg.(*sip.Request); ok {
		ensureTID(req)
		if err := validateRequest(req); err != nil {
			return err
		}
	}
	return e.writeContext(ctx, msg)
}

func (e *Endpoint) writeContext(ctx context.Context, msg sip.Message) error {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	if e.State() == StateClosed {
		return ErrClosed
	}
	return e.conn.WriteMessage(ctx, []byte(msg.String()))
}

func (e *Endpoint) readLoop() {
	for {
		data, err := e.conn.ReadMessage(context.Background())
		if err != nil {
			e.fail(err)
			return
		}
		msg, err := e.parser.ParseSIP(data)
		if err != nil {
			e.fail(fmt.Errorf("%w: %v", ErrInvalidMessage, err))
			return
		}
		switch m := msg.(type) {
		case *sip.Response:
			e.handleResponse(m)
		case *sip.Request:
			e.mu.Lock()
			handler := e.onReq
			e.mu.Unlock()
			if handler != nil {
				go handler(m)
			}
		}
	}
}

func (e *Endpoint) handleResponse(res *sip.Response) {
	if _, err := responseTID(res); err != nil {
		return
	}
	if res.IsProvisional() {
		if _, err := e.tx.provisional(res); err != nil {
			return
		}
		e.mu.Lock()
		handler := e.onProv
		e.mu.Unlock()
		if handler != nil {
			go handler(res)
		}
		return
	}
	t, result := e.tx.complete(res)
	if t != nil {
		t.final <- result
	}
}

func (e *Endpoint) fail(err error) {
	e.close.Do(func() {
		e.setState(StateClosed)
		close(e.done)
		e.tx.fail(err)
	})
}

// Close terminates the underlying connection and all outstanding requests.
func (e *Endpoint) Close() error {
	e.setState(StateClosing)
	e.fail(ErrClosed)
	return e.conn.Close()
}

func validateRequest(req *sip.Request) error {
	if req == nil || req.CSeq() == nil {
		return ErrInvalidMessage
	}
	if !supportedMethod(req.Method) {
		return fmt.Errorf("%w: %s", ErrUnsupportedMethod, req.Method)
	}
	if req.CSeq().MethodName != req.Method {
		return fmt.Errorf("%w: CSeq method %q does not match %q", ErrInvalidMessage, req.CSeq().MethodName, req.Method)
	}
	tid := headerValue(req, "TID")
	if tid == "" {
		return fmt.Errorf("%w: TID header is required", ErrInvalidMessage)
	}
	return nil
}

// supportedMethod is the deliberately small WebSIP v1 method profile. SIP
// parsers may understand more methods, but WebSIP does not route or originate
// them.
func supportedMethod(method sip.RequestMethod) bool {
	switch method {
	case sip.REGISTER, sip.INVITE, sip.ACK, sip.CANCEL, sip.BYE,
		sip.UPDATE, sip.INFO, sip.OPTIONS:
		return true
	default:
		return false
	}
}

func responseTID(res *sip.Response) (string, error) {
	if res == nil || res.CSeq() == nil {
		return "", ErrInvalidMessage
	}
	tid := headerValue(res, "TID")
	if tid == "" {
		return "", fmt.Errorf("%w: TID header is required", ErrInvalidMessage)
	}
	return tid, nil
}

func headerValue(msg sip.Message, name string) string {
	for _, h := range msg.GetHeaders(name) {
		if h != nil && h.Value() != "" {
			return h.Value()
		}
	}
	return ""
}

func ensureTID(req *sip.Request) string {
	if req == nil {
		return ""
	}
	if tid := headerValue(req, "TID"); tid != "" {
		return tid
	}
	tid := newTID()
	req.AppendHeader(sip.NewHeader("TID", tid))
	return tid
}

func copyTID(req *sip.Request, res *sip.Response) {
	if req == nil || res == nil || headerValue(res, "TID") != "" {
		return
	}
	if tid := headerValue(req, "TID"); tid != "" {
		res.AppendHeader(sip.NewHeader("TID", tid))
	}
}

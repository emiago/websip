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
	ErrCommandInProgress = errors.New("websip: command already in progress")
)

// MessageConn is the only transport dependency of WebSIP. ReadMessage and
// WriteMessage each operate on one complete WebSocket-style message.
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

type responseKey struct {
	tid string
}

type responseResult struct {
	response *sip.Response
	err      error
}

type pendingResponse struct {
	final chan responseResult
}

// Endpoint contains the request/response dispatcher shared by Client and
// Server. It is intentionally not a SIP transaction layer.
type Endpoint struct {
	conn   MessageConn
	parser *sip.Parser

	writeMu sync.Mutex
	mu      sync.Mutex
	state   ConnectionState
	pending map[responseKey]*pendingResponse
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
		conn:    conn,
		parser:  parser,
		state:   StateConnecting,
		pending: make(map[responseKey]*pendingResponse),
		done:    make(chan struct{}),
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

// Do sends one request and waits for its final response. Matching uses the
// request's opaque TID; Call-ID is used separately for dialog routing.
func (e *Endpoint) Do(ctx context.Context, req *sip.Request) (*sip.Response, error) {
	ensureTID(req)
	key, err := requestKey(req)
	if err != nil {
		return nil, err
	}

	p := &pendingResponse{final: make(chan responseResult, 1)}
	e.mu.Lock()
	if e.state == StateClosed || e.state == StateClosing {
		e.mu.Unlock()
		return nil, ErrClosed
	}
	if _, exists := e.pending[key]; exists {
		e.mu.Unlock()
		return nil, ErrCommandInProgress
	}
	e.pending[key] = p
	e.mu.Unlock()

	if err := e.write(req); err != nil {
		e.removePending(key)
		return nil, err
	}

	select {
	case result := <-p.final:
		return result.response, result.err
	case <-ctx.Done():
		e.removePending(key)
		return nil, ctx.Err()
	case <-e.done:
		return nil, ErrClosed
	}
}

// Write sends a request or response without installing a pending response.
// It is used for ACK-like messages and server responses.
func (e *Endpoint) Write(msg sip.Message) error {
	if msg == nil {
		return ErrInvalidMessage
	}
	return e.write(msg)
}

func (e *Endpoint) write(msg sip.Message) error {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	if e.State() == StateClosed {
		return ErrClosed
	}
	return e.conn.WriteMessage(context.Background(), []byte(msg.String()))
}

func (e *Endpoint) removePending(key responseKey) {
	e.mu.Lock()
	delete(e.pending, key)
	e.mu.Unlock()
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
	key, err := responseKeyOf(res)
	if err != nil {
		return
	}
	if res.IsProvisional() {
		e.mu.Lock()
		handler := e.onProv
		e.mu.Unlock()
		if handler != nil {
			handler(res)
		}
		return
	}

	e.mu.Lock()
	p := e.pending[key]
	if p != nil {
		delete(e.pending, key)
	}
	e.mu.Unlock()
	if p != nil {
		p.final <- responseResult{response: res}
	}
}

func (e *Endpoint) fail(err error) {
	e.close.Do(func() {
		e.mu.Lock()
		e.state = StateClosed
		pending := e.pending
		e.pending = make(map[responseKey]*pendingResponse)
		e.mu.Unlock()
		close(e.done)
		for _, p := range pending {
			p.final <- responseResult{err: fmt.Errorf("%w: %v", ErrClosed, err)}
		}
	})
}

// Close terminates the underlying connection and all outstanding requests.
func (e *Endpoint) Close() error {
	e.setState(StateClosing)
	e.fail(ErrClosed)
	return e.conn.Close()
}

func requestKey(req *sip.Request) (responseKey, error) {
	if req == nil || req.CSeq() == nil {
		return responseKey{}, ErrInvalidMessage
	}
	if req.CSeq().MethodName != req.Method {
		return responseKey{}, fmt.Errorf("%w: CSeq method %q does not match %q", ErrInvalidMessage, req.CSeq().MethodName, req.Method)
	}
	tid := headerValue(req, "TID")
	if tid == "" {
		return responseKey{}, fmt.Errorf("%w: TID header is required", ErrInvalidMessage)
	}
	return responseKey{tid: tid}, nil
}

func responseKeyOf(res *sip.Response) (responseKey, error) {
	if res == nil || res.CSeq() == nil {
		return responseKey{}, ErrInvalidMessage
	}
	tid := headerValue(res, "TID")
	if tid == "" {
		return responseKey{}, fmt.Errorf("%w: TID header is required", ErrInvalidMessage)
	}
	return responseKey{tid: tid}, nil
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

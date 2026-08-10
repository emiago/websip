package websip

import (
	"context"
	"fmt"
	"sync"

	"github.com/emiago/sipgo/sip"
)

// Transaction is the request-bound WebSIP operation. For an incoming request,
// handlers use Respond instead of routing a response through Server or UA;
// the transaction already knows the connection selected by the transport
// demultiplexer.
type Transaction struct {
	endpoint   *Endpoint
	Request    *sip.Request
	onResponse func(*sip.Response)
}

// TID returns the request's opaque transaction identifier.
func (t *Transaction) TID() string {
	if t == nil || t.Request == nil {
		return ""
	}
	return headerValue(t.Request, "TID")
}

// Respond sends a response correlated to this transaction. REGISTER responses
// receive the standard WebSIP capability headers automatically.
func (t *Transaction) Respond(status int, reason string, body []byte, headers ...sip.Header) error {
	return t.respond(status, reason, body, headers...)
}

func (t *Transaction) respond(status int, reason string, body []byte, headers ...sip.Header) error {
	if t == nil || t.endpoint == nil || t.Request == nil {
		return ErrInvalidMessage
	}
	if t.Request.Method == sip.REGISTER {
		headers = registerResponseHeaders(headers)
	}
	res := sip.NewResponseFromRequest(t.Request, status, reason, body)
	copyTID(t.Request, res)
	for _, header := range headers {
		if header != nil {
			res.AppendHeader(header)
		}
	}
	if err := t.endpoint.WriteContext(context.Background(), res); err != nil {
		return err
	}
	if t.onResponse != nil {
		t.onResponse(res)
	}
	return nil
}

// WriteResponse sends an explicitly constructed response through this
// transaction's connection while retaining the caller's response headers.
func (t *Transaction) WriteResponse(res *sip.Response) error {
	if t == nil || t.endpoint == nil || res == nil {
		return ErrInvalidMessage
	}
	copyTID(t.Request, res)
	if err := t.endpoint.Write(res); err != nil {
		return err
	}
	if t.onResponse != nil {
		t.onResponse(res)
	}
	return nil
}

// transactionState is intentionally small: WebSIP tracks only correlation,
// completion, cancellation, and connection failure. It does not implement
// RFC 3261 timers or retransmission states.
type transactionState uint8

const (
	transactionPending transactionState = iota
	transactionCompleted
	transactionCancelled
	transactionFailed
)

type transactionResult struct {
	response *sip.Response
	err      error
}

type transaction struct {
	tid    string
	callID string
	method sip.RequestMethod
	state  transactionState
	final  chan transactionResult
}

type transactionLayer struct {
	mu      sync.Mutex
	pending map[string]*transaction
}

func newTransactionLayer() *transactionLayer {
	return &transactionLayer{pending: make(map[string]*transaction)}
}

func (l *transactionLayer) start(req *sip.Request) (*transaction, error) {
	tid := headerValue(req, "TID")
	if tid == "" {
		return nil, fmt.Errorf("%w: TID header is required", ErrInvalidMessage)
	}
	t := &transaction{
		tid:    tid,
		method: req.Method,
		state:  transactionPending,
		final:  make(chan transactionResult, 1),
	}
	if req.CallID() != nil {
		t.callID = req.CallID().Value()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, exists := l.pending[tid]; exists {
		return nil, ErrCommandInProgress
	}
	l.pending[tid] = t
	return t, nil
}

func (l *transactionLayer) complete(res *sip.Response) (*transaction, transactionResult) {
	tid := headerValue(res, "TID")
	if tid == "" {
		return nil, transactionResult{err: fmt.Errorf("%w: TID header is required", ErrInvalidMessage)}
	}
	l.mu.Lock()
	t := l.pending[tid]
	if t != nil {
		delete(l.pending, tid)
		if res.CSeq() == nil || res.CSeq().MethodName != t.method {
			t.state = transactionFailed
			l.mu.Unlock()
			return t, transactionResult{err: fmt.Errorf("%w: response CSeq does not match TID transaction", ErrInvalidMessage)}
		}
		t.state = transactionCompleted
	}
	l.mu.Unlock()
	if t == nil {
		return nil, transactionResult{}
	}
	return t, transactionResult{response: res}
}

// provisional validates and locates a pending transaction without completing
// it. This mirrors sipgo.Client.Do, which consumes and ignores 1xx responses
// while waiting for the first final response.
func (l *transactionLayer) provisional(res *sip.Response) (*transaction, error) {
	tid := headerValue(res, "TID")
	if tid == "" {
		return nil, fmt.Errorf("%w: TID header is required", ErrInvalidMessage)
	}
	l.mu.Lock()
	t := l.pending[tid]
	if t == nil {
		l.mu.Unlock()
		return nil, nil
	}
	if res.CSeq() == nil || res.CSeq().MethodName != t.method {
		l.mu.Unlock()
		return nil, fmt.Errorf("%w: provisional CSeq does not match TID transaction", ErrInvalidMessage)
	}
	l.mu.Unlock()
	return t, nil
}

func (l *transactionLayer) cancel(tid string) {
	l.mu.Lock()
	if t := l.pending[tid]; t != nil {
		t.state = transactionCancelled
		delete(l.pending, tid)
	}
	l.mu.Unlock()
}

func (l *transactionLayer) fail(err error) []*transaction {
	l.mu.Lock()
	transactions := make([]*transaction, 0, len(l.pending))
	for _, t := range l.pending {
		t.state = transactionFailed
		transactions = append(transactions, t)
	}
	l.pending = make(map[string]*transaction)
	l.mu.Unlock()
	for _, t := range transactions {
		t.final <- transactionResult{err: fmt.Errorf("%w: %v", ErrClosed, err)}
	}
	return transactions
}

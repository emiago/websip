package websip

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/emiago/sipgo/sip"
)

// DialogState is intentionally smaller than SIP's transaction/dialog state
// machine while retaining the useful sipgo-style lifecycle hooks.
type DialogState uint8

const (
	DialogNew DialogState = iota
	DialogOutgoingPending
	DialogIncomingPending
	DialogEstablished
	DialogTerminating
	DialogTerminated
)

func (s DialogState) String() string {
	switch s {
	case DialogNew:
		return "new"
	case DialogOutgoingPending:
		return "outgoing-pending"
	case DialogIncomingPending:
		return "incoming-pending"
	case DialogEstablished:
		return "established"
	case DialogTerminating:
		return "terminating"
	case DialogTerminated:
		return "terminated"
	default:
		return "unknown"
	}
}

// Dialog is the shared state and request builder for both dialog roles. The
// initial request/response are exposed read-only, like sipgo's Dialog.
type Dialog struct {
	ep             *Endpoint
	id             string
	InviteRequest  *sip.Request
	InviteResponse *sip.Response
	// inviteTx is retained for an incoming INVITE so lifecycle cleanup can
	// send the final response through the request's transaction. It is not
	// part of dialog identity; Call-ID remains the dialog key.
	inviteTx    *Transaction
	recipient   sip.Uri
	mu          sync.Mutex
	state       DialogState
	hangingUp   bool
	nextSeq     uint32
	lastSeq     uint32
	ctx         context.Context
	cancel      context.CancelFunc
	onState     []func(DialogState)
	onReq       func(*Transaction)
	onReqLegacy func(*sip.Request)
	stateRead   []chan DialogState
	onEnd       func()
}

func newDialog(ep *Endpoint, id string, state DialogState) *Dialog {
	ctx, cancel := context.WithCancel(context.Background())
	return &Dialog{ep: ep, id: id, state: state, nextSeq: 1, ctx: ctx, cancel: cancel}
}

func (d *Dialog) ID() string     { return d.id }
func (d *Dialog) CallID() string { return d.id }

func (d *Dialog) State() DialogState {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.state
}

// LoadState is the sipgo-compatible spelling for State.
func (d *Dialog) LoadState() DialogState { return d.State() }

func (d *Dialog) Context() context.Context { return d.ctx }

// CSEQ returns the most recently assigned local dialog sequence number.
func (d *Dialog) CSEQ() uint32 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lastSeq
}

func (d *Dialog) OnState(handler func(DialogState)) {
	if handler == nil {
		return
	}
	d.mu.Lock()
	d.onState = append(d.onState, handler)
	d.mu.Unlock()
}

func (d *Dialog) StateRead() <-chan DialogState {
	ch := make(chan DialogState, 4)
	d.mu.Lock()
	d.stateRead = append(d.stateRead, ch)
	d.mu.Unlock()
	return ch
}

func (d *Dialog) setState(state DialogState) {
	d.mu.Lock()
	if d.state == state {
		d.mu.Unlock()
		return
	}
	d.state = state
	handlers := append([]func(DialogState){}, d.onState...)
	readers := append([]chan DialogState(nil), d.stateRead...)
	onEnd := d.onEnd
	if state == DialogTerminated && d.cancel != nil {
		d.cancel()
	}
	d.mu.Unlock()
	for _, handler := range handlers {
		handler(state)
	}
	for _, ch := range readers {
		select {
		case ch <- state:
		default:
		}
	}
	if state == DialogTerminated && onEnd != nil {
		onEnd()
	}
}

func (d *Dialog) setInvite(req *sip.Request) {
	d.mu.Lock()
	d.InviteRequest = req
	if req != nil {
		d.recipient = req.Recipient
		if cseq := req.CSeq(); cseq != nil {
			d.lastSeq = cseq.SeqNo
			d.nextSeq = cseq.SeqNo + 1
		}
	}
	d.mu.Unlock()
}

func (d *Dialog) setInviteTransaction(tx *Transaction) {
	d.mu.Lock()
	d.inviteTx = tx
	if tx != nil {
		d.InviteRequest = tx.Request
	}
	d.mu.Unlock()
}

// OnRequest receives in-dialog request transactions routed by the owning role
// handle. A legacy raw-request callback is accepted for compatibility.
func (d *Dialog) OnRequest(handler interface{}) {
	d.mu.Lock()
	d.onReq = nil
	d.onReqLegacy = nil
	switch h := handler.(type) {
	case func(*Transaction):
		d.onReq = h
	case func(*sip.Request):
		d.onReqLegacy = h
	case nil:
	default:
		panic("websip: Dialog.OnRequest expects func(*Transaction)")
	}
	d.mu.Unlock()
}

func (d *Dialog) dispatch(tx *Transaction) {
	d.mu.Lock()
	handler := d.onReq
	legacy := d.onReqLegacy
	d.mu.Unlock()
	if handler != nil {
		go handler(tx)
	} else if legacy != nil && tx != nil {
		go legacy(tx.Request)
	}
}

// ReadRequest is an explicit request-routing hook for applications managing
// dialog muxing themselves.
func (d *Dialog) ReadRequest(req *sip.Request) error {
	if req == nil || req.CallID() == nil || req.CallID().Value() != d.id {
		return ErrDialogNotFound
	}
	d.dispatch(&Transaction{endpoint: d.ep, Request: req})
	return nil
}

// buildRequest fills only dialog-owned fields. TID remains per request and is
// never used as the dialog key.
func (d *Dialog) buildRequest(req *sip.Request) error {
	if req == nil {
		return ErrInvalidMessage
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state == DialogTerminated || d.state == DialogTerminating {
		return ErrClosed
	}
	if req.CallID() == nil {
		callID := sip.CallIDHeader(d.id)
		req.AppendHeader(&callID)
	}
	if req.From() == nil && d.InviteRequest != nil && d.InviteRequest.From() != nil {
		req.AppendHeader(sip.HeaderClone(d.InviteRequest.From()))
	}
	if req.To() == nil {
		if d.InviteResponse != nil && d.InviteResponse.To() != nil {
			req.AppendHeader(sip.HeaderClone(d.InviteResponse.To()))
		} else if d.InviteRequest != nil && d.InviteRequest.To() != nil {
			req.AppendHeader(sip.HeaderClone(d.InviteRequest.To()))
		}
	}
	if req.Recipient.Host == "" {
		req.Recipient = d.recipient
	}
	if req.CSeq() == nil {
		seq := d.nextSeq
		if d.InviteRequest != nil && d.nextSeq == 1 && d.InviteRequest.CSeq() != nil {
			seq = d.InviteRequest.CSeq().SeqNo
		}
		req.AppendHeader(&sip.CSeqHeader{SeqNo: seq, MethodName: req.Method})
	}
	if cseq := req.CSeq(); cseq != nil {
		d.lastSeq = cseq.SeqNo
		if req.Method != sip.ACK && req.Method != sip.CANCEL {
			if cseq.SeqNo >= d.nextSeq {
				d.nextSeq = cseq.SeqNo + 1
			}
		}
	}
	ensureTID(req)
	return nil
}

// Do sends an in-dialog request and waits for its final response.
func (d *Dialog) Do(ctx context.Context, req *sip.Request, options ...RequestOption) (*sip.Response, error) {
	if req == nil {
		return nil, ErrInvalidMessage
	}
	for _, option := range options {
		if option != nil {
			option(req)
		}
	}
	if err := d.buildRequest(req); err != nil {
		return nil, err
	}
	res, err := d.ep.Do(ctx, req)
	if err != nil {
		return nil, err
	}
	if req.Method == sip.INVITE && res.StatusCode >= 200 && res.StatusCode < 300 {
		d.mu.Lock()
		d.InviteResponse = res
		d.mu.Unlock()
		d.setState(DialogEstablished)
	}
	if req.Method == sip.BYE && res.StatusCode >= 200 {
		d.setState(DialogTerminated)
	}
	return res, nil
}

// WriteRequest sends an in-dialog request without installing a response
// waiter. It is used for ACK and application-defined one-way methods.
func (d *Dialog) WriteRequest(req *sip.Request, options ...RequestOption) error {
	if req == nil {
		return ErrInvalidMessage
	}
	for _, option := range options {
		if option != nil {
			option(req)
		}
	}
	if err := d.buildRequest(req); err != nil {
		return err
	}
	return d.ep.Write(req)
}

func (d *Dialog) Ack(ctx context.Context) error {
	req := sip.NewRequest(sip.ACK, d.recipient)
	if d.InviteRequest != nil && d.InviteRequest.CSeq() != nil {
		req.AppendHeader(&sip.CSeqHeader{SeqNo: d.InviteRequest.CSeq().SeqNo, MethodName: sip.ACK})
	}
	if err := d.buildRequest(req); err != nil {
		return err
	}
	return d.ep.WriteContext(ctx, req)
}

func (d *Dialog) Bye(ctx context.Context, recipients ...sip.Uri) (*sip.Response, error) {
	recipient := d.recipient
	if len(recipients) > 0 {
		recipient = recipients[0]
	}
	if recipient.Host == "" {
		return nil, ErrInvalidMessage
	}
	return d.Do(ctx, sip.NewRequest(sip.BYE, recipient))
}

// Hangup terminates the dialog according to its current lifecycle state.
// For an unanswered incoming INVITE it sends 480 Temporarily Unavailable;
// for an established dialog it sends BYE and waits for the final response.
// It is safe to call more than once: only the first call performs wire I/O.
//
// Server.OnDialog calls Hangup automatically after the blocking handler
// returns, matching the lifecycle convention used by Diago.
func (d *Dialog) Hangup(ctx context.Context) error {
	if d == nil {
		return ErrInvalidMessage
	}
	if ctx == nil {
		ctx = context.Background()
	}

	d.mu.Lock()
	if d.hangingUp || d.state == DialogTerminated || d.state == DialogTerminating {
		d.mu.Unlock()
		return nil
	}
	d.hangingUp = true
	state := d.state
	inviteTx := d.inviteTx
	inviteReq := d.InviteRequest
	recipient := d.recipient
	d.mu.Unlock()

	switch state {
	case DialogIncomingPending:
		var err error
		if inviteTx != nil {
			err = inviteTx.Respond(480, "Temporarily Unavailable", nil)
		} else if inviteReq != nil {
			err = d.RespondTo(inviteReq, 480, "Temporarily Unavailable", nil)
		} else {
			err = ErrInvalidMessage
		}
		d.setState(DialogTerminated)
		return err
	case DialogEstablished:
		_, err := d.Bye(ctx, recipient)
		if err != nil {
			// A failed BYE still means this local dialog can no longer be
			// served. The transport/transaction error is returned to the
			// caller while state cleanup remains deterministic.
			d.setState(DialogTerminated)
		}
		return err
	case DialogOutgoingPending:
		// Outgoing pending dialogs have no server INVITE transaction to
		// answer. CANCEL is the corresponding request-level cleanup.
		_, err := d.Cancel(ctx, recipient)
		d.setState(DialogTerminated)
		return err
	case DialogNew:
		d.setState(DialogTerminated)
		return nil
	default:
		d.setState(DialogTerminated)
		return nil
	}
}

func (d *Dialog) Cancel(ctx context.Context, recipient sip.Uri) (*sip.Response, error) {
	if d.State() != DialogOutgoingPending {
		return nil, fmt.Errorf("websip: CANCEL requires a pending outgoing INVITE")
	}
	return d.Do(ctx, sip.NewRequest(sip.CANCEL, recipient))
}

// InitialRequest returns the INVITE that created the dialog.
func (d *Dialog) InitialRequest() *sip.Request { return d.InviteRequest }

// RespondTo sends a response for a request routed to this dialog. It is
// primarily used by Server.OnDialog handlers; keeping it on Dialog makes the
// returned value identical for UAC and UAS code.
func (d *Dialog) RespondTo(req *sip.Request, status int, reason string, body []byte, headers ...sip.Header) error {
	if req == nil {
		return ErrInvalidMessage
	}
	res := sip.NewResponseFromRequest(req, status, reason, body)
	copyTID(req, res)
	for _, h := range headers {
		if h != nil {
			res.AppendHeader(h)
		}
	}
	if err := d.ep.Write(res); err != nil {
		return err
	}
	if status >= 200 {
		if req.Method == sip.INVITE {
			d.InviteResponse = res
			if status < 200 || status >= 300 {
				d.setState(DialogTerminated)
			} else {
				d.setState(DialogEstablished)
			}
		} else if status >= 300 || req.Method == sip.BYE || req.Method == sip.CANCEL {
			d.setState(DialogTerminated)
		}
	}
	return nil
}

func (d *Dialog) Respond(status int, reason string, body []byte, headers ...sip.Header) error {
	return d.RespondTo(d.InviteRequest, status, reason, body, headers...)
}

// Answer accepts an incoming SDP offer with a 200 OK response carrying an SDP
// answer. It is the common server-side path for an INVITE-created dialog.
func (d *Dialog) Answer(sdp []byte, headers ...sip.Header) error {
	if len(sdp) == 0 {
		return fmt.Errorf("%w: SDP answer is required", ErrInvalidMessage)
	}
	if headerValueFromHeaders(headers, "Content-Type") == "" {
		headers = append(headers, sip.NewHeader("Content-Type", "application/sdp"))
	}
	return d.Respond(200, "OK", sdp, headers...)
}

func headerValueFromHeaders(headers []sip.Header, name string) string {
	for _, header := range headers {
		if header != nil && header.Name() == name {
			return header.Value()
		}
	}
	return ""
}

// ClientDialog and ServerDialog remain aliases for source compatibility. New
// code should use Dialog directly; role ownership is expressed by Client and
// Server handles, not by separate dialog implementations.
type ClientDialog = Dialog
type ServerDialog = Dialog

func newCallID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%d", nextID())
}

func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("00000000-0000-4000-8000-%012d", nextID())
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]), hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]), hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]))
}

var idCounter uint64

func nextID() uint64 { return atomic.AddUint64(&idCounter, 1) }

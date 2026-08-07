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

// DialogState is the deliberately small WebSIP dialog state machine.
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

// Dialog is common state shared by client and server dialogs. Call-ID is the
// complete WebSIP dialog key; no tags or transaction identifiers are needed.
type Dialog struct {
	ep        *Endpoint
	id        string
	mu        sync.Mutex
	state     DialogState
	nextSeq   uint32
	recipient sip.Uri
	onReq     func(*sip.Request)
}

func newDialog(ep *Endpoint, id string, state DialogState) *Dialog {
	return &Dialog{ep: ep, id: id, state: state, nextSeq: 1}
}

func (d *Dialog) ID() string { return d.id }

func (d *Dialog) State() DialogState {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.state
}

func (d *Dialog) setState(state DialogState) {
	d.mu.Lock()
	d.state = state
	d.mu.Unlock()
}

// OnRequest receives in-dialog requests routed by the owning Server or Client.
func (d *Dialog) OnRequest(handler func(*sip.Request)) {
	d.mu.Lock()
	d.onReq = handler
	d.mu.Unlock()
}

func (d *Dialog) dispatch(req *sip.Request) {
	d.mu.Lock()
	h := d.onReq
	d.mu.Unlock()
	if h != nil {
		go h(req)
	}
}

// Do sends an in-dialog request and waits for the final response.
func (d *Dialog) Do(ctx context.Context, req *sip.Request) (*sip.Response, error) {
	if req == nil {
		return nil, ErrInvalidMessage
	}
	d.mu.Lock()
	if d.state == DialogTerminated || d.state == DialogTerminating {
		d.mu.Unlock()
		return nil, ErrClosed
	}
	if req.CallID() == nil {
		callID := sip.CallIDHeader(d.id)
		req.AppendHeader(&callID)
	}
	ensureTID(req)
	if req.CSeq() == nil {
		req.AppendHeader(&sip.CSeqHeader{SeqNo: d.nextSeq, MethodName: req.Method})
		d.nextSeq++
	}
	d.mu.Unlock()
	res, err := d.ep.Do(ctx, req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 200 && req.Method == sip.BYE {
		d.setState(DialogTerminated)
	}
	return res, nil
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

func (d *Dialog) Cancel(ctx context.Context, recipient sip.Uri) (*sip.Response, error) {
	if d.State() != DialogOutgoingPending {
		return nil, fmt.Errorf("websip: CANCEL requires a pending outgoing INVITE")
	}
	return d.Do(ctx, sip.NewRequest(sip.CANCEL, recipient))
}

// ClientDialog is a dialog on a client endpoint. It can be outgoing or an
// incoming INVITE delivered through Client.OnInvite.
type ClientDialog struct {
	*Dialog
	invite *sip.Request
}

func (d *ClientDialog) InitialRequest() *sip.Request { return d.invite }

// RespondTo accepts or rejects an incoming request delivered to this dialog.
func (d *ClientDialog) RespondTo(req *sip.Request, status int, reason string, body []byte, headers ...sip.Header) error {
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
	if status >= 200 && req.Method == sip.INVITE {
		if status >= 300 {
			d.setState(DialogTerminated)
		} else {
			d.setState(DialogEstablished)
		}
	}
	return nil
}

func (d *ClientDialog) Respond(status int, reason string, body []byte, headers ...sip.Header) error {
	return d.RespondTo(d.invite, status, reason, body, headers...)
}

// ServerDialog is a dialog accepted from an incoming INVITE.
type ServerDialog struct {
	*Dialog
	invite *sip.Request
}

// InitialRequest returns the INVITE that created this dialog. The returned
// message is the parsed sipgo message; callers should treat it as read-only.
func (d *ServerDialog) InitialRequest() *sip.Request { return d.invite }

// Respond sends a response for the original incoming request.
func (d *ServerDialog) Respond(status int, reason string, body []byte, headers ...sip.Header) error {
	if d.invite == nil {
		return ErrInvalidMessage
	}
	return d.respondTo(d.invite, status, reason, body, headers...)
}

// RespondTo sends a response for any request routed to this dialog, such as a
// BYE or UPDATE. It preserves that request's Call-ID and CSeq.
func (d *ServerDialog) RespondTo(req *sip.Request, status int, reason string, body []byte, headers ...sip.Header) error {
	if req == nil {
		return ErrInvalidMessage
	}
	return d.respondTo(req, status, reason, body, headers...)
}

func (d *ServerDialog) respondTo(req *sip.Request, status int, reason string, body []byte, headers ...sip.Header) error {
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
		if status >= 300 {
			d.setState(DialogTerminated)
		} else if req.Method == sip.BYE || req.Method == sip.CANCEL {
			d.setState(DialogTerminated)
		} else if req.Method == sip.INVITE {
			d.setState(DialogEstablished)
		}
	}
	return nil
}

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
	// UUID version 4 / variant 1, rendered in the conventional web format.
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]), hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]), hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]))
}

var idCounter uint64

func nextID() uint64 {
	return atomic.AddUint64(&idCounter, 1)
}

package websip

import (
	"context"
	"sync"

	"github.com/emiago/sipgo/sip"
)

type ServerOption func(*serverConfig)

type serverConfig struct{ parser *sip.Parser }

func ServerWithParser(parser *sip.Parser) ServerOption {
	return func(c *serverConfig) { c.parser = parser }
}

// Server is a stateful WebSIP connection endpoint. Each accepted INVITE is a
// local dialog keyed by its Call-ID. A stateless proxy can instead use
// Endpoint directly and preserve the Call-ID unchanged.
type Server struct {
	*Endpoint
	mu         sync.Mutex
	dialogs    map[string]*ServerDialog
	onInvite   func(*ServerDialog)
	onRegister func(*sip.Request)
	onRequest  func(*sip.Request, *ServerDialog)
	registerMu sync.Mutex
}

func NewServer(conn MessageConn, options ...ServerOption) *Server {
	cfg := serverConfig{}
	for _, option := range options {
		option(&cfg)
	}
	s := &Server{Endpoint: newEndpoint(conn, cfg.parser), dialogs: make(map[string]*ServerDialog)}
	s.Endpoint.OnRequest(s.routeRequest)
	return s
}

// OnInvite is called for each new incoming INVITE. The handler should call
// Respond on the supplied dialog.
func (s *Server) OnInvite(handler func(*ServerDialog)) {
	s.mu.Lock()
	s.onInvite = handler
	s.mu.Unlock()
}

// OnRegister receives connection-level REGISTER requests. Authentication and
// discovery policy remain application concerns; use Respond to return 200,
// 401, or another response.
func (s *Server) OnRegister(handler func(*sip.Request)) {
	s.mu.Lock()
	s.onRegister = handler
	s.mu.Unlock()
}

// OnRequest receives non-REGISTER requests, including requests for an
// existing dialog. An INVITE also gets a ServerDialog when it is new.
func (s *Server) OnRequest(handler func(*sip.Request, *ServerDialog)) {
	s.mu.Lock()
	s.onRequest = handler
	s.mu.Unlock()
}

// AcceptDialog registers an incoming INVITE as a server-side dialog.
func (s *Server) AcceptDialog(req *sip.Request) (*ServerDialog, error) {
	if req == nil || req.Method != sip.INVITE || req.CallID() == nil {
		return nil, ErrInvalidMessage
	}
	id := req.CallID().Value()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.dialogs[id]; exists {
		return nil, ErrDialogExists
	}
	d := &ServerDialog{Dialog: newDialog(s.Endpoint, id, DialogIncomingPending), invite: req}
	d.recipient = req.Recipient
	s.dialogs[id] = d
	return d, nil
}

func (s *Server) Dialog(callID string) (*ServerDialog, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.dialogs[callID]
	if d == nil {
		return nil, ErrDialogNotFound
	}
	return d, nil
}

// Invite originates a dialog from the server side. This is useful for a
// stateful B2BUA or a service that calls a registered client. The resulting
// dialog is still keyed only by its locally generated or caller-supplied
// Call-ID.
func (s *Server) Invite(ctx context.Context, req *sip.Request) (*ServerDialog, *sip.Response, error) {
	if req == nil || req.Method != sip.INVITE {
		return nil, nil, ErrInvalidMessage
	}
	id := ensureRequestIdentity(req, "", 1)
	s.mu.Lock()
	if _, exists := s.dialogs[id]; exists {
		s.mu.Unlock()
		return nil, nil, ErrDialogExists
	}
	d := &ServerDialog{Dialog: newDialog(s.Endpoint, id, DialogOutgoingPending), invite: req}
	d.recipient = req.Recipient
	s.dialogs[id] = d
	s.mu.Unlock()
	res, err := s.Endpoint.Do(ctx, req)
	if err != nil {
		s.removeDialog(id)
		return nil, nil, err
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		d.setState(DialogEstablished)
	} else {
		d.setState(DialogTerminated)
		s.removeDialog(id)
	}
	return d, res, nil
}

func (s *Server) removeDialog(callID string) {
	s.mu.Lock()
	delete(s.dialogs, callID)
	s.mu.Unlock()
}

// Respond builds a SIP response preserving the request's Call-ID and CSeq.
func (s *Server) Respond(req *sip.Request, status int, reason string, body []byte, headers ...sip.Header) error {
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
	err := s.Write(res)
	if err == nil && req.Method == sip.REGISTER {
		if status >= 200 && status < 300 {
			s.setState(StateReady)
		} else {
			s.setState(StateConnecting)
		}
	}
	return err
}

// Serve waits until ctx is cancelled or the connection closes. The read loop
// starts when NewServer returns, so Serve is only a lifecycle convenience.
func (s *Server) Serve(ctx context.Context) error {
	select {
	case <-ctx.Done():
		_ = s.Close()
		return ctx.Err()
	case <-s.done:
		return nil
	}
}

func (s *Server) routeRequest(req *sip.Request) {
	if req == nil {
		return
	}
	if req.Method == sip.REGISTER {
		if !s.registerMu.TryLock() {
			return
		}
		s.setState(StateRegistering)
		s.mu.Lock()
		h := s.onRegister
		s.mu.Unlock()
		if h != nil {
			go func() {
				defer s.registerMu.Unlock()
				h(req)
			}()
		} else {
			s.registerMu.Unlock()
		}
		return
	}
	var d *ServerDialog
	if req.CallID() != nil {
		s.mu.Lock()
		d = s.dialogs[req.CallID().Value()]
		s.mu.Unlock()
	}
	if req.Method == sip.INVITE && d == nil {
		var err error
		d, err = s.AcceptDialog(req)
		if err != nil {
			return
		}
		s.mu.Lock()
		h := s.onInvite
		s.mu.Unlock()
		if h != nil {
			go h(d)
			return
		}
	}
	if d != nil {
		d.dispatch(req)
	}
	s.mu.Lock()
	h := s.onRequest
	s.mu.Unlock()
	if h != nil {
		go h(req, d)
	}
}

package websip

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/emiago/sipgo/sip"
)

// Server is the server role handle for a shared UA. It owns optional dialog
// muxing, while method handlers remain available for applications that want to
// manage dialogs themselves.
type Server struct {
	*UA
	mu         sync.Mutex
	dialogs    map[string]*Dialog
	onDialog   func(*Dialog)
	handlers   map[sip.RequestMethod]RequestHandler
	noRoute    RequestHandler
	registerMu sync.Mutex
	listenerMu sync.Mutex
	listener   *http.Server
}

// NewServer creates a server role handle for an existing UA, matching
// sipgo.NewServer(ua). The UA owns the connection and is shared by handles.
func NewServer(ua *UA, options ...ServerOption) (*Server, error) {
	if ua == nil {
		return nil, ErrInvalidMessage
	}
	ua.apply(options...)
	return newServer(ua), nil
}

// NewServerWithConn is a convenience for accepted connections and tests.
func NewServerWithConn(conn MessageConn, options ...ServerOption) *Server {
	ua, err := NewUAWithConn(conn, options...)
	if err != nil {
		return nil
	}
	s, _ := NewServer(ua)
	return s
}

func newServer(ua *UA) *Server {
	s := &Server{
		UA:       ua,
		dialogs:  make(map[string]*Dialog),
		handlers: make(map[sip.RequestMethod]RequestHandler),
	}
	ua.addRouter(s)
	return s
}

// OnDialog is called for each new incoming INVITE. The handler should answer
// the supplied dialog or install a dialog-specific request handler.
func (s *Server) OnDialog(handler func(*Dialog)) {
	s.mu.Lock()
	s.onDialog = handler
	s.mu.Unlock()
}

// OnInvite is retained as an alias for OnDialog.
func (s *Server) OnInvite(handler func(*Dialog)) { s.OnDialog(handler) }

// OnRequest registers a method-specific incoming request handler. Dialog
// requests are also delivered to the matching Dialog.OnRequest handler.
func (s *Server) OnRequest(method sip.RequestMethod, handler RequestHandler) {
	s.mu.Lock()
	if !supportedMethod(method) {
		delete(s.handlers, method)
		s.mu.Unlock()
		return
	}
	if handler == nil {
		delete(s.handlers, method)
	} else {
		s.handlers[method] = handler
	}
	s.mu.Unlock()
}

func (s *Server) OnAck(handler RequestHandler)    { s.OnRequest(sip.ACK, handler) }
func (s *Server) OnBye(handler RequestHandler)    { s.OnRequest(sip.BYE, handler) }
func (s *Server) OnCancel(handler RequestHandler) { s.OnRequest(sip.CANCEL, handler) }
func (s *Server) OnInfo(handler RequestHandler)   { s.OnRequest(sip.INFO, handler) }
func (s *Server) OnInviteRequest(handler RequestHandler) {
	s.OnRequest(sip.INVITE, handler)
}
func (s *Server) OnOptions(handler RequestHandler)  { s.OnRequest(sip.OPTIONS, handler) }
func (s *Server) OnRegister(handler RequestHandler) { s.OnRequest(sip.REGISTER, handler) }
func (s *Server) OnUpdate(handler RequestHandler)   { s.OnRequest(sip.UPDATE, handler) }

func (s *Server) OnNoRoute(handler RequestHandler) {
	s.mu.Lock()
	s.noRoute = handler
	s.mu.Unlock()
}

func (s *Server) RegisteredMethods() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	methods := make([]string, 0, len(s.handlers))
	for method := range s.handlers {
		methods = append(methods, method.String())
	}
	return methods
}

// AcceptDialog registers an incoming INVITE as a server-side dialog.
func (s *Server) AcceptDialog(req *sip.Request) (*Dialog, error) {
	if req == nil || req.Method != sip.INVITE || req.CallID() == nil {
		return nil, ErrInvalidMessage
	}
	id := req.CallID().Value()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.dialogs[id]; exists {
		return nil, ErrDialogExists
	}
	d := newDialog(s.UA.endpointForRequest(req), id, DialogIncomingPending)
	d.setInvite(req)
	d.onEnd = func() { s.removeDialog(id) }
	s.dialogs[id] = d
	return d, nil
}

func (s *Server) Dialog(callID string) (*Dialog, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.dialogs[callID]
	if d == nil {
		return nil, ErrDialogNotFound
	}
	return d, nil
}

// Invite originates a dialog from the server side using a fully built INVITE.
// The destination host selects (and lazily creates) the pooled connection.
func (s *Server) Invite(ctx context.Context, req *sip.Request) (*Dialog, *sip.Response, error) {
	if req == nil || req.Method != sip.INVITE {
		return nil, nil, ErrInvalidMessage
	}
	id := ensureRequestIdentity(req, "", 1)
	ep, err := s.UA.endpointFor(ctx, requestTarget(req))
	if err != nil {
		return nil, nil, err
	}
	s.mu.Lock()
	if _, exists := s.dialogs[id]; exists {
		s.mu.Unlock()
		return nil, nil, ErrDialogExists
	}
	d := newDialog(ep, id, DialogOutgoingPending)
	d.setInvite(req)
	d.onEnd = func() { s.removeDialog(id) }
	s.dialogs[id] = d
	s.mu.Unlock()
	res, err := ep.Do(ctx, req)
	if err != nil {
		s.removeDialog(id)
		return nil, nil, err
	}
	d.InviteResponse = res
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

// Respond builds a response preserving the request's Call-ID, CSeq and TID.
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
	ep := s.UA.endpointForRequest(req)
	if ep == nil {
		return ErrClosed
	}
	err := ep.Write(res)
	if err == nil && req.CallID() != nil {
		s.mu.Lock()
		d := s.dialogs[req.CallID().Value()]
		s.mu.Unlock()
		if d != nil && status >= 200 {
			if req.Method == sip.INVITE && status < 300 {
				d.InviteResponse = res
				d.setState(DialogEstablished)
			} else if status >= 300 || req.Method == sip.BYE || req.Method == sip.CANCEL {
				d.setState(DialogTerminated)
			}
		}
	}
	if err == nil && req.Method == sip.REGISTER {
		if status >= 200 && status < 300 {
			ep.setState(StateReady)
		} else {
			ep.setState(StateConnecting)
		}
	}
	return err
}

func (s *Server) WriteResponse(res *sip.Response) error {
	return s.UA.Write(res)
}

// ListenAndServe starts a plain HTTP WebSocket listener at /websip and adds
// each accepted connection to this Server's UA. It is an optional convenience
// for standalone servers; a Server can also be used only as an outgoing handle
// on a UA that has a client transport.
func (s *Server) ListenAndServe(addr string) error {
	if s == nil || s.UA == nil || addr == "" {
		return ErrInvalidMessage
	}
	hs := &http.Server{Addr: addr, Handler: http.HandlerFunc(s.serveHTTP)}
	s.listenerMu.Lock()
	if s.listener != nil {
		s.listenerMu.Unlock()
		return errors.New("websip: server listener already running")
	}
	s.listener = hs
	s.listenerMu.Unlock()
	err := hs.ListenAndServe()
	s.listenerMu.Lock()
	if s.listener == hs {
		s.listener = nil
	}
	s.listenerMu.Unlock()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := AcceptWebSocket(w, r)
	if err != nil {
		return
	}
	ep := s.UA.addAcceptedConn(conn)
	if ep == nil {
		_ = conn.Close()
		return
	}
	select {
	case <-r.Context().Done():
		_ = ep.Close()
	case <-ep.done:
	}
}

// Close stops an optional listener, all endpoints, and the UA transport pool.
func (s *Server) Close() error {
	s.listenerMu.Lock()
	hs := s.listener
	s.listenerMu.Unlock()
	var first error
	if hs != nil {
		if err := hs.Close(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			first = err
		}
	}
	if err := s.UA.Close(); err != nil && first == nil {
		first = err
	}
	return first
}

// Serve waits until ctx is cancelled or the connection closes.
func (s *Server) Serve(ctx context.Context) error {
	select {
	case <-ctx.Done():
		_ = s.Close()
		return ctx.Err()
	case <-s.UA.done:
		return nil
	}
}

func (s *Server) routeRequest(req *sip.Request) {
	if req == nil {
		return
	}
	if !supportedMethod(req.Method) {
		s.mu.Lock()
		noRoute := s.noRoute
		s.mu.Unlock()
		if noRoute != nil {
			go noRoute(req)
		} else {
			go func() { _ = s.Respond(req, 501, "Not Implemented", nil) }()
		}
		return
	}
	var d *Dialog
	var dialogHandler func(*Dialog)
	var handler RequestHandler
	var noRoute RequestHandler
	createdDialog := false
	callID := ""
	if req.CallID() != nil {
		callID = req.CallID().Value()
	}
	s.mu.Lock()
	if callID != "" {
		d = s.dialogs[callID]
	}
	if req.Method == sip.INVITE && d == nil && callID != "" && s.onDialog != nil {
		dialogHandler = s.onDialog
		// Inline the allocation here so only dialog-creating INVITEs pay the
		// dialog cost; ordinary ACK/BYE/etc. remain request-only.
		d = newDialog(s.UA.endpointForRequest(req), callID, DialogIncomingPending)
		d.setInvite(req)
		d.onEnd = func() { s.removeDialog(callID) }
		s.dialogs[callID] = d
		createdDialog = true
	}
	handler = s.handlers[req.Method]
	noRoute = s.noRoute
	s.mu.Unlock()

	if req.Method == sip.REGISTER {
		if ep := s.UA.endpointForRequest(req); ep != nil {
			ep.setState(StateRegistering)
		}
		if !s.registerMu.TryLock() {
			return
		}
	}
	if dialogHandler != nil {
		go func() {
			if req.Method == sip.REGISTER {
				defer s.registerMu.Unlock()
			}
			dialogHandler(d)
		}()
	} else if handler != nil {
		go func() {
			if req.Method == sip.REGISTER {
				defer s.registerMu.Unlock()
			}
			handler(req)
		}()
	} else if noRoute != nil {
		go func() {
			if req.Method == sip.REGISTER {
				defer s.registerMu.Unlock()
			}
			noRoute(req)
		}()
	} else if req.Method == sip.REGISTER {
		s.registerMu.Unlock()
	}
	if d != nil && !createdDialog {
		d.dispatch(req)
	}
}

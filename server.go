package websip

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/emiago/sipgo/sip"
)

// Server is the server role handle for a shared UA. It owns optional dialog
// muxing, while method handlers remain available for applications that want to
// manage dialogs themselves.
type Server struct {
	*UA
	mu                sync.Mutex
	dialogs           map[string]*Dialog
	onDialog          func(*Dialog)
	handlers          map[sip.RequestMethod]RequestHandler
	legacyHandlers    map[sip.RequestMethod]func(*sip.Request)
	noRoute           RequestHandler
	legacyNoRoute     func(*sip.Request)
	registerMu        sync.Mutex
	onRegister        func(*RegisterTransaction)
	onRegisterGeneric func(*Transaction)
	onRegisterLegacy  func(*sip.Request)
}

// RegisterTransaction is the convenient no-body transaction wrapper for
// REGISTER. It applies the standard registration headers automatically.
type RegisterTransaction struct {
	*Transaction
}

// Respond sends an explicitly constructed response, matching sipgo's
// ServerTransaction.Respond signature. The response is correlated to the
// REGISTER transaction by copying its TID when needed, and standard WebSIP
// registration headers are added if absent.
func (tx *RegisterTransaction) Respond(res *sip.Response) error {
	if tx == nil || tx.Transaction == nil {
		return ErrInvalidMessage
	}
	if res == nil {
		return ErrInvalidMessage
	}
	for _, header := range registerResponseHeaders(nil) {
		if headerValue(res, header.Name()) == "" {
			res.AppendHeader(header)
		}
	}
	return tx.Transaction.WriteResponse(res)
}

// RespondStatus is the convenience form for creating a no-body REGISTER
// response. Use Respond when a caller needs to provide a complete SIP
// response, as with sipgo's ServerTransaction API.
func (tx *RegisterTransaction) RespondStatus(status int, reason string, headers ...sip.Header) error {
	if tx == nil || tx.Transaction == nil {
		return ErrInvalidMessage
	}
	return tx.Transaction.respond(status, reason, nil, headers...)
}

func registerResponseHeaders(headers []sip.Header) []sip.Header {
	defaults := []sip.Header{
		sip.NewHeader("Supported", "websip.v1,webrtc"),
		sip.NewHeader("Allow", "REGISTER,INVITE,ACK,CANCEL,BYE,UPDATE,INFO,OPTIONS"),
		sip.NewHeader("Expires", "900"),
	}
	for _, defaultHeader := range defaults {
		present := false
		for _, header := range headers {
			if header != nil && strings.EqualFold(header.Name(), defaultHeader.Name()) {
				present = true
				break
			}
		}
		if !present {
			headers = append(headers, defaultHeader)
		}
	}
	return headers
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
	ua, err := newUAWithConn(conn, options...)
	if err != nil {
		return nil
	}
	s, _ := NewServer(ua)
	return s
}

func newServer(ua *UA) *Server {
	s := &Server{
		UA:             ua,
		dialogs:        make(map[string]*Dialog),
		handlers:       make(map[sip.RequestMethod]RequestHandler),
		legacyHandlers: make(map[sip.RequestMethod]func(*sip.Request)),
	}
	ua.addRouter(s)
	return s
}

// OnDialog is called for each new incoming INVITE as a blocking dialog
// lifecycle handler. Keep the handler running while the call is active (for
// example by waiting on d.Context().Done()). When it returns, the server
// automatically hangs up: an unanswered dialog receives 480 Temporarily
// Unavailable, while an established dialog receives BYE.
func (s *Server) OnDialog(handler func(*Dialog)) {
	s.mu.Lock()
	s.onDialog = handler
	s.mu.Unlock()
}

// OnInvite is retained as an alias for OnDialog.
func (s *Server) OnInvite(handler func(*Dialog)) { s.OnDialog(handler) }

// OnRequest registers a method-specific incoming request handler. Dialog
// requests are also delivered to the matching Dialog.OnRequest handler.
func (s *Server) OnRequest(method sip.RequestMethod, handler interface{}) {
	s.mu.Lock()
	if !supportedMethod(method) {
		delete(s.handlers, method)
		delete(s.legacyHandlers, method)
		s.mu.Unlock()
		return
	}
	delete(s.handlers, method)
	delete(s.legacyHandlers, method)
	switch h := handler.(type) {
	case RequestHandler:
		s.handlers[method] = h
	case func(*Transaction):
		s.handlers[method] = h
	case func(*sip.Request):
		s.legacyHandlers[method] = h
	case nil:
	default:
		panic("websip: OnRequest expects func(*Transaction)")
	}
	s.mu.Unlock()
}

func (s *Server) OnAck(handler interface{})    { s.OnRequest(sip.ACK, handler) }
func (s *Server) OnBye(handler interface{})    { s.OnRequest(sip.BYE, handler) }
func (s *Server) OnCancel(handler interface{}) { s.OnRequest(sip.CANCEL, handler) }
func (s *Server) OnInfo(handler interface{})   { s.OnRequest(sip.INFO, handler) }
func (s *Server) OnInviteRequest(handler interface{}) {
	s.OnRequest(sip.INVITE, handler)
}
func (s *Server) OnOptions(handler interface{}) { s.OnRequest(sip.OPTIONS, handler) }

// OnRegister installs the registration transaction handler. The preferred
// callback is func(*RegisterTransaction). A legacy func(*sip.Request) is also
// accepted for source compatibility; legacy handlers do not receive automatic
// registration headers.
func (s *Server) OnRegister(handler interface{}) {
	s.mu.Lock()
	s.onRegister = nil
	s.onRegisterGeneric = nil
	s.onRegisterLegacy = nil
	switch h := handler.(type) {
	case RegisterHandler:
		s.onRegister = h
	case func(*RegisterTransaction):
		s.onRegister = h
	case func(*sip.Request):
		s.onRegisterLegacy = h
	case func(*Transaction):
		s.onRegisterGeneric = h
	case RequestHandler:
		s.onRegisterGeneric = h
	case nil:
	default:
		panic("websip: OnRegister expects func(*RegisterTransaction)")
	}
	s.mu.Unlock()
}

// RegisterHandler is the typed form accepted by OnRegister.
type RegisterHandler func(*RegisterTransaction)

func (s *Server) OnUpdate(handler interface{}) { s.OnRequest(sip.UPDATE, handler) }

func (s *Server) OnNoRoute(handler interface{}) {
	s.mu.Lock()
	s.noRoute = nil
	s.legacyNoRoute = nil
	switch h := handler.(type) {
	case RequestHandler:
		s.noRoute = h
	case func(*Transaction):
		s.noRoute = h
	case func(*sip.Request):
		s.legacyNoRoute = h
	case nil:
	default:
		panic("websip: OnNoRoute expects func(*Transaction)")
	}
	s.mu.Unlock()
}

func (s *Server) RegisteredMethods() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	methods := make([]string, 0, len(s.handlers))
	for method := range s.handlers {
		methods = append(methods, method.String())
	}
	if (s.onRegister != nil || s.onRegisterGeneric != nil || s.onRegisterLegacy != nil) && s.handlers[sip.REGISTER] == nil {
		methods = append(methods, sip.REGISTER.String())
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

func (s *Server) transaction(req *sip.Request) *Transaction {
	tx := s.UA.transactionFor(req)
	if tx != nil {
		tx.onResponse = func(res *sip.Response) { s.transactionResponse(req, res) }
	}
	return tx
}

func (s *Server) transactionResponse(req *sip.Request, res *sip.Response) {
	if res == nil || res.CSeq() == nil {
		return
	}
	if req == nil {
		return
	}
	if req.CallID() != nil {
		s.mu.Lock()
		d := s.dialogs[req.CallID().Value()]
		s.mu.Unlock()
		if d != nil && res.StatusCode >= 200 {
			if req.Method == sip.INVITE && res.StatusCode < 300 {
				d.InviteResponse = res
				d.setState(DialogEstablished)
			} else if res.StatusCode >= 300 || req.Method == sip.BYE || req.Method == sip.CANCEL {
				d.setState(DialogTerminated)
			}
		}
	}
	if req.Method == sip.REGISTER {
		if ep := s.UA.endpointForRequest(req); ep != nil {
			if res.StatusCode >= 200 && res.StatusCode < 300 {
				ep.setState(StateReady)
			} else {
				ep.setState(StateConnecting)
			}
		}
	}
}

// ServeHTTP upgrades one HTTP request to WebSocket and serves the resulting
// connection through this Server handle. It can be mounted directly on an
// http.ServeMux or delegated to by an application's own HTTP handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s == nil || s.UA == nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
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

// Close stops all endpoints and the UA transport pool.
func (s *Server) Close() error {
	return s.UA.Close()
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
	tx := s.transaction(req)
	if tx == nil {
		return
	}
	if !supportedMethod(req.Method) {
		s.mu.Lock()
		noRoute := s.noRoute
		legacyNoRoute := s.legacyNoRoute
		s.mu.Unlock()
		if noRoute != nil {
			go noRoute(tx)
		} else if legacyNoRoute != nil {
			go legacyNoRoute(req)
		} else {
			go func() { _ = tx.Respond(501, "Not Implemented", nil) }()
		}
		return
	}
	var d *Dialog
	var dialogHandler func(*Dialog)
	var handler RequestHandler
	var legacyHandler func(*sip.Request)
	var registerHandler func(*RegisterTransaction)
	var registerGeneric func(*Transaction)
	var registerLegacy func(*sip.Request)
	var noRoute RequestHandler
	var legacyNoRoute func(*sip.Request)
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
		d.setInviteTransaction(tx)
		d.onEnd = func() { s.removeDialog(callID) }
		s.dialogs[callID] = d
		createdDialog = true
	}
	handler = s.handlers[req.Method]
	legacyHandler = s.legacyHandlers[req.Method]
	registerHandler = s.onRegister
	registerGeneric = s.onRegisterGeneric
	registerLegacy = s.onRegisterLegacy
	noRoute = s.noRoute
	legacyNoRoute = s.legacyNoRoute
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
			dialogHandler(d)
			// The callback is deliberately a blocking lifecycle function.
			// Once it returns, mirror Diago's Serve behavior and make sure
			// the SIP dialog is not left open accidentally.
			ctx, cancel := context.WithTimeout(d.Context(), 10*time.Second)
			defer cancel()
			if err := d.Hangup(ctx); err != nil && !errors.Is(ctx.Err(), context.Canceled) {
				// There is no server-wide error callback in the compact API;
				// the dialog state is still cleaned up by Hangup. Applications
				// that need wire-level errors can call d.Hangup themselves.
			}
		}()
	} else if req.Method == sip.REGISTER && registerHandler != nil {
		go func() {
			defer s.registerMu.Unlock()
			registerHandler(&RegisterTransaction{Transaction: tx})
		}()
	} else if req.Method == sip.REGISTER && registerGeneric != nil {
		go func() {
			defer s.registerMu.Unlock()
			registerGeneric(tx)
		}()
	} else if req.Method == sip.REGISTER && registerLegacy != nil {
		go func() {
			defer s.registerMu.Unlock()
			registerLegacy(req)
		}()
	} else if handler != nil {
		go func() {
			if req.Method == sip.REGISTER {
				defer s.registerMu.Unlock()
			}
			handler(tx)
		}()
	} else if legacyHandler != nil {
		go func() {
			if req.Method == sip.REGISTER {
				defer s.registerMu.Unlock()
			}
			legacyHandler(req)
		}()
	} else if noRoute != nil {
		go func() {
			if req.Method == sip.REGISTER {
				defer s.registerMu.Unlock()
			}
			noRoute(tx)
		}()
	} else if legacyNoRoute != nil {
		go func() {
			if req.Method == sip.REGISTER {
				defer s.registerMu.Unlock()
			}
			legacyNoRoute(req)
		}()
	} else if req.Method == sip.REGISTER {
		s.registerMu.Unlock()
	}
	if d != nil && !createdDialog {
		d.dispatch(tx)
	}
}

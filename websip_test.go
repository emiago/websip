package websip

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
)

func testContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), 2*time.Second)
}

func registerTestClient(t *testing.T, c *Client, s *Server) {
	t.Helper()
	s.OnRegister(func(tx *Transaction) {
		if tx.TID() == "" {
			t.Errorf("REGISTER missing TID")
		}
		if tx.Request.CallID() != nil {
			t.Errorf("REGISTER should not require Call-ID")
		}
		if err := tx.Respond(200, "OK", nil); err != nil {
			t.Errorf("respond register: %v", err)
		}
	})
	ctx, cancel := testContext(t)
	defer cancel()
	if _, err := c.Register(ctx); err != nil {
		t.Fatalf("register: %v", err)
	}
}

func TestRegisterAndReady(t *testing.T) {
	clientConn, serverConn := NewMemoryConnPair()
	c := newClientWithConn(clientConn, WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
	s := NewServerWithConn(serverConn)
	s.OnRegister(func(tx *RegisterTransaction) {
		res := sip.NewResponseFromRequest(tx.Request, 200, "OK", nil)
		if err := tx.Respond(res); err != nil {
			t.Errorf("respond: %v", err)
		}
	})
	ctx, cancel := testContext(t)
	defer cancel()
	res, err := c.Register(ctx)
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("register = %v, %v", res, err)
	}
	for _, header := range []string{"Supported", "Allow", "Expires"} {
		if headerValue(res, header) == "" {
			t.Fatalf("REGISTER response missing default %s header", header)
		}
	}
	if c.State() != StateReady {
		t.Fatalf("state = %s", c.State())
	}
	if s.State() != StateReady {
		t.Fatalf("server state = %s", s.State())
	}
	_ = c.Close()
}

func TestNewClientCreatesConnectionThroughTransport(t *testing.T) {
	clientConn, serverConn := NewMemoryConnPair()
	s := NewServerWithConn(serverConn)
	s.OnRegister(func(tx *Transaction) {
		if err := tx.Respond(200, "OK", nil); err != nil {
			t.Errorf("respond: %v", err)
		}
	})
	transport := TransportFunc(func(context.Context, string) (MessageConn, error) {
		return clientConn, nil
	})
	c, err := DialClient(context.Background(), "test://endpoint",
		WithTransport(transport),
		WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := testContext(t)
	defer cancel()
	if _, err := c.Register(ctx); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
}

func TestInviteCreatesDialogAndRoutesByCallID(t *testing.T) {
	clientConn, serverConn := NewMemoryConnPair()
	c := newClientWithConn(clientConn, WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
	s := NewServerWithConn(serverConn)
	registerTestClient(t, c, s)
	serverDialog := make(chan *Dialog, 1)
	s.OnDialog(func(d *Dialog) {
		serverDialog <- d
		if err := d.Answer([]byte("answer")); err != nil {
			t.Errorf("respond: %v", err)
		}
	})
	ctx, cancel := testContext(t)
	defer cancel()
	d, res, err := c.Invite(ctx, sip.Uri{Scheme: "sip", User: "bob", Host: "example.com"}, []byte("offer"))
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("invite = %v, %v", res, err)
	}
	if d.State() != DialogEstablished {
		t.Fatalf("client dialog state = %s", d.State())
	}
	select {
	case sd := <-serverDialog:
		if sd.ID() != d.ID() || sd.State() != DialogEstablished {
			t.Fatalf("server dialog = %s, %s", sd.ID(), sd.State())
		}
	case <-ctx.Done():
		t.Fatal("server did not receive invite")
	}
	_ = c.Close()
}

func TestClientInviteWaitsThroughProvisionalResponses(t *testing.T) {
	clientConn, serverConn := NewMemoryConnPair()
	c := newClientWithConn(clientConn, WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
	s := NewServerWithConn(serverConn)
	registerTestClient(t, c, s)

	provisional := make(chan int, 2)
	c.OnProvisional(func(res *sip.Response) { provisional <- res.StatusCode })
	s.OnDialog(func(d *Dialog) {
		if err := d.Respond(100, "Trying", nil); err != nil {
			t.Errorf("respond 100: %v", err)
		}
		if err := d.Respond(180, "Ringing", nil); err != nil {
			t.Errorf("respond 180: %v", err)
		}
		if err := d.Answer([]byte("answer")); err != nil {
			t.Errorf("respond 200: %v", err)
		}
	})

	ctx, cancel := testContext(t)
	defer cancel()
	d, res, err := c.Invite(ctx, sip.Uri{Scheme: "sip", User: "bob", Host: "example.com"}, []byte("offer"))
	if err != nil {
		t.Fatalf("invite = %v", err)
	}
	if d.State() != DialogEstablished || res.StatusCode != 200 {
		t.Fatalf("invite final = state %s, status %d", d.State(), res.StatusCode)
	}
	gotProvisional := make(map[int]bool, 2)
	for range 2 {
		select {
		case got := <-provisional:
			gotProvisional[got] = true
		case <-ctx.Done():
			t.Fatal("missing provisional response")
		}
	}
	if !gotProvisional[100] || !gotProvisional[180] {
		t.Fatalf("provisional statuses = %v", gotProvisional)
	}
	_ = c.Close()
}

func TestOnDialogCleanupRejectsUnansweredInvite(t *testing.T) {
	clientConn, serverConn := NewMemoryConnPair()
	c := newClientWithConn(clientConn, WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
	s := NewServerWithConn(serverConn)
	registerTestClient(t, c, s)

	ready := make(chan *Dialog, 1)
	release := make(chan struct{})
	s.OnDialog(func(d *Dialog) {
		ready <- d
		<-release
	})

	ctx, cancel := testContext(t)
	defer cancel()
	result := make(chan struct {
		res *sip.Response
		err error
	}, 1)
	go func() {
		d, res, err := c.Invite(ctx, sip.Uri{Scheme: "sip", User: "bob", Host: "example.com"}, []byte("offer"))
		if d != nil && d.State() != DialogTerminated {
			err = errors.New("client dialog was not terminated")
		}
		result <- struct {
			res *sip.Response
			err error
		}{res, err}
	}()

	select {
	case <-ready:
		close(release)
	case <-ctx.Done():
		t.Fatal("server did not receive INVITE")
	}
	select {
	case got := <-result:
		if got.err != nil || got.res == nil || got.res.StatusCode != 480 {
			t.Fatalf("Invite = %v, %v; want 480", got.res, got.err)
		}
	case <-ctx.Done():
		t.Fatal("unanswered INVITE was not rejected")
	}
	_ = c.Close()
}

func TestOnDialogCleanupSendsByeAfterAnswer(t *testing.T) {
	clientConn, serverConn := NewMemoryConnPair()
	clientUA, err := NewUA(clientConn, WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(clientUA)
	if err != nil {
		t.Fatal(err)
	}
	clientServer, err := NewServer(clientUA)
	if err != nil {
		t.Fatal(err)
	}
	s := NewServerWithConn(serverConn)
	registerTestClient(t, c, s)
	byeReceived := make(chan struct{}, 1)
	clientServer.OnBye(func(tx *Transaction) {
		byeReceived <- struct{}{}
		_ = tx.Respond(200, "OK", nil)
	})
	s.OnDialog(func(d *Dialog) {
		if err := d.Answer([]byte("answer")); err != nil {
			t.Errorf("answer: %v", err)
		}
	})

	ctx, cancel := testContext(t)
	defer cancel()
	if _, _, err := c.Invite(ctx, sip.Uri{Scheme: "sip", User: "bob", Host: "example.com"}, []byte("offer")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-byeReceived:
	case <-ctx.Done():
		t.Fatal("server did not send automatic BYE")
	}
	_ = c.Close()
}

func TestRequestsWithDifferentCallIDsCanBeInFlight(t *testing.T) {
	clientConn, serverConn := NewMemoryConnPair()
	c := newClientWithConn(clientConn, WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
	s := NewServerWithConn(serverConn)
	registerTestClient(t, c, s)
	s.OnRequest(sip.INFO, func(tx *Transaction) {
		if err := tx.Respond(200, "OK", nil); err != nil {
			t.Errorf("respond: %v", err)
		}
	})
	ctx, cancel := testContext(t)
	defer cancel()
	first := sip.NewRequest(sip.INFO, sip.Uri{Scheme: "sip", Host: "example.com"})
	second := sip.NewRequest(sip.INFO, sip.Uri{Scheme: "sip", Host: "example.com"})
	ensureRequestIdentity(first, "first", 1)
	ensureRequestIdentity(second, "second", 1)
	results := make(chan error, 2)
	go func() { _, err := c.Do(ctx, first); results <- err }()
	go func() { _, err := c.Do(ctx, second); results <- err }()
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	_ = c.Close()
}

func TestUserAgentHandlesAndDialogRequests(t *testing.T) {
	clientConn, serverConn := NewMemoryConnPair()
	clientUA, err := NewUA(clientConn, WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(clientUA)
	if err != nil {
		t.Fatal(err)
	}
	serverUA, err := NewUA(serverConn)
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer(serverUA)
	if err != nil {
		t.Fatal(err)
	}
	server.OnRegister(func(tx *Transaction) {
		_ = tx.Respond(200, "OK", nil)
	})
	server.OnDialog(func(d *Dialog) {
		_ = d.Respond(200, "OK", nil)
	})
	ackReceived := make(chan struct{}, 1)
	byeReceived := make(chan struct{}, 1)
	server.OnAck(func(req *sip.Request) { ackReceived <- struct{}{} })
	server.OnBye(func(tx *Transaction) {
		byeReceived <- struct{}{}
		_ = tx.Respond(200, "OK", nil)
	})

	ctx, cancel := testContext(t)
	defer cancel()
	if _, err := client.Register(ctx); err != nil {
		t.Fatal(err)
	}
	d, _, err := client.Invite(ctx, sip.Uri{Scheme: "sip", User: "bob", Host: "example.com"}, []byte("offer"))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ackReceived:
	case <-ctx.Done():
		t.Fatal("server did not receive ACK")
	}
	if _, err := d.Bye(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-byeReceived:
	case <-ctx.Done():
		t.Fatal("server did not receive BYE")
	}
	_ = client.Close()
}

func TestUnsupportedMethodsAreRejected(t *testing.T) {
	clientConn, serverConn := NewMemoryConnPair()
	c := newClientWithConn(clientConn, WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
	s := NewServerWithConn(serverConn)
	registerTestClient(t, c, s)

	req := sip.NewRequest(sip.MESSAGE, sip.Uri{Scheme: "sip", Host: "example.com"})
	ensureRequestIdentity(req, "unsupported", 1)
	_, err := c.Do(context.Background(), req)
	if !errors.Is(err, ErrUnsupportedMethod) {
		t.Fatalf("Do(MESSAGE) error = %v, want ErrUnsupportedMethod", err)
	}
	if got := s.RegisteredMethods(); len(got) != 1 || got[0] != sip.REGISTER.String() {
		t.Fatalf("registered methods = %v", got)
	}
	_ = c.Close()
}

# WebSIP

WebSIP is a dialog-first SIP/2.0 profile for WebSocket transports. It uses
`github.com/emiago/sipgo/sip` for parsing and serialization, but intentionally
does not use sipgo's RFC 3261 transaction layer. Requests and responses are
correlated by UUID-style `TID`; `Call-ID` selects the dialog.

The package includes a small adapter for `nhooyr.io/websocket`, while the
`MessageConn` interface remains available for other WebSocket libraries.


**NOTE**: **This is AI assisted built and it needs more review and carefull crafting before going 1.0**

## Run a real two-process example

The example starts a plain WebSocket WebSIP server in one terminal and a client in another.
It demonstrates REGISTER, OAuth-style bearer request authentication, INVITE with an SDP-like
body, a 200 response, and BYE. It is a signaling example; a browser WebRTC
client would replace the sample SDP with `RTCPeerConnection` offer/answer data.

Terminal 1:

```sh
go run ./examples/server
```

Terminal 2:

```sh
go run ./examples/client -host localhost:8080 -token demo-token
```

The complete programs are [examples/server/main.go](examples/server/main.go)
and [examples/client/main.go](examples/client/main.go). The server example
accepts the demonstration token from `-token` and validates it on both REGISTER
and INVITE; production code should use WSS and validate the bearer token,
Origin, authorized identities, and requested destination.

## Package model

The sipgo-shaped path creates one UA with a pooled dialer, then attaches a
client role handle. The dialer opens one connection per destination host when
the first request needs it and keeps it until `ua.Close()`:

```go
ua, err := websip.NewUA(websip.NewWebSocketDialer(),
	websip.WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: "example.com"}))
if err != nil {
	log.Fatal(err)
}
client, err := websip.NewClient(ua)
if err != nil {
	log.Fatal(err)
}
if _, err := client.Register(ctx, websip.WithBearerToken(token)); err != nil {
	log.Fatal(err)
}
dialog, _, err := client.Invite(ctx,
	sip.Uri{Scheme: "sip", User: "bob", Host: "example.com"},
	offer,
	websip.WithBearerToken(token),
)
```

`Client.Invite` requires a non-empty SDP offer and sets `Content-Type:
application/sdp` automatically. An incoming server dialog can answer with
`dialog.Answer(sdp)`, which sends `200 OK` with the SDP answer.

`Server.OnRegister` receives a `RegisterTransaction`. Its `Respond(res)` method
matches sipgo's `ServerTransaction` API and automatically includes the standard
WebSIP `Supported`, `Allow`, and `Expires` response headers. For a concise
no-body response, use `RespondStatus(200, "OK")`; custom headers, such as
`WWW-Authenticate` for a challenge, can be added to the response before
calling `Respond`.

For an HTTP WebSocket endpoint, create one server handle, install its handlers,
and mount `server.ServeHTTP` on your `http.ServeMux`. The standard
`http.Server` remains responsible for listening, TLS, timeouts, and shutdown:

```go
ua, _ := websip.NewUA(nil)
server, _ := websip.NewServer(ua)
server.OnRegister(handleRegister(server))
server.OnDialog(handleDialog)

mux := http.NewServeMux()
mux.Handle("/websip", http.HandlerFunc(server.ServeHTTP))
httpServer := &http.Server{Addr: ":8080", Handler: mux}
log.Fatal(httpServer.ListenAndServe())
```

For an already accepted custom message connection, pass it to `NewUA` and
attach `NewServer(ua)`. `server.OnDialog` is the high-level INVITE lifecycle
hook and is intentionally blocking: keep the callback alive while the call is
active, commonly with `<-dialog.Context().Done()`. When the callback returns,
the server automatically calls `dialog.Hangup`; an unanswered INVITE receives
`480 Temporarily Unavailable`, while an established dialog receives `BYE`.
`OnAck`, `OnBye`, `OnCancel`, and `OnRequest(method, handler)` receive a
`*Transaction`; inspect `tx.Request` and respond with `tx.Respond`. Dialogs
expose `Do`, `WriteRequest`, `Ack`, `Bye`, and `Hangup` for explicit lifecycle
control.

For local diagnostics, wrap any `MessageConn` with `NewSIPTracer(conn)`. It
parses and dumps inbound and outbound SIP messages to stderr (or to an assigned
`SIPTracer.Writer`) before the connection is passed to the UA.

`Client` is strictly the outgoing/UAC handle. It never consumes incoming
requests or creates incoming dialogs. If one UA must both place and receive
calls, attach both `NewClient(ua)` and `NewServer(ua)` to that UA.

The v1 method profile is REGISTER, INVITE, ACK, CANCEL, BYE, UPDATE, INFO, and
OPTIONS. PUBLISH, PRACK, NOTIFY, SUBSCRIBE, REFER, and MESSAGE are intentionally
outside WebSIP.

`DialClient` is retained as a compatibility convenience; new code should create
the UA and dialer explicitly. `NewClientWithConn`, `NewServerWithConn`, and
`NewEndpoint` remain available as low-level escape hatches for custom
transports, proxies, and tests.

```text
Client / Server
       |
       +-- MessageConn
              |
              +-- WebSocketConn (nhooyr.io/websocket)
              +-- application-defined adapter
```

`NewMemoryConnPair` is intentionally reserved for unit tests. Protocol scope,
state machines, WebRTC profiles, discovery, and ordinary SIP gateway behavior
are documented in [PROTOCOL.md](PROTOCOL.md), [STATE_MACHINES.md](STATE_MACHINES.md),
and [ARCHITECTURE.md](ARCHITECTURE.md).

# WebSIP

WebSIP is a dialog-first SIP/2.0 profile for WebSocket transports. It uses
`github.com/emiago/sipgo/sip` for parsing and serialization, but intentionally
does not use sipgo's RFC 3261 transaction layer. Requests and responses are
correlated by UUID-style `TID`; `Call-ID` selects the dialog.

The package includes a small adapter for `nhooyr.io/websocket`, while the
`MessageConn` interface remains available for other WebSocket libraries.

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
accepts the demonstration token; production code should use WSS and validate
the bearer token, Origin, authorized identities, and requested destination.

## Package model

The sipgo-shaped path creates one UA with a pooled transport, then attaches a
client role handle. The client opens one connection per destination host when
the first request needs it and keeps it until `ua.Close()`:

```go
ua, err := websip.NewUA(websip.NewWebSocketTransport(),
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
	websip.WithBearerToken(token),
	websip.WithBody("application/sdp", offer))
```

For an HTTP WebSocket endpoint, mount `NewServerHandler` on an `http.ServeMux`.
The handler upgrades each request and creates one `UA` and `Server` per WebSIP
connection; the standard `http.Server` remains responsible for listening, TLS,
timeouts, and shutdown:

```go
handler := websip.NewServerHandler(func(server *websip.Server, r *http.Request) {
	server.OnRegister(handleRegister(server))
	server.OnDialog(handleDialog)
})

mux := http.NewServeMux()
mux.Handle("/websip", handler)
httpServer := &http.Server{Addr: ":8080", Handler: mux}
log.Fatal(httpServer.ListenAndServe())
```

For a minimal standalone endpoint, `server.ListenAndServe(":8080")` accepts
connections into that same server handle. This is optional: the handle can be
used first for outbound REGISTER/INVITE and later started as a listener. The
equivalent per-connection convenience is `handler.ListenAndServe(":8080")`.

For an already accepted custom message connection, wrap it in `NewUAWithConn` and
attach `NewServer(ua)`. `server.OnDialog` is the high-level INVITE hook;
`OnAck`, `OnBye`, `OnCancel`, and `OnRequest(method, handler)` remain available
for request-oriented applications. Dialogs expose `Do`, `WriteRequest`, `Ack`,
and `Bye` for subsequent requests.

`Client` is strictly the outgoing/UAC handle. It never consumes incoming
requests or creates incoming dialogs. If one UA must both place and receive
calls, attach both `NewClient(ua)` and `NewServer(ua)` to that UA.

The v1 method profile is REGISTER, INVITE, ACK, CANCEL, BYE, UPDATE, INFO, and
OPTIONS. PUBLISH, PRACK, NOTIFY, SUBSCRIBE, REFER, and MESSAGE are intentionally
outside WebSIP.

`DialClient` is retained as a compatibility convenience; new code should create
the UA and transport explicitly. `NewClientWithConn`, `NewServerWithConn`, and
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

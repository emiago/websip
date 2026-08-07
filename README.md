# WebSIP

WebSIP is a small dialog-first SIP/2.0 profile for WebSocket transports. The
Go package uses `github.com/emiago/sipgo/sip` for parsing and serialization,
but deliberately does not use sipgo's RFC 3261 transaction layer. Requests and
responses are correlated by `Call-ID`, CSeq number, and CSeq method.

The transport is supplied by the application through `MessageConn`; a WebSocket
adapter can therefore use any WebSocket implementation without coupling this
package to one library.

```go
clientConn, serverConn := websip.NewMemoryConnPair() // use a WebSocket adapter in production
client := websip.NewClient(clientConn)
server := websip.NewServer(serverConn)

server.OnRegister(func(req *sip.Request) {
	// Validate Authorization: Bearer and apply discovery policy here.
	_ = server.Respond(req, 200, "OK", nil)
})
server.OnInvite(func(dialog *websip.ServerDialog) {
	// Inspect dialog.InitialRequest() through your application handler and create
	// the WebRTC offer/answer. The body is carried as ordinary SIP MIME data.
	_ = dialog.Respond(200, "OK", []byte("answer"))
})

ctx := context.Background()
_, _ = client.Register(ctx, sip.NewRequest(sip.REGISTER,
	sip.Uri{Scheme: "sip", Host: "example.com"}))

invite := sip.NewRequest(sip.INVITE,
	sip.Uri{Scheme: "sip", User: "bob", Host: "example.com"})
dialog, _, _ := client.Invite(ctx, invite)
_, _ = dialog.Bye(ctx, invite.Recipient)
```

`NewMemoryConnPair` is intended for tests and examples. Production code should
wrap its WebSocket library with the three `MessageConn` methods. See
[PROTOCOL.md](PROTOCOL.md) and [STATE_MACHINES.md](STATE_MACHINES.md) for the
wire profile and lifecycle rules.

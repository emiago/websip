# WebSIP

WebSIP is a dialog-first SIP/2.0 profile for WebSocket transports. It uses
`github.com/emiago/sipgo/sip` for parsing and serialization, but intentionally
does not use sipgo's RFC 3261 transaction layer. Requests and responses are
correlated by UUID-style `TID`; `Call-ID` selects the dialog.

The package includes a small adapter for `nhooyr.io/websocket`, while the
`MessageConn` interface remains available for other WebSocket libraries.

## Run a real two-process example

The example starts a plain WebSocket WebSIP server in one terminal and a client in another.
It demonstrates REGISTER, OAuth-style bearer transport, INVITE with an SDP-like
body, a 200 response, and BYE. It is a signaling example; a browser WebRTC
client would replace the sample SDP with `RTCPeerConnection` offer/answer data.

Terminal 1:

```sh
go run ./examples/server
```

Terminal 2:

```sh
go run ./examples/client -url ws://localhost:8080/websip -token demo-token
```

The complete programs are [examples/server/main.go](examples/server/main.go)
and [examples/client/main.go](examples/client/main.go). The server example
accepts the demonstration token; production code should use WSS and validate
the bearer token, Origin, authorized identities, and requested destination.

## Package model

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

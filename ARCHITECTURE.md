# WebSIP architecture and interoperability

> **Status:** design companion to the WebSIP v1 draft.

This document explains where WebSIP fits, what it deliberately does not
implement, and how it connects to ordinary SIP infrastructure. The normative
wire format is defined in [PROTOCOL.md](PROTOCOL.md); lifecycle behavior is
defined in [STATE_MACHINES.md](STATE_MACHINES.md).

## 1. Scope and positioning

WebSIP is a small, authenticated, dialog-oriented signaling protocol for:

- browser or service clients connecting to a WebSIP server;
- optional WebSIP server-to-server connections; and
- WebRTC session setup, especially audio.

WebSIP uses SIP/2.0 request and response syntax and SIP header names where
they are useful. It does **not** claim to be a full RFC 3261 implementation.
Its value is a smaller behavioral profile:

- WebSocket provides reliable, ordered message delivery;
- `Call-ID` selects a dialog/session;
- UUID-style `TID` correlates one request with its responses;
- there is no `Via` routing layer in WebSIP;
- there are no SIP retransmission, ACK, or transaction timers;
- v1 does not fork calls; and
- registration is scoped to one authenticated WebSocket connection.

The primary deployment is client-to-server. A normal SIP gateway is a separate
boundary component, not a requirement imposed on every WebSIP implementation.

The Go package follows sipgo's handle split without importing its full
transaction or transport layers:

```text
Dialer / MessageConn
        |
        +-- UA (pooled connections, parser, TID dispatcher)
                +-- Client (REGISTER, INVITE, outgoing Dialog)
                +-- Server (OnDialog, request handlers, dialog mux)
```

`Dialer` creates or reuses `MessageConn`; `Endpoint` is the SIP parser and
transaction mux over one established connection. `NewClient(ua)` and
`NewServer(ua)` attach role handles to an existing UA.
`DialClient` and `NewServerWithConn` are convenience constructors. The shared
UA permits both role handles on pooled connections for B2BUA-style code: Client is
the outgoing/UAC side, while Server owns incoming request and dialog routing.
Applications that need full control can use `UA.OnRequest` for raw parsing and
the request-bound `Transaction` for correlated responses.

## 2. Relationship to SIP over WebSocket

[RFC 7118](https://www.rfc-editor.org/rfc/rfc7118) already defines carrying
full SIP over WebSocket using the `sip` WebSocket subprotocol. Full SIP over
WebSocket still follows ordinary SIP transaction and dialog procedures.

WebSIP therefore needs a distinct WebSocket subprotocol token, currently
`websip.v1`. It must not be presented as interchangeable with RFC 7118 SIP
over WebSocket. A SIP parser can parse many WebSIP messages, but a normal SIP
stack may reject them because Via, branch, tags, ACK behavior, or other SIP
semantics are intentionally absent.

The project should describe WebSIP as **SIP-shaped signaling for WebRTC**, not
as a replacement transport profile for full SIP.

## 3. Deployment topologies

### 3.1 Client to WebSIP server

```text
Browser/service -- WS or WSS + websip.v1 --> WebSIP edge server
```

The client establishes a WebSocket, authenticates with `REGISTER`, and then
sends or receives multiple dialogs on the same connection. WSS is recommended
for production because bearer tokens and signaling bodies otherwise travel
without transport confidentiality. The server binds the OAuth principal to
authorized SIP identities and the connection flow.

### 3.2 WebSIP server to WebSIP server

```text
WebSIP server A -- WS or WSS + websip.v1 --> WebSIP server B
```

This can use the same `Client` and `Server` primitives. Server-to-server
connections should normally use mTLS and audience-restricted OAuth client
credentials. They need explicit routing and authorization policy, but do not
need a second signaling protocol.

Server-to-server operation is optional for v1. A deployment may instead
terminate WebSIP at one edge and use ordinary SIP beyond it.

### 3.3 WebSIP to ordinary SIP

```text
WebSIP client -- WebSIP --> stateful gateway/B2BUA -- SIP --> SIP network
```

The gateway is stateful because the two sides have different identifiers and
state machines:

| WebSIP | SIP gateway state | Ordinary SIP |
| --- | --- | --- |
| `Call-ID` | WebSIP dialog key | SIP Call-ID plus local/remote tags |
| `TID` | WebSIP request key | SIP Via branch and method |
| no Via | generated Via | required for SIP transaction routing |
| no ACK requirement | synthesized/consumed ACK | SIP ACK procedures |
| Call-ID CANCEL lookup | pending INVITE mapping | SIP CANCEL branch matching |

For ordinary requests, a gateway may derive a SIP branch from a WebSIP TID:

```text
branch = z9hG4bK-websip-<TID>
```

`z9hG4bK` is the SIP magic cookie. The WebSIP TID should remain a plain UUID;
the gateway should maintain an explicit mapping even when the branch is
derivable. CANCEL is a special case: SIP CANCEL uses the original INVITE
transaction branch, while WebSIP CANCEL has its own TID.

The gateway must also add or manage SIP Max-Forwards, Contact, tags, routing,
authentication, provisional response behavior, ACK, and SIP timers. This is a
small gateway for a basic one-to-one call, but it is not a stateless header
rewrite.

## 4. Connection discovery and registration

REGISTER authenticates and discovers the logical connection after WebSocket is
established. It does not itself tell a browser how to find the WebSocket endpoint.
That initial endpoint may be deployment configuration or a future HTTPS
discovery resource such as:

```text
https://example.com/.well-known/websip
```

An eventual discovery response may advertise:

- WebSocket endpoint;
- supported WebSIP versions;
- OAuth issuer and audience;
- authorized identity realm; and
- available media or signaling profiles.

The REGISTER response should expose connection capabilities with normal SIP
headers where possible:

```text
Supported: websip.v1,webrtc,trickle-ice
Allow: INVITE,CANCEL,BYE,UPDATE,INFO
Expires: 900
```

Deployments needing richer discovery may use an optional JSON body with a
profile-specific MIME type such as
`application/websip-discovery+json`. The base protocol does not require JSON.

The server must not trust `From` solely because it appears in a request. It
should bind:

```text
OAuth principal -> authorized SIP identities -> WebSocket connection
```

and reject calls using identities outside that binding. Browser bearer tokens
should be sent over WSS. RFC 8898 provides the relevant token-based SIP
authorization model: [RFC 8898](https://www.rfc-editor.org/rfc/rfc8898).

## 5. Capability and media negotiation

The v1 call core should remain small:

- `REGISTER`;
- `INVITE`;
- `CANCEL`;
- `BYE`.

`UPDATE` and `INFO` are extensions, not assumptions every endpoint must
support. `Supported`, `Require`, and `Allow` provide enough negotiation for
the first version.

The WebRTC profile needs explicit offer/answer rules:

1. the initial SDP offer is carried in `INVITE`;
2. the normal answer is carried in `200 OK`;
3. early media and `183` answers are optional and must be advertised;
4. subsequent offer/answer changes use `UPDATE` or a defined re-INVITE profile;
5. simultaneous updates are rejected with a defined glare response; and
6. ICE restart and end-of-candidates behavior are specified.

For trickle ICE, WebSIP can reuse the bodies and concepts from RFC 8840 while
removing SIP-specific transaction requirements. RFC 8840 uses capability
signaling and INFO bodies for incremental candidates:
[RFC 8840](https://www.rfc-editor.org/rfc/rfc8840).

The Go library should treat SDP and ICE bodies as opaque bytes. The JavaScript
library owns `RTCPeerConnection`, SDP generation, and media tracks.

## 6. Connection and dialog lifecycle requirements

The following are protocol concerns rather than implementation conveniences:

- WebSocket ping/pong or an equivalent liveness policy;
- REGISTER expiry and refresh timing;
- behavior when refresh fails;
- immediate local dialog termination on connection close;
- maximum message and header sizes;
- maximum dialogs per connection;
- invitation and registration rate limits; and
- backpressure behavior when application handlers are slow.

WebSocket reliability removes retransmission work, but it does not provide
application liveness, authorization expiry, overload handling, or reconnection
semantics.

Reconnection/resumption is intentionally deferred. A new connection performs a
new REGISTER and starts with no dialogs.

## 7. Error and duplicate handling

The profile should standardize at least these outcomes:

| Status | WebSIP meaning |
| --- | --- |
| 400 | malformed message or missing required profile header |
| 401 | authentication challenge |
| 403 | identity or policy denied |
| 404 | destination unavailable |
| 409 | Call-ID conflict or cancellation race |
| 413 | message/body too large |
| 415 | unsupported media type |
| 481 | unknown or terminated dialog |
| 491 | overlapping command/glare |
| 501 | unsupported method or profile |
| 503 | overloaded or unavailable service |

TID should be unique per request. Implementations should define behavior for
duplicate TIDs, stale responses, unknown TIDs, repeated Call-IDs, and requests
arriving after dialog termination. A reliable WebSocket normally prevents
network duplication, but retries, gateways, and reconnecting applications can
still produce duplicates.

## 8. CANCEL behavior

V1 permits only one pending INVITE for a Call-ID. Therefore CANCEL carries its
own TID for its response, while the receiver uses Call-ID to locate the pending
INVITE:

```text
CANCEL Call-ID A -> 200 OK (CANCEL TID)
INVITE Call-ID A -> 487 Request Terminated (INVITE TID)
```

If the INVITE is accepted first, the CANCEL receives a conflict response and
the caller may terminate the established dialog with BYE. The decision must
be serialized inside the dialog state machine.

## 9. v1 boundary

### Required for a useful v1

- WebSocket subprotocol negotiation;
- REGISTER with OAuth bearer authentication;
- authorized identity binding;
- UUID-style TID request/response correlation;
- Call-ID dialog multiplexing;
- INVITE, CANCEL, and BYE;
- SDP offer/answer for audio;
- connection close and registration expiry behavior;
- message limits and standard error responses.

### Reasonable v1 extensions

- UPDATE for renegotiation;
- INFO for trickle ICE;
- capability headers;
- server-to-server WebSocket connections;
- optional discovery endpoint.

### Gateway-only concerns and methods outside the profile

- Via and branch generation;
- SIP retransmission and transaction timers;
- SIP ACK behavior;
- SIP dialog tags;
- SIP Digest authentication;
- SIP routing and Record-Route;
- SIP forking;
- REFER, SUBSCRIBE, NOTIFY, PUBLISH, PRACK, MESSAGE, and presence are outside
  the WebSIP v1 method profile. A gateway may translate them on the ordinary
  SIP side, but WebSIP endpoints do not advertise or route them.

Keeping these gateway-only prevents WebSIP from growing back into full SIP.

## 10. Current implementation gaps

The current Go library establishes the parser, connection dispatcher, TID
correlation, registration state, dialog objects, a concrete nhooyr WebSocket
adapter, client-side request builders, a small internal TID transaction layer,
and a test transport. Before it should claim v1 wire conformance, it still
needs:

- additional WebSocket adapter options and production policy hooks;
- mandatory-header and state validation for inbound messages;
- automatic CANCEL state handling and the INVITE `487` race;
- capability and registration-discovery APIs;
- configurable message/header limits;
- liveness and registration refresh helpers; and
- a separate SIP gateway package.

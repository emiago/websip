# WebSIP v1 dialog-first state machines

This document defines the simplified state model. It intentionally does not
implement SIP's independent transaction layer. WebSocket messages are ordered
and reliable, so WebSIP multiplexes dialogs by `Call-ID`.

Deployment topology, discovery, WebRTC profiles, SIP gateway mapping, and the
v1 boundary are defined in [ARCHITECTURE.md](ARCHITECTURE.md).

## Core rules

- `Call-ID` is the dialog/session key on one connection.
- A response matches the opaque `TID` echoed by the peer.
- `TID` is a UUID-style value generated per request. It replaces the
  correlation role of the SIP `Via` branch without requiring a `Via` header.
- Each direction of a dialog has at most one outstanding command that requires
  a response.
- Different `Call-ID` values can progress concurrently on one WebSocket.
- A failed WebSocket terminates its registration and all dialogs in v1.
- This is SIP/2.0 syntax with a simplified WebSIP interaction model; a full
  RFC 3261 transaction engine requires an adapter.

## Connection state

```text
CONNECTING -> REGISTERING -> READY -> CLOSING -> CLOSED
```

| State | Behavior |
| --- | --- |
| `CONNECTING` | WebSocket is open but unauthenticated. Only `REGISTER` is accepted. |
| `REGISTERING` | One `REGISTER` exchange, including a possible OAuth `401` challenge, is in progress. |
| `READY` | The connection may carry any number of inbound and outbound dialogs. |
| `CLOSING` | No new dialogs are accepted; existing dialogs are drained or terminated according to local policy. |
| `CLOSED` | Registration and all local dialog state are removed. |

`REGISTER` is connection-scoped. Only one registration exchange may be in
flight on a connection. A successful registration binds the OAuth principal,
authorized SIP identities, and active WebSocket flow. Registration refreshes
are serialized on the same connection.

```text
REGISTER sip:example.com SIP/2.0
From: <sip:alice@example.com>
To: <sip:alice@example.com>
TID: 550e8400-e29b-41d4-a716-446655440000
CSeq: 1 REGISTER
Authorization: Bearer eyJ...
```

The response is matched by the registration `TID`; Call-ID is not needed for
registration correlation. `Authorization: Bearer` follows RFC
8898. There is no custom `AUTH` method.

## Dialog state

```text
NEW
 | send INVITE                 | receive INVITE
 v                             v
OUTGOING_PENDING           INCOMING_PENDING
 | 2xx                       | accept 2xx
 | 4xx-6xx                   | reject 4xx/6xx
 v                           v
ESTABLISHED  <------------  ESTABLISHED
      |
      | BYE or connection close
      v
TERMINATING -> TERMINATED
```

### `NEW`

The application has allocated a local call object but has not sent or received
an `INVITE`. The library assigns or validates a globally unique `Call-ID`.

### `OUTGOING_PENDING`

The local endpoint has sent `INVITE`. Optional `180 Ringing` progress may be
delivered, but it does not create another required state.

- `200 OK` transitions directly to `ESTABLISHED`.
- `4xx`, `5xx`, or `6xx` transitions to `TERMINATED`.
- `CANCEL` is allowed while pending.

### `INCOMING_PENDING`

The connection received an `INVITE` for a new `Call-ID`. The application gets
an incoming-call event and chooses accept or reject.

- Accept sends `200 OK` and transitions to `ESTABLISHED`.
- Reject sends a final error and transitions to `TERMINATED`.
- The application may cancel before accepting.
- `Server.OnDialog` treats handler return as lifecycle completion. If no 2xx
  was sent, the library sends `480 Temporarily Unavailable`; otherwise it sends
  BYE and waits for its final response.

### `ESTABLISHED`

The session is connected. `BYE` terminates it. Optional `UPDATE` and `INFO`
messages are serialized per direction. WebSIP v1 does not require `ACK` or an
ACK timer; a SIP gateway may synthesize or consume ACK when interoperating with
an RFC 3261 endpoint.

### `TERMINATING` and `TERMINATED`

`BYE` or `CANCEL` puts the dialog into `TERMINATING` until its final response
arrives. The dialog then becomes `TERMINATED`; no further dialog messages are
accepted. A connection close moves every non-terminal dialog directly to
`TERMINATED`.

## Command correlation

For a dialog with `Call-ID = A`:

```text
INVITE  A / TID i1 / CSeq 1  ->  180 / TID i1  ->  200 / TID i1
CANCEL  A / TID c1 / CSeq 2  ->  200 / TID c1
BYE     A / TID b1 / CSeq 3  ->  200 / TID b1
```

The receiver keeps the pending command for each direction. A response with an
unknown `TID`, unexpected CSeq, or wrong method is rejected as an invalid
request/response message. An incoming dialog request uses Call-ID to select the
session. Since WebSocket is reliable, the sender does not retransmit.

The application deadline for an unanswered invitation may be represented by
the normal `Expires` header. It is the only required call timer. There are no
SIP retransmission, ACK, or transaction timers in this profile.

## Cancellation race

There can be only one pending `INVITE` for a `Call-ID`, so `CANCEL` needs no
related TID. The CANCEL carries its own TID for its own response, while the
receiver uses Call-ID to locate the pending INVITE:

- If the server commits cancellation first, `CANCEL` receives `200 OK` and the
  invitation receives `487 Request Terminated`.
- If acceptance commits first, `CANCEL` receives `409 Conflict`; the caller
  can send `BYE` after observing the accepted call.
- The server serializes this decision within the dialog state machine.

## Multiplexing

```text
READY connection
  +-- Call-ID A -> ESTABLISHED
  +-- Call-ID B -> OUTGOING_PENDING
  +-- Call-ID C -> INCOMING_PENDING
  +-- Call-ID D -> ESTABLISHED
```

A repeated active `Call-ID` on one connection is rejected. A `Call-ID` is
scoped to one dialog leg:

- A stateless proxy preserves the same `Call-ID` end-to-end.
- A B2BUA creates a fresh `Call-ID` for each outbound leg and maintains a
  mapping between its local dialog state machines.

## Proxy and B2BUA boundaries

A stateless proxy forwards messages without retaining dialog or transaction
state. It still retains the active WebSocket flow association needed to return
messages to a browser. It does not fork calls in v1.

A stateful B2BUA terminates an inbound dialog and originates a new outbound
dialog. Each leg has independent `Call-ID`, CSeq, and dialog state. Cross-leg
correlation is an internal implementation concern, not part of dialog
matching.

## Library API consequences

The Go and TypeScript libraries should expose a `Connection` with a map of
`Call-ID` to `Call` objects. They should not expose a transaction object.

Recommended operations are:

- `Register` / connection readiness;
- `Invite` returning a local `Call`;
- incoming-call event with `Accept` and `Reject`;
- `Cancel` while pending;
- `Bye` while established; and
- optional `Update` and `Info` operations serialized per direction.

The parser may still preserve optional SIP headers such as `Via`, tags, and
Contact for gateways, but the WebSIP state machine does not use them for
demultiplexing.

# Multiplayer networking

## Runtime model

The multiplayer room runs in one authoritative Daphne/ASGI process. Django's session middleware authenticates the WebSocket handshake. `AllowedHostsOriginValidator` checks the request origin. A browser using an HTTPS page selects WSS; production TLS termination must be provided by the hosting ingress.

Room membership, player positions, movement validation, event sequencing, and WebSocket fanout live in process memory. The app does not use Redis Channels groups for movement. One process is a correctness requirement: do not start multiple Daphne workers or replicas until room ownership and cross-server routing are designed.

The server accepts up to 100 active players across at most 20 rooms, with at most 100 players in a room. Up to 120 active plus pending sockets may be held while joins are validated. A room ID is 1–32 ASCII letters, digits, underscores, or hyphens. The current browser joins the `forest` room.

## Protocol

The authenticated browser sends a join request after the WebSocket opens:

```json
{"type":"join","room_id":"forest","display_name":"Forest Fox"}
```

The Django session supplies authentication. The server validates the room ID and display name, then generates the player ID, session ID, and spawn position. IDs and coordinates in a join payload are rejected. Display names are limited to 32 printable characters and are rendered as text in the browser.

The join response contains a versioned snapshot:

```json
{"type":"joined","room_id":"forest","self_id":"…","session_id":"…","sequence":1,"players":[],"toy":{"x":50,"y":50,"vx":0,"vy":0},"goal":{"x":85,"y":85,"radius":7.5}}
```

Room state changes receive a monotonically increasing room sequence. The global state lock serializes membership changes, snapshot creation, and event enqueueing. A new connection receives its snapshot before later room events, so it can apply events with higher sequence numbers without missing the transition between snapshot and live updates.

Movement input is relative, never an asserted position:

```json
{"type":"move","dx":1,"dy":0,"sequence":1}
```

The server accepts only cardinal or diagonal unit directions, requires increasing per-session input sequences, limits movement to one accepted update every 50 ms, normalizes diagonal movement, caps elapsed movement time at 100 ms, and calculates coordinates at 20 map units per second. Positions are clamped to the 0–100 map bounds. The browser sends no more than 20 movement inputs per second and interpolates remote samples with a 100 ms buffer and at most 100 ms of extrapolation. These browser calculations only affect rendering.

Each room also has one shared acorn toy, initialized at the center, and a goal near the lower-right corner. Accepted player movement that reaches the toy can push it in the movement direction. The server advances it at 20 Hz, applies friction, and bounces it off the play-area edges. The server tracks the last player to push it. When the acorn touches the goal, the room receives a `Server` chat message naming that player, followed by a sequenced `toy_reset` event that returns it to the center. `toy_moved` events carry the room sequence, server timestamp, position, and velocity; clients interpolate these states for rendering. Pending toy updates are coalesced in the bounded outbound queue. Toy state is transient: it resets when the room empties or the server restarts, and is not stored in Redis.

The client sends an application heartbeat every 2 seconds. The server uses its monotonic clock and removes sessions after 15 seconds without valid activity. Chat messages are limited to 300 characters and five messages per player per 10 seconds. Chat identity and display name always come from the active server-side session. Inbound text frames are limited to 4 KiB and message fields are checked against each message type.

For an explicit leave, the client sends `{"type":"leave"}` and waits up to 500 ms for `leave_ack`. Disconnect, timeout, overload, and leave all use the same idempotent cleanup path. Redis deletes are atomic and session-checked. A stale session cannot remove a newer session.

## Redis and failure policy

Redis is accessed directly by a background persistence worker. It stores one versioned player record per player ID with a 20-second TTL. Heartbeats refresh presence; movement, avatar, and lifecycle changes mark the latest state dirty. The worker batches updates once per second, coalesces queued state by player, and uses Lua checks for session generation and state version. Presence deletion leaves a short-lived session tombstone so a delayed update cannot resurrect a departed session.

Gameplay continues from authoritative in-memory state during a Redis interruption. Persistence retries use exponential backoff capped at 15 seconds. The worker's dirty-state map is bounded at 1,024 player records; newer state replaces older queued state. If the queue fills, excess records are dropped and the health endpoint reports the dropped count. Redis TTL remains a presence safeguard, not the mechanism that removes players from the room.

The health endpoint is `/healthz/`. It reports active players and sockets, room count, total and largest outbound queue, pending and dropped persistence updates, Redis failures, and cumulative slow-client disconnects. It remains a liveness endpoint during a Redis outage; `status: degraded` means state synchronization is failing while in-memory gameplay continues.

## Reconnection and restart behavior

Only one active connection per authenticated account is allowed. A new connection for an account with an active session replaces that session, generates a new session ID, retains the player ID, and preserves position when it rejoins the same room. Unexpected disconnects retain a bounded in-memory recovery reservation for 30 seconds. A reconnect in that window gets a new session ID and can resume the prior player ID and position.

After the 30-second window, or after a game-server process restart, the player receives a new ID and spawn position. Redis records are not used to reconstruct a running game world. Old presence expires by TTL. This is the selected restart policy; persisted positions are for latest-state visibility and operational recovery data, not world restoration.

## Queues and slow clients

Each WebSocket has a bounded 128-message outbound buffer. Pending movement updates for the same player are replaced by the newest position. Lifecycle, snapshot, error, and chat messages retain their queue entries. If a full queue contains no replaceable movement update, the slow client is closed with code 1013 and normal cleanup follows. This bounds per-client memory; it does not guarantee delivery to a client whose connection cannot keep up.

The server also caps pending sockets and inbound frame size, applies a 40-message-per-second per-connection limit, enforces the movement interval, limits chat to five messages every 10 seconds, and limits avatar changes to four per second. Infrastructure-level DDoS protection and private, authenticated Redis networking remain deployment responsibilities.

## Deployment

Run one ASGI process, for example:

```sh
daphne -b 0.0.0.0 -p "$PORT" config.asgi:application
```

Production requires `DEBUG=False`, a non-default `SECRET_KEY`, `ALLOWED_HOSTS`, `DATABASE_URL`, and an authenticated private `REDIS_URL`. Put TLS/WSS termination in front of Daphne, use a process supervisor or container restart policy, and route the platform health check to `/healthz/`. Do not use the WSGI `gunicorn` entry point for the multiplayer service.

The 50–100 player target has not been load-tested. The automated suite covers protocol validation, session replacement, reconnect recovery, room isolation, movement authority, shared-toy pushes, goal resets and bounds, heartbeat cleanup, chat throttling, graceful leave, and queue coalescing. A deployment load test is still required to validate 100 concurrent players, Redis interruption and recovery, restart behavior, latency, bandwidth, and extended operation.

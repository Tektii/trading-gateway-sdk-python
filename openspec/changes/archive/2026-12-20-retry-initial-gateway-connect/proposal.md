## Why

An event stream retries when an established connection drops, but not when the very first connection fails. `AsyncEventStream.__aenter__` calls `_connect()` once (`src/tektii/stream.py`); a refused connection raises `ConnectionRefusedError` out of `async with client.stream()`, whatever `reconnect` and `max_reconnect_attempts` say. Those settings only govern the loop in `__aiter__`, after a connection has been made.

That bites wherever the gateway starts alongside the strategy, as a sidecar or a container in the same pod or job: if the strategy reaches `stream()` before the gateway is listening, it fails at once with `[Errno 111] Connect call failed ('127.0.0.1', 8082)` and the process exits. The same strategy succeeds when the gateway happens to win the race. This failure has been observed in hosted backtests run from the published strategy template on SDK `v1.9.1`. Strategies that wrapped their own retry around the first connect hit the same refusal and carried on.

## What Changes

- Opening an event stream (`async with client.stream()`, and the sync `client.stream()`) retries a failed first connection when `reconnect` is on (the default), with the same exponential backoff with jitter, capped at `max_reconnect_delay`, that a dropped connection gets.
- The first connection is bounded even when `max_reconnect_attempts` is `None`: it makes six attempts (about a minute against a refused port), then raises the last error. An explicit `max_reconnect_attempts` applies as given. Reconnects after an established connection drops stay unbounded by default, as today.
- A first connection that fails with an authentication rejection (401/403) or a malformed gateway URL raises at once; neither can succeed on retry.
- Closing a stream while it is waiting between attempts ends the wait at once, for first-connect retries and for reconnects after a drop. The stream ends without raising.
- Each first-connect retry logs a warning that says the connection failed, rather than the reconnect wording that says it was disconnected.
- With `reconnect=False`, the first connection is attempted once, as today.
- The sync stream still connects in the background: its connection errors are raised when the stream is iterated, not when it is entered. Unchanged, and now specified.

**Public Python API:** no symbols or signatures change. Behaviour changes for `stream()`: a refused or otherwise retryable first connection is retried, for a bounded number of attempts, instead of raised at once. Not breaking; ships as a fix (SemVer patch).

## Capabilities

### New Capabilities

- `event-stream-connection`: how an event stream establishes its first connection, when it gives up, and how closing it interrupts a retry.

### Modified Capabilities

None.

## Non-goals

- **REST client retries.** `TradingClient` / `AsyncTradingClient` requests are unchanged.
- **New parameters.** No separate first-connect setting, and `client.stream()` does not gain the reconnect settings; they stay on `AsyncEventStream` / `SyncEventStream`.
- **Blocking sync entry.** `with client.stream()` on the sync client does not wait for the connection.
- **Waiting for gateway readiness beyond the socket.** A connection that is accepted and then closed follows the existing reconnect path.
- **Platform-side start-up ordering.** Hosts that run the gateway as a sidecar can order container start-up themselves; this change makes the SDK tolerate hosts that do not.

## Impact

- **Code:** `src/tektii/stream.py` (`AsyncEventStream.__aenter__`, the backoff wait, `close()`, the retryable-error check; `SyncEventStream` inherits it), tests in `tests/`.
- **Docs:** `README.md`'s reconnect section says the first connection is retried and when it gives up.
- **Dependencies:** none; no gateway change required.
- **Users:** a strategy template or example rebuilt on the release containing this change no longer fails when it starts before its gateway.

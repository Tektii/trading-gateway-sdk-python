## Context

`AsyncEventStream.__aenter__` calls `_connect()` once. The retry loop lives in `__aiter__` and only runs after a connection has existed, so a gateway that is not yet listening fails the stream at once. `SyncEventStream` runs the async stream on a background thread, so it inherits whatever `__aenter__` does and reports errors through the iterator.

`client.stream()` exposes none of the reconnect settings. Every stream built through the clients runs `reconnect=True`, `max_reconnect_attempts=None`, `max_reconnect_delay=30.0`; only a directly constructed `AsyncEventStream` / `SyncEventStream` can change them. Whatever the first connect does under those defaults is what almost every user gets.

## Goals / Non-Goals

**Goals:**

- A strategy that starts before its gateway connects once the gateway is listening.
- A gateway that never comes up fails the strategy with the connection error, in bounded time.
- Closing a stream mid-retry is prompt and quiet.

**Non-Goals:**

- New public parameters, on the stream classes or on `client.stream()`.
- Changing the sync stream to connect inside `__enter__`.
- Changing the reconnect policy after an established connection drops, other than making its wait interruptible.

## Decisions

### 1. Retry in `__aenter__`, sharing the backoff with `__aiter__`

`__aenter__` gets its own small retry loop and the backoff (delay calculation, wait) moves into one helper used by both loops.

Alternative considered: make `__aenter__` lazy and let the existing `__aiter__` loop make the first connection. Rejected: with `reconnect=False` that loop returns silently on a connection error, so a refused first connection would look like an empty stream, and errors would move from `async with` to iteration for every async user.

### 2. Six attempts by default for the first connection

When `max_reconnect_attempts` is `None`, the first connection uses an internal limit of five retries (six attempts). With the existing backoff (1–3s, 2–6s, 4–12s, 8–24s, 16–30s) that is roughly 30–75 seconds of waiting against a refused port. An explicit `max_reconnect_attempts` is used as given, including `0`. The limit applies only in `__aenter__`; `__aiter__` keeps treating `None` as unbounded.

Alternative considered: unbounded, matching reconnects. Rejected: the failure being fixed is a start-up race measured in seconds, and since `client.stream()` cannot change the setting, a wrong port or a gateway that crashed on start would hang every such strategy until something outside it timed out. A reconnect is different: the gateway demonstrably existed.

Alternative considered: a wall-clock deadline. Rejected: it adds a second mechanism beside the attempt counter for no behaviour a user would notice.

### 3. Same backoff, same retryable set, plus `InvalidURI`

The first connect uses the reconnect backoff unchanged; a first retry after 1–3s is acceptable at start-up. It also uses the same retryable-error check, so DNS failures, timeouts, TLS errors and non-401/403 handshake statuses are retried: each can be transient while a gateway or its network comes up, and decision 2 caps the cost when they are not.

`websockets.exceptions.InvalidURI` is added to the non-retryable check in `_is_retryable_handshake_error`. It is a `WebSocketException`, so today it would be retried, and it can never succeed. The check is shared, but a reconnect cannot raise `InvalidURI` (the URL already connected once), so reconnect behaviour does not change.

### 4. Interruptible backoff wait

`close()` today sets `_closed` and closes the socket; a stream sleeping in `asyncio.sleep(delay)` does not notice until the sleep ends. For the sync stream that means `close()` waits out `close_timeout`, force-stops the loop and logs a shutdown warning. This already affects reconnects; retrying the first connection makes it the common case (interrupting a strategy that is waiting for a gateway that is not there).

The stream holds an `asyncio.Event` that `close()` sets. The shared backoff helper waits on that event with the delay as its timeout and reports whether the stream was closed. Both retry loops stop when it was. The sync stream needs no change: its `close()` already schedules the async `close()` on the background loop.

A stream closed while retrying its first connection ends quietly: `__aenter__` returns without raising and `__aiter__` yields nothing, matching how a close during a reconnect already ends the loop.

If `close()` lands while a connection attempt is in flight rather than during a wait, the attempt may still succeed afterwards. `__aenter__` checks for that after `_connect()` returns and closes the new socket instead of keeping it.

### 5. Log wording

First-connect retries log `WebSocket connect failed (<err>), retrying in <delay>s (attempt <n>)` at warning, and exhaustion logs that connect attempts were exhausted at error. The existing "disconnected … reconnecting" wording is kept for reconnects only.

## Risks / Trade-offs

- A strategy pointed at a wrong port now takes about a minute to fail instead of failing at once → each retry logs a warning naming the error, and Python's default logging shows warnings without any configuration.
- A gateway that needs more than about a minute to start still fails → the user constructs the stream class directly with a larger `max_reconnect_attempts`, accepting that it then also bounds reconnects. Exposing the settings on `client.stream()` is left for a separate change if this proves common.
- Against a host that drops packets instead of refusing, each attempt can take the connection's open timeout, so six attempts take longer than a minute → accepted; still bounded.
- The first connect and reconnects now differ when `max_reconnect_attempts` is `None` → documented in `README.md`.

# event-stream-connection Specification

## Purpose

How an event stream establishes its first connection, when it gives up, and how closing it interrupts a retry.

## Requirements

### Requirement: A failed first connection is retried

When `reconnect` is enabled, an event stream SHALL retry a first connection attempt that fails with an error the stream treats as retryable for reconnects (such as a refused connection), using the same exponential backoff with jitter, capped at `max_reconnect_delay`, as reconnecting after a drop. The stream SHALL yield events normally once a retry succeeds.

#### Scenario: Gateway starts listening after the strategy

- **WHEN** a strategy opens `client.stream()` while nothing is listening on the gateway's WebSocket port, and the gateway starts listening two seconds later
- **THEN** the stream connects without raising and yields the gateway's events

#### Scenario: Sync stream

- **WHEN** a strategy using the sync client opens and iterates `client.stream()` before the gateway is listening, and the gateway starts listening shortly afterwards
- **THEN** the iteration yields the gateway's events without raising

#### Scenario: Each retry is logged

- **WHEN** a first connection attempt is refused and retried
- **THEN** a warning is logged that says the connection failed and names the error, the delay and the attempt number

### Requirement: The first connection gives up after a bounded number of attempts

An event stream SHALL stop retrying its first connection and raise the last connection error once `max_reconnect_attempts` retries have failed. When `max_reconnect_attempts` is `None`, the first connection SHALL be limited to six attempts in total; reconnecting after an established connection drops SHALL remain unbounded. The stream SHALL make exactly one attempt when `reconnect` is disabled.

The async stream SHALL raise the error from `async with`. The sync stream connects in the background and SHALL raise the error when the stream is iterated.

#### Scenario: Explicit attempt limit exhausted

- **WHEN** `max_reconnect_attempts=3` and the gateway refuses every connection
- **THEN** opening the async stream raises the connection error after the fourth attempt

#### Scenario: Default limit exhausted

- **WHEN** `max_reconnect_attempts` is left at `None` and the gateway refuses every connection
- **THEN** opening the async stream raises the connection error after the sixth attempt

#### Scenario: Sync stream raises on iteration

- **WHEN** the sync stream's first connection attempts are exhausted
- **THEN** entering `with client.stream()` does not raise, and iterating the stream raises the connection error

#### Scenario: Reconnect disabled

- **WHEN** `reconnect=False` and the first connection is refused
- **THEN** opening the async stream raises the connection error without retrying

### Requirement: A first connection that cannot succeed is not retried

An event stream SHALL raise at once, without retrying, when its first connection fails with an authentication rejection (HTTP 401 or 403 on the WebSocket handshake) or because the gateway URL is malformed.

#### Scenario: Authentication rejected

- **WHEN** the first connection's handshake is rejected with 401 or 403
- **THEN** opening the stream raises that error after one attempt

#### Scenario: Malformed gateway URL

- **WHEN** the stream's WebSocket URL is not a valid `ws://` or `wss://` URL
- **THEN** opening the stream raises `websockets.exceptions.InvalidURI` after one attempt

### Requirement: Closing a stream interrupts a pending retry

Closing an event stream while it is waiting to retry, whether for its first connection or to reconnect after a drop, SHALL end the wait without waiting out the backoff delay. The stream SHALL then end without raising and without yielding further events.

#### Scenario: Async stream closed during a first-connect retry

- **WHEN** an async stream is waiting between first-connect attempts and `close()` is called
- **THEN** opening the stream returns promptly without raising, and iterating it yields nothing

#### Scenario: Sync stream closed during a first-connect retry

- **WHEN** a sync stream is retrying its first connection with a backoff delay longer than `close_timeout`, and the stream is closed
- **THEN** `close()` returns in well under `close_timeout`, raises nothing, and logs no shutdown warning

#### Scenario: Closed while waiting to reconnect

- **WHEN** an established connection has dropped, the stream is waiting to reconnect, and the stream is closed
- **THEN** the iteration ends promptly without raising

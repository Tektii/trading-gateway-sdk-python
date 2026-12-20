## 1. Retry the first connection

- [x] 1.1 Add failing async tests in `tests/test_stream.py`: (a) a stream opened against a free local port connects and yields events once a server starts listening on that port shortly afterwards; (b) each refused attempt logs a warning containing "connect failed", the delay and the attempt number; (c) `reconnect=False` raises `ConnectionRefusedError` after one attempt. Use a small `max_reconnect_delay` so no test waits on real backoff. Done when the tests run and (a) and (b) fail against the current code.
- [x] 1.2 Extract the backoff delay calculation and wait from `__aiter__` into a shared helper in `src/tektii/stream.py`, and add a retry loop to `AsyncEventStream.__aenter__` that uses it with the first-connect log wording. Done when the 1.1 tests pass and the existing stream tests still pass.

## 2. Bound the first connection

- [x] 2.1 Add failing async tests: (a) `max_reconnect_attempts=3` raises the connection error after exactly four attempts; (b) `max_reconnect_attempts=None` raises after exactly six attempts; (c) `max_reconnect_attempts=0` raises after one attempt; (d) exhaustion logs an error saying connect attempts were exhausted. Done when the tests run and (b) fails (it does not terminate within its timeout).
- [x] 2.2 Add the internal default first-connect retry limit and apply it in `__aenter__` when `max_reconnect_attempts` is `None`, leaving `__aiter__` unbounded. Done when the 2.1 tests pass and an existing or new test shows a reconnect after a drop with `max_reconnect_attempts=None` still retries past six attempts.

## 3. Do not retry what cannot succeed

- [x] 3.1 Add failing tests: (a) a malformed WebSocket URL raises `websockets.exceptions.InvalidURI` after one attempt; (b) a handshake rejected with 401 raises after one attempt on the first connection. Done when the tests run and (a) fails.
- [x] 3.2 Treat `InvalidURI` as non-retryable in `_is_retryable_handshake_error`. Done when the 3.1 tests pass.

## 4. Interrupt a pending retry on close

- [x] 4.1 Add failing tests: (a) an async stream retrying its first connection with a long delay returns from `__aenter__` promptly and without raising when `close()` is called from another task, and iterating it yields nothing; (b) a sync stream retrying its first connection with a delay longer than `close_timeout` has `close()` return in well under `close_timeout`, with no "did not exit" warning logged; (c) a stream waiting to reconnect after a drop ends its iteration promptly when closed. Done when the tests run and fail.
- [x] 4.2 Add a close event to `AsyncEventStream` that `close()` sets, wait on it with the delay as timeout in the shared backoff helper, and stop both retry loops when it is set. In `__aenter__`, close a socket whose connection completed after the stream was closed. Done when the 4.1 tests pass.

## 5. Sync stream

- [x] 5.1 Add sync tests in `tests/test_stream.py`: (a) a sync stream opened and iterated before a server is listening yields events once it starts; (b) with every attempt refused, entering `with` does not raise and iterating raises the connection error. Done when both tests pass (no production change is expected; if either fails, stop and report).

## 6. Docs

- [x] 6.1 Update the reconnect paragraph in `README.md`: the first connection is retried with the same backoff, gives up after six attempts (about a minute) unless `max_reconnect_attempts` is set, raises at once on 401/403 or a malformed URL, and the sync stream raises on iteration. Done when the paragraph states all four.
- [x] 6.2 Update the `AsyncEventStream` and `SyncEventStream` docstrings and the module docstring in `src/tektii/stream.py` where they describe reconnection. Done when they describe the first-connect behaviour and its default bound.

## 7. Gates

- [x] 7.1 `uv run ruff check src/ tests/` exits 0.
- [x] 7.2 `uv run ruff format --check src/ tests/` exits 0.
- [x] 7.3 `uv run mypy src/` exits 0.
- [x] 7.4 `uv run pytest --cov --cov-fail-under=85` exits 0.
- [x] 7.5 Open the pull request and work Copilot's review through the `pr-review` skill. Verify every thread is resolved and the pull request is ready to merge; do not merge. (Merged with no Copilot review posted; no threads to resolve.)

# Review guide

A merge to `main` publishes nothing by itself. release-please collects it into a release pull request; merging that one tags `vX.Y.Z` and publishes `tektii` to PyPI, where a version can never be replaced. Users run it against live broker accounts.

## What failure looks like here

- **Orders**: an order or a close reaches the broker twice, or with a different symbol, size, price or type from the one the caller gave.
- **Protection**: a caller is told a position is still covered by its stop-loss when it is not.
- **Event stream**: an event is lost without a trace, one bad frame ends the stream, or an ACK is missing, early or names the wrong event, so a backtest stalls or runs ahead of the strategy.
- **Credentials**: the API key crosses the network in plain text, or appears in a log, an exception or a `repr`.
- **Public API**: an import, call or `except` that worked yesterday breaks in a minor or patch release.
- **Release**: PyPI gets a broken package, or a fix merges and is never released.

## Check these

**Requests** (`src/tektii/async_client.py`, `src/tektii/client.py`, `src/tektii/_http.py`)

1. POST and PATCH are never retried (`_RETRYABLE_METHODS`): a repeat could place a second order. DELETE is retried, so a new or changed DELETE call must be safe for the gateway to receive twice.
2. Prices, quantities and amounts are `str` or `Decimal`, sent with `str()` and never rounded. A float is only accepted where it goes through `_to_decimal`. Response and event fields for money stay `str`.
3. An id or symbol in a path goes through `_seg` (`BTC/USD` would split the route). A datetime goes through `_isoformat`, which rejects naive ones.
4. An optional argument is left out of the request when it is `None`, but `False` and `0` are still sent.
5. `submit_order` checks the order type before it sends. A failed capabilities fetch blocks the order and is not cached. `close_position` without an `order_type` never fetches capabilities, so that a close cannot fail on it.
6. Only `modify_position_exits` turns a 502 into `PositionUnprotectedError`. 502 stays out of `_ERROR_MAP` in `errors.py`; a 409 there still means the original exit is resting.
7. Transport failures reach the user as `APIConnectionError` with the cause attached, and a success response that is not valid JSON as `APIProtocolError`. Callers never need to import `httpx` to catch them.
8. A method, argument or default changed in `AsyncTradingGateway` is changed the same way in `TradingGateway`, and the sync wrapper passes every argument on.
9. Both constructors call `_check_credentials_over_plaintext`, and both `__repr__` methods hide the key. Exception messages carry no query string (`_safe_url`).

**Event stream** (`src/tektii/stream.py`, `src/tektii/models.py`)

10. Each yielded event is ACKed once, after the caller's loop body has run, also on `break` or an exception. The sync stream keeps `_ack_on_yield=False` on its inner stream and ACKs from the iterating thread before it waits on the queue.
11. An ACK names exactly the `event_id` that arrived, or sends an empty list if there was none. A frame that cannot be parsed is yielded as `UnknownEvent` with any `event_id` recovered, never dropped.
12. The ACK stays hidden: no public `ack()` method and no `auto_ack` argument.
13. `PingEvent` and `BacktestCompleteEvent` are never yielded. The end of a backtest ends the loop without a reconnect and runs the hook once, on the iterating thread in the sync stream.
14. A 401, a 403 or a malformed URL is never retried. The first connection is bounded (`_DEFAULT_FIRST_CONNECT_RETRIES`), `close()` ends a pending wait, and no delay exceeds `max_reconnect_delay`.
15. A new event type is in the `GatewayEvent` union with a `Tag` equal to its `type`, and exported from both `models.py` and `__init__.py`. A field that some gateways do not send is optional: a missing required field turns the whole event into `UnknownEvent`.

**Public API and release**

16. A name removed from `tektii.__all__`, a changed signature or default, an exception given a different parent, or a model field removed or retyped (regeneration can do this too) is marked breaking: `!` and a `BREAKING CHANGE:` footer.
17. The commit type matches the effect: a user-visible fix under `chore` or `ci` releases nothing. A pull request with one commit is squashed under that commit's subject by default, not the title, so both must be right.
18. `src/tektii/_generated/models.py` only changes through `scripts/generate.sh`. `CHANGELOG.md`, `src/tektii/_version.py` and `.release-please-manifest.json` only change in the release pull request.
19. CI tests only the versions in `uv.lock`, but users get any version in the `pyproject.toml` ranges. New code uses nothing newer than the lowest `httpx`, `websockets` or `pydantic` allowed there, or Python 3.11.
20. Workflows pin actions to a commit, only the publish jobs in `release.yml` and Claude's review get `id-token: write`, and a new job in `ci.yml` is added to the `needs` of `ci-gate`. Tests skipped or loosened, or a lower coverage limit, are stated in the pull request.

## Risk tier

The highest matching tier wins. The change sets the tier, not the author. The paths are a guide: a change that affects a High area from elsewhere is still High.

| Tier | What | Paths | Maintainer |
| --- | --- | --- | --- |
| High | Orders, retries, credentials | `src/tektii/{async_client,client,_http}.py` | Reads the diff |
| High | Event stream and ACKs | `src/tektii/stream.py` | Reads the diff |
| High | Public names, fields or exceptions removed, renamed or retyped | `src/tektii/{__init__,models,errors}.py`, `src/tektii/_generated/**` | Reads the diff |
| High | CI, packaging, release | `.github/**`, `pyproject.toml`, `release-please-config.json`, `.release-please-manifest.json`, `src/tektii/_version.py` | Reads the diff |
| High | Claude's own rules | `.claude/**`, `CLAUDE.md`, `REVIEW.md` | Reads the diff |
| Medium | Names and fields only added, model generation, locked dependencies | the public API files above, `scripts/**`, `uv.lock` | Reads the summary and evidence |
| Low | Docs, comments, tests that are only added | other `*.md`, `tests/**` | Skims |

## Do not report

- **A security hole that already exists in `main`.** Comments here are public. Do not describe it, its location or its effect in a comment or the summary; the summary says only that something needs the maintainer's private attention, through the route in `SECURITY.md`. A hole that the pull request itself adds is reported as a normal finding.
- Style, naming, or anything ruff or mypy catches.
- Generated files (`src/tektii/_generated/models.py`, `uv.lock`, `CHANGELOG.md`), except for checks 16 and 18.
- A decision the pull request description states as deliberate.
- Problems that were there before, unless the diff makes them worse.
- More than 3 nits.

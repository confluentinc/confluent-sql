# Repository conventions for Claude

Guidance for any Claude working in this repository. Keep it short and concrete; add a convention
here only once the codebase actually follows it in more than one place.

## HTTP request routing: `ServiceClient`

Every HTTP request this driver makes goes through a `ServiceClient`
(`src/confluent_sql/service_client.py`), one per plane, owned by the connection's
`ConnectionTransport` (`transport.py`, `Connection._transport`):

- `_transport.dataplane_request` — the Flink gateway (statements and results). `StatementsApi`
  (`statements_api.py`) is the one caller, and `Connection`'s statement methods delegate to it.
- `_transport.controlplane_request` — everything else: Tableflow, the CMK cluster lookup, the
  `/org/v2` organization lookup, Connect, Artifacts. One client and pool, built without
  credentials. Each request names
  the API it calls as a `ControlPlaneSurface` (`TABLEFLOW`, `CONNECT`, `ARTIFACTS`, `RTCE`,
  `CMK`, `ORGANIZATION`) through `Connection._controlplane_request(surface, url, ...)`, which attaches
  that surface's credential (`ConnectionCredentials.for_surface`, in `credentials.py`, which owns the
  credential mode) and applies its logging rule
  (Artifacts never logs response bodies: the presign response carries a live upload URL).
  Artifacts, RTCE, CMK and organization lookups all take the global key or the one `cloud_api_key`
  pair (`KeyScope.CLOUD`). A new surface is a new enum member, not a new client.

`ServiceClient.request(url, method="GET", raise_for_status=True, *, log_body=True, **kwargs)` is the
only way to send a request, and it decides retry from the method, so callers pick the plane (and,
on the control plane, the surface) they mean and never a retry policy:

- **GET is retried** via `call_with_retries()` (`src/confluent_sql/retry.py`) on transient transport
  errors (`httpx.NetworkError`, `httpx.RemoteProtocolError`; #137) and transient HTTP statuses
  (429/500/502/503/504, via `DEFAULT_RETRYABLE_STATUS_CODES`; #140), with a short exponential
  backoff before giving up. Timeouts are deliberately not retried; wait loops tolerate them via
  `poll_until` (#236), which also hands each attempt a Go-style `Context` (`context.py`) carrying
  the wait's deadline; a blocking result read does the same with its
  `statement_results_response_wallclock_secs` window. Pass it down explicitly as `ctx=` to the
  request, and `ServiceClient.request` caps that request's httpx timeouts at the time left (per
  phase: httpx has no total-request deadline), and a retried GET stops retrying once the deadline
  cannot outlast the next backoff (`call_with_retries(..., ctx=)`). A new wait's attempt should
  always forward its `ctx`. Timeouts are wall-clock budgets, never attempt counts. Status retries ride a private
  `_RetryableStatusError` sentinel, so `call_with_retries` itself stays HTTP-agnostic.
- **Every other method is sent exactly once**: re-issuing a POST/PATCH/DELETE after a dropped
  connection can double-submit or double-mutate state.

A caller that wants a specific status to become a specific exception passes
`status_exceptions={404: lambda response: SomeNotFoundError(...)}` (status -> factory that *returns*
the exception; the framework raises it) and an `error_prefix`, rather than `raise_for_status=False`
plus hand-written checks. Every other error status gets the standard `OperationalError` translation,
led by `error_prefix`. The mapping is consulted once the request is finished, so a factory mapped to
a retryable status fires only after a GET's retries are spent. `status_exceptions` / `error_prefix`
with `raise_for_status=False` is a contradiction and raises `ProgrammingError`; keep
`raise_for_status=False` only where the status is data (e.g. `delete_statement` treats 404 as
success) or the condition is not a plain status. Test fakes standing in for a `Requester` call
`apply_status_policy` so they exercise the real mapping.

Never reach for the raw `httpx.Client` (`ServiceClient.httpx_client`) to send a request; that
bypasses retries, error translation (every `httpx.RequestError` becomes `OperationalError`, #138;
timeouts become `RequestTimeoutError`) and the reauth policy. Don't add a family of request
methods on `Connection`: the plane's `ServiceClient` (or `_controlplane_request`) is the entry point.

The retry design was introduced in #137 (see `CHANGELOG.md` 0.4.1) after a reported `ECONNRESET`
while polling a single statement; #140 added status retries and #235 extended them from the Flink
gateway to every control-plane GET. The reasoning, and the case for a plain function over a
decorator, is captured in `retry.py`'s module docstring.

## Blocking vs. non-blocking lifecycle methods

Methods that drive a server-side resource toward a steady state (start a statement, stop it,
enable/disable a Tableflow sink, etc.) follow a uniform shape:

- **Block by default; return the settled state.** The common call should leave the resource in its
  intended terminal/ready state, not hand back a transient one the caller must then poll itself.
- **Expose a `wait_for_<settled-state>: bool = True` keyword-only argument.** The suffix names the
  exact condition awaited — *not* a generic `wait`/`block`. Existing names: `wait_for_stopped`
  (statement reaches STOPPED), `wait_for_running` (Tableflow topic reaches RUNNING),
  `wait_for_removal` (Tableflow topic is gone). A new method picks the suffix that is literally
  true of what it waits for.
- **Pair it with a uniform `timeout` keyword arg** (seconds; the standardized knob across all such
  methods).
- **`=False` is the opt-out**: return as soon as the request is accepted (resource typically in a
  PENDING/just-requested state).
- **While waiting, raise on terminal failure and on timeout** — surface the failure detail
  (`OperationalError`, e.g. a statement/topic that went FAILED), don't silently return a broken
  resource.
- **Implement the wait with `poll_until`** from `polling.py`: it owns the backoff, the deadline and
  the `timeout` error, and treats one request timeout (`RequestTimeoutError`) as "no news yet"
  rather than a failure (#236). Don't hand-roll a sleep loop, and don't call `sleep_with_backoff`
  directly.

Exemplars: `Connection.stop_statement` / `Cursor.stop_statement` (`wait_for_stopped=True`),
`TableflowApi.enable` (`wait_for_running=True`), `TableflowApi.disable`
(`wait_for_removal=True`). The DDL convenience methods (`execute_snapshot_ddl`,
`execute_streaming_ddl`) block unconditionally and offer no opt-out — that's also acceptable when a
non-blocking variant would be meaningless.

## Checks to run before pushing

CI (`.semaphore/semaphore.yml`) gates on exactly this, so run exactly this locally:

```
uv run --frozen ruff format --check
uv run --frozen ruff check
uv run --frozen pyright
uv run --frozen pytest -m unit
```

A developer's clone may carry a `.git/hooks/pre-push` running those same four steps, but hooks are
not versioned: don't assume one exists, and don't skip the steps because a push might be gated.
CI also runs the unit tests on every supported Python (3.11-3.15), not just the local one.

The type checker is **pyright**, not mypy: mypy doesn't check things pyright does (for example
override parameter names), so a clean mypy run proves nothing here. `ruff format` (without
`--check`) and `ruff check --fix` apply the fixes. Integration tests hit the live service and create
real resources, so don't run them unprompted.

## `unit` / `integration` markers are automatic

Never write `@pytest.mark.unit` or `@pytest.mark.integration`. The root `tests/conftest.py`
`pytest_collection_modifyitems` marks each test from its directory (`tests/unit/`, `tests/integration/`),
and raises a collection error for a test outside both, or for any explicit `unit`/`integration`
mark (even one agreeing with the directory): there is one way to do it.

## The `oauth` test marker

Test modules exercising the interactive OAuth login -- everything under `tests/unit/oauth/`,
`test_connection_oauth_unit.py`, and the `tests/integration/test_oauth*.py` modules -- carry
`pytest.mark.oauth` via module-level `pytestmark`. A
new OAuth-only test module should prefer the same. A module that mixes OAuth and non-OAuth tests
(e.g. `tests/integration/test_infer_cloud.py`) may instead mark just its OAuth tests with
`@pytest.mark.oauth`, so the others aren't swept into `-m oauth` runs. It is a topic axis
orthogonal to unit/integration:

- `uv run pytest -m oauth` -- every OAuth test (integration ones skip without `RUN_OAUTH_TESTS`).
- `uv run pytest -m "oauth and unit"` -- the fast, browser-free subset.
- `RUN_OAUTH_TESTS=1 uv run pytest -n0 -m "oauth and integration"` -- the human-in-the-loop browser
  run. `-n0` is mandatory: the loopback callback port is fixed, so parallel workers collide.

## The `integration_with_mocks` test marker

Some integration tests are semi-real: they run against the live service, but wrap a real route or
client call to inject a fault (a dropped connection, a request timeout) or to augment the real
answer (a bogus extra organization or same-named cluster, so an ambiguity can be exercised on an
account that doesn't genuinely have one). Such a test carries just `pytest.mark.integration_with_mocks`;
it lives under `tests/integration/`, so it is `integration` automatically and `-m integration` still selects it. The pattern:
capture the real function, call it for real, and only then tamper with what it returns (or fail
before delegating), so the real route and parsing still run and the test can't pass vacuously.
This pytest marker isn't so much for actually selecting and running this subset, but rather
to assist in finding similar technique tests (when being asked to write more)

## The `fetch_readiness` test marker

`tests/integration/test_fetch_readiness.py` is the fetch-readiness matrix (#357): one statement per
clause of `Statement.can_fetch_results()`, each read through to its exact known answer or a visible
side effect, and each asserting the traits that put it in its clause. It is the before/after check
for any change to when `Cursor.execute()` returns or how the result readers wait. The rows covered
in other modules (`test_fetch.py`, `test_cursor.py`) carry `@pytest.mark.fetch_readiness` too, as
the matrix module's docstring lists. Run it as:

```
uv run pytest -m fetch_readiness -n 6 --dist=load
```

`--dist=load` matters: under the default `loadscope`, the matrix module's tests all run on one
worker (about 6 minutes instead of under 3).

## Auth-matrix integration tests

A feature that more than one credential flavor can reach (a global key, a dedicated key such as
`cloud_api_key`, interactive OAuth) is tested as a matrix over the flavor, not as one copy of the
test per flavor. The test bodies are written once and exercise the feature; only a parametrized,
module-scoped connection fixture varies, so a flavor that can't reach the route shows up as that one
param failing (a 401/403 where a 404 or success was expected), and a new flavor is a new param
rather than new tests. Reference: `tests/integration/test_rtce.py` (`rtce_connection`).

- One fixture, `params=[...]`, one param per flavor; each skips (via `pytest.skip`) unless its own
  environment is present, so a partially configured machine still runs what it can.
- The OAuth param carries its marker with `pytest.param("oauth", marks=pytest.mark.oauth)` -- the
  mixed-module rule from the `oauth` section above -- and takes its gating (`RUN_OAUTH_TESTS`, the
  shared base args) from `oauth_base_connect_args` / `oauth_organization_args` via
  `request.getfixturevalue`. Module scope keeps OAuth to one browser login.
- A key-flavor connection is built from the named variables only, so a `CONFLUENT_GLOBAL_API_KEY` in
  `.env` can't leak into the dedicated-key flavor and mask the very credential under test.
- Pair a cheap read-only probe (assert the specific `*NotFoundError`, which a 401/403 can't produce)
  with one full lifecycle arc.

Run the key flavors with `-m "not oauth"`; the whole matrix needs `RUN_OAUTH_TESTS=1` and `-n0`.

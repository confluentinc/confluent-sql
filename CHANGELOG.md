# Change Log

All notable changes to this dbapi driver will be documented in this file.

## Unreleased

### Added

- Lightning table (RTCE) enablement, from `Connection.get_rtce_api()`: `RtceApi.enable(table, description=...)`, `get()`, `update(description=...)` and `disable()` for the Kafka topic behind a Flink table. Enable, update and disable block by default (`wait_for_queryable` for enable and update, `wait_for_removal` for disable, and `timeout`) and raise `OperationalError` carrying the server's `error_message` and `resolution` if the topic goes FAILED. Enable and update wait only until the topic is queryable, ACTIVE or DEGRADED (`QUERYABLE_PHASES`), since neither creating the topic nor changing its description repairs a degraded data feed; check the returned topic's `phase` to tell the two apart. A wait that times out names the last phase seen with the server's explanation. Missing / duplicate topics raise `RtceTopicNotFoundError` / `RtceTopicAlreadyExistsError`. The RTCE routes authenticate with a global key, the `cloud_api_key`/`cloud_api_secret` pair (the same pair Artifacts uses), or `auth='oauth'`; the cloud and region come from `cloud_provider`/`cloud_region` or a standard Flink endpoint. The input checks those methods make before any request are public as `confluent_sql.rtce.validate_table_name()` and `validate_description()`, so a caller can reject a table name or description before running any DDL; both raise `InterfaceError`. Enablement only: querying a lightning table is not covered. (#347, #363)
- `AuthMethod`, `KeyPair` and `KeyScope` are exported: the validated authentication value that `Connection()` now takes (see below), built with `AuthMethod.api_key(...)`, `.byoidc(...)` or `.oauth()`. `AuthMethod` checks every credential rule when constructed, so an invalid combination fails before any network or browser activity. Its `repr()` never shows a secret or bearer token. (#290)
- `confluent_sql.is_append_only(cursor)`: after `execute()`, a type guard (`typing.TypeGuard`) that is true when the statement yields plain rows. Inside `if is_append_only(cursor):` the cursor is typed `Cursor[tuple[Any, ...]]` (or `Cursor[dict[str, Any]]` for `as_dict=True`), so `for a, b in cursor.fetchall()` type-checks with no `isinstance` narrowing of rows or columns; the tuple elements are `Any` there, as in most DB-API drivers. There is no narrowing in the `else` branch. Raises `InterfaceError` if nothing has been executed. (#343)
- `StatementProperties.scan_bounded_mode` and the `ScanBoundedMode` enum (`LATEST_OFFSET`, `TIMESTAMP`, `UNBOUNDED`) for `sql.tables.scan.bounded.mode`, which makes a streaming statement's table scans finite. Like `scan_startup_mode`, it also takes a raw `str`, and the key is rejected from `extra`. `specific-offsets` is left out and refused as a raw `str` too: Confluent Cloud rejects it as a statement option, so the error points at the table hint instead. (#357)
- `StatementProperties.scan_startup_timestamp_millis` and `scan_bounded_timestamp_millis`, for `sql.tables.scan.startup.timestamp-millis` and `sql.tables.scan.bounded.timestamp-millis`. Each takes a `datetime` (a naive one is taken as UTC; sub-millisecond precision is dropped) or a raw `int` of epoch milliseconds, and is sent as epoch milliseconds. Each requires its mode to be `timestamp`, and that mode requires it: an unmatched pair raises `InterfaceError` at construction. Both keys are now rejected from `extra`. (#357)
- `StatementProperties.scan_startup_specific_offsets`, for `sql.tables.scan.startup.specific-offsets`: a mapping of Kafka topic to partition to offset (a Confluent-native table's topic has the table's name), e.g. `{"orders": {0: 42, 1: 300}}`, sent in the topic-keyed form `topic:orders,partition:0,offset:42;topic:orders,partition:1,offset:300`. Or a raw `str` in that form, unchecked. Topic names must be legal Kafka names; partitions and offsets must be non-negative ints. It requires `scan_startup_mode=ScanStartupMode.SPECIFIC_OFFSETS`, and that mode requires it. A scan of a topic it doesn't name starts at `earliest-offset`. **This needs Confluent Cloud's FSE-2433 fix:** until that's deployed, such a statement fails at submission ("Unable to create a source"), because the server stores the offsets but never applies them. A table hint works either way: `/*+ OPTIONS('scan.startup.mode'='specific-offsets', 'scan.startup.specific-offsets'='partition:0,offset:42') */`. (#357)
- `ResultsNotReadyError` (an `OperationalError`, exported) for results that can't be read yet: `/results` answers a 409 "not ready" just after submission, and a page with no data for a statement that is failing at run time (sometimes seconds before its status says FAILED). The result readers handle it themselves: they check the statement's status, raise if it failed, stopped or was deleted, and otherwise ask for the same page again. A caller sees it only when a blocking read's `statement_results_response_wallclock_secs` window runs out first. A statement whose status says COMPLETED while `/results` still answers "not ready" 10 seconds later raises `OperationalError` ("completed, but its results could not be read"), so a polling loop over it ends. `FetchMetrics.not_ready_fetches` counts such answers, and their request time counts toward `fetch_request_secs`. (#357)
- `typing_extensions>=4.10.0` is now a declared runtime dependency on Python 3.11 and 3.12 only (it already arrived transitively via `httpx`'s `anyio`); Python 3.13+ uses `typing` directly. It supplies the `TypeVar` default that keeps a bare `Cursor` annotation meaning `Cursor[ResultRow]`. (#343)

- `RtceApi.cloud_scope()` and `ArtifactsApi.cloud_scope()` (the latter was the private `_scope()`) return the `CloudScope` (cloud, region) the API will address, making no request, and raise the same `ProgrammingError` as `RtceApi.enable()` / the artifact calls when it can't be determined, so a caller can fail fast before running other work. `RtceApi.enable()` now resolves through it. `CloudScope` is exported. (#360)

### Changed - Breaking

- `Cursor.execute()` returns a query as soon as the server has accepted it, usually while the statement is still `PENDING`, instead of waiting for `RUNNING`: status responses carry the query's traits from the first poll, and `/results` serves correct pages while `PENDING`. This saves about two seconds per query. The first fetches now do the waiting: while the statement is `PENDING`, the result readers check its status after every empty page or not-ready answer, and raise there what `execute()` used to raise: `OperationalError` for a failed statement, or one still `PENDING` when `execute()`'s `timeout` runs out (which now bounds that, too), and `ComputePoolExhaustedError` (after deleting the statement) for an exhausted compute pool. So code that catches these around `execute()` alone must also catch them around the first fetch, and `cursor.statement.phase` right after `execute()` may be `PENDING`; refresh it with `connection.get_statement()`. Writes and DDL statements are unchanged. Accordingly, `Statement.can_fetch_results()` is now true for a query with traits while `PENDING`, not only `RUNNING`. (#357)
- `StatementProperties(extra=...)` now rejects four keys it accepted in 0.10.0, because those scan options are now typed fields (above). `extra` may no longer carry `sql.tables.scan.bounded.mode`, `sql.tables.scan.bounded.timestamp-millis`, `sql.tables.scan.startup.timestamp-millis` or `sql.tables.scan.startup.specific-offsets`; set the matching field instead. And a scan mode that needs a payload now requires it, and vice versa, so an unmatched pair raises `InterfaceError` at construction: `timestamp` and its timestamp, and the startup `specific-offsets` and its offsets (so `scan_startup_mode=ScanStartupMode.SPECIFIC_OFFSETS` alone, which constructed in 0.10.0 but always failed at submission, now raises). Until Confluent Cloud's FSE-2433 fix, the server accepts either timestamp half alone without any warning, and does the wrong thing: `scan_startup_mode=ScanStartupMode.TIMESTAMP` with no timestamp reads every row from the beginning, and a startup or bounded timestamp without its `timestamp` mode is ignored. Plain `properties={...}` dicts are unaffected and still reach the server unchecked. Before: `StatementProperties(scan_startup_mode=ScanStartupMode.TIMESTAMP, extra={"sql.tables.scan.startup.timestamp-millis": "1704067200000"})`; after: `StatementProperties(scan_startup_mode=ScanStartupMode.TIMESTAMP, scan_startup_timestamp_millis=datetime(2024, 1, 1, tzinfo=UTC))`. (#357)
- A snapshot statement (a default `cursor()`, `execute_snapshot_ddl`, ...) given a `StatementProperties` with any scan field set (`scan_startup_mode`, `scan_startup_timestamp_millis`, `scan_startup_specific_offsets`, `scan_bounded_mode`, `scan_bounded_timestamp_millis`) now raises `InterfaceError` before submission. A snapshot statement reads the whole table and Confluent Cloud silently ignores every scan position, in statement options and table hints alike, so `scan_startup_mode` (in `StatementProperties` since 0.5.0) has no effect there. Use a streaming cursor (`cursor(mode=ExecutionMode.STREAMING_QUERY)`), or leave the fields unset. Plain `properties={...}` dicts are unaffected. (#357)
- `confluent_sql.statement_properties.validate_properties_dict()` (undocumented and not exported from `confluent_sql`, but importable) now requires a keyword-only `execution_mode`, which it uses to refuse scan fields on a snapshot statement (above). (#357)
- Direct `Connection(...)` construction now takes a single `auth=AuthMethod...` value in place of its 16 credential keyword arguments (`global_api_key` through `reauth`, including the old string `auth`). There is no deprecation shim. Before: `Connection(env, "aws", "us-east-1", None, org, global_api_key=k, global_api_secret=s, timeouts=t)`; after: `Connection(env, "aws", "us-east-1", None, org, auth=AuthMethod.api_key({KeyScope.GLOBAL: (k, s)}), timeouts=t)`. `connect()` is unchanged, keeps its flat keywords, and is the recommended entry point. (#290)

### Changed

- A raw `str` given for `StatementProperties.scan_startup_mode` or `scan_bounded_mode` that matches a mode case-insensitively is now stored as that enum member, so it is sent lowercase. Until Confluent Cloud's FSE-2433 fix, the server drops the timestamp of an uppercase `TIMESTAMP` startup mode and reads the whole topic. Any other raw `str` is still sent verbatim. (#357)
- A `cloud_api_key`/`cloud_api_secret` pair (a Cloud resource management key) now also authenticates the organization lookup and the Kafka cluster (CMK) lookup, as a global key does, so `organization_id`, `cloud_provider`/`cloud_region` and the cluster id can be omitted and inferred with only a Flink pair and a cloud pair. (#347)
- Credential errors are now always reported before the other argument errors (e.g. "Environment ID is required"), since they are raised while the `AuthMethod` is built. (#290)
- `Cursor` is now generic over its row type, `Cursor[RowT_co]`, and `ChangeloggedRow` is generic over its row payload. `Connection.cursor()`, `closing_cursor()`, `streaming_cursor()` and `closing_streaming_cursor()` are overloaded on `as_dict` / `mode` so a type checker knows what `fetchone()` / `fetchall()` / iteration yield, e.g. `cursor()` is `Cursor[StatementResultTuple | ChangeloggedRow[StatementResultTuple]]` and `cursor(as_dict=True)` is `Cursor[dict[str, Any] | ChangeloggedRow[dict[str, Any]]]`, in both snapshot and streaming modes (a non-append-only statement, even a snapshot, yields `ChangeloggedRow`; narrow with `isinstance(row, ChangeloggedRow)` or `is_append_only(cursor)`, which also accepts a wide `Cursor[ResultRow]`). DDL modes are `Cursor[Never]`. A bare `Cursor` annotation still means the wide `Cursor[ResultRow]` (the type parameter has a default). Typing only apart from the additions above. `ResultRow` and `StatementResultTuple` are now exported. (#343)
- `normalize_table_formats()` now returns `list[TableFormat]` (was `list[str]`; the members are `str`, and the wire output is unchanged), and `TableflowApi.enable()` / `update()` / `normalize_table_formats()` accept `Collection[TableFormat | str]`, e.g. `["ICEBERG"]`. Typing only. Code annotating the result as `list[str]` must now accept `list[TableFormat]` (`list` is invariant). (#343)
- `SupportedPythonTypes` no longer spells `None` as `None.__class__`, which mypy evaluated as `Any`; mypy users get real row-element types now. (#343)
- `Cursor.execute()` now returns a bounded, non-append-only query (e.g. a streaming aggregation over a table bounded by `scan_bounded_mode`) before it finishes, as it already did for every other query (see above), instead of waiting for the statement to finish. Its results are readable while it runs: follow it to its final state with `changelog_compressor()`. `fetchall()` still blocks until the result set is complete. (#357)
- The `OperationalError` for a FAILED statement, raised by `execute()` or while reading results, now ends with the statement's cause from its `/exceptions` list when it has one, e.g. `Cause: Failed to parse number: Invalid character found.`, since the status detail only paraphrases a run-time failure. (#357)

### Fixed

- `Cursor.close()` deletes a query's statement once it has finished, as it already did for one it saw finished. The cursor's copy of the statement was last refreshed by `execute()`, which returns a query while it is still PENDING or RUNNING (see above), so a snapshot query read to its end was left behind. `close()` now checks the server's status of a statement that hadn't settled and deletes it if it has COMPLETED, FAILED or STOPPED. It does so only for a statement the driver named (`dbapi-{uuid4}`): the statements API's DELETE is by name alone, with no precondition on the statement's identity, and a name passed as `statement_name` could belong to another statement by then. A caller-named statement is deleted only if already seen settled, as before. The check gets `Timeouts.httpx_request_timeout_secs` as a budget (each HTTP phase is capped at the time left, and a retry is begun only if the time left outlasts its backoff sleep; an OAuth token refresh runs on its own HTTP timeouts), and a failed check is logged, not raised. Neither the check nor the deletion waits on an OAuth browser login: with `reauth="auto"`, an expired session fails them instead of opening a browser from `close()`. A statement still running, such as an unbounded streaming query, is left alone as before, and so is a newer statement since submitted under the same name. (#357)
- A statement that fails at run time while its results are being read is reported as failed (`OperationalError`, with its cause), not as deleted. `/results` answers such a statement with a page carrying no data, which the driver took for a deletion and raised `StatementDeletedError` ("has been deleted or returned invalid response"). Code catching `StatementDeletedError` or `StatementStoppedError` for that case now gets a plain `OperationalError`. (#357)
- The credential value objects no longer expose API secrets or the BYOIDC bearer token in their `repr()`; key pairs are held as `KeyPair`, whose `repr` omits the secret, and `AuthMethod` omits the token. (#290)

## 0.10.0, 2026-12-03

### Added

- Python 3.15 is now a listed supported version, and CI runs the unit tests on every supported Python (3.11 through 3.15). (#316)
- `Connection.cloud_provider` and `Connection.cloud_region`, read-only properties typed `str | None` exposing the cloud and region the connection resolved: as supplied to `connect()`, or inferred from the database's Kafka cluster (lowercased provider). Both are `None` when the connection was made with only an `endpoint`. (#322)

- The package now ships a `py.typed` marker (PEP 561), so type checkers use its inline annotations in downstream projects.

### Changed - Breaking

- The minimum supported Python is now 3.11 (`requires-python = ">=3.11"`); Python 3.10 reached end of life on 2026-10-31. (#316)
- `TableFormat` and the enums built on `ExtensibleEnum` (`ConnectorState`, `TableflowPhase`, `WarningSeverity`, `ArtifactContentFormat`, `ArtifactRuntimeLanguage`) are now `enum.StrEnum`s: `str(member)` and f-string interpolation yield the wire value (`"ICEBERG"`) instead of `"TableFormat.ICEBERG"`. Equality, hashing and `.value` are unchanged. (#316)

### Changed

- `connect()` / `Connection.__init__()` no longer log a warning when `cloud_provider` and/or `cloud_region` are passed alongside `endpoint`. The pair is not redundant: Artifacts scope their calls by it, and it cannot be inferred from a custom (e.g. private link) endpoint. The `endpoint` is still what Flink requests use. (#319)

### Fixed

- `Cursor.execute()` now raises `StatementStoppedError` (a subclass of `OperationalError`, with the server's status detail) when the statement reaches `STOPPED` while `execute()` is still waiting for it, instead of returning as if the statement were ready. A snapshot `CREATE TABLE ... AS SELECT` whose query fails at run time is reported `STOPPED` rather than `FAILED` by a Confluent Cloud bug (FCP-5061); `execute()`, `execute_snapshot_ddl()` and `execute_streaming_ddl()` used to return normally for it, leaving an empty table behind a reported success. A stop requested in the Console, through the REST API or from another thread also raises if it lands while `execute()` is waiting. `execute()` waits until a streaming statement reaches `RUNNING`, and until a snapshot CTAS or INSERT completes. Stopping a statement after `execute()` has returned, such as a streaming query that has reached `RUNNING` and may have produced results, behaves as before, and so does `stop_statement()`. (DBT-61)

## 0.9.0, 2026-11-16

### Changed - Breaking

- The Tableflow methods moved off `Connection` into a new `TableflowApi` client (`confluent_sql.TableflowApi`), obtained from the new `Connection.get_tableflow_api()` like `get_artifacts_api()` and `get_connector_api()`. `Connection.enable_tableflow()`, `get_tableflow()`, `update_tableflow()` and `disable_tableflow()` are removed, with no deprecation shims: call `.enable()`, `.get()`, `.update()` and `.disable()` on the client instead, e.g. `connection.get_tableflow_api().enable("orders", table_formats=..., storage=...)`. Signatures, blocking behavior and exceptions are unchanged. (#289)
- Removed the `Connection` methods `connect_controlplane_request()`, `artifact_controlplane_request()`, `resolve_kafka_cluster_id()` and `artifact_scope()`. They were never documented as public: they only existed as hooks for the connector and artifact service APIs, which now receive a request callable, the environment id and (for connectors) a cluster-id resolver or (for artifacts) the cloud, region and endpoint at construction instead (`ConnectorApi`/`ArtifactsApi` are still obtained through `Connection`).
- Removed the undocumented `Connection.create_connector()`, `get_connector()`, `delete_connector()`, `pause_connector()` and `resume_connector()` passthroughs. Use `Connection.get_connector_api()`, the counterpart of `get_artifacts_api()`, and call `.create()`, `.get()`, `.delete()`, `.pause()` and `.resume()` on it. (#235) The `confluent_sql.service_api` module and the `ControlPlaneContext` and `ArtifactsContext` protocols are removed with them. (#235)
- `connect()` and `Connection.__init__()` no longer accept `http_timeout_secs`. The setting moved into the new frozen `Timeouts` dataclass (`confluent_sql.Timeouts`, defined in the new `confluent_sql.connect_options` module): replace `http_timeout_secs=5` with `timeouts=Timeouts(httpx_request_timeout_secs=5)`. `connect()` defaults `timeouts` to `DEFAULT_TIMEOUTS`; `Connection.__init__()` has no default and requires a `timeouts` keyword argument. Invalid values still raise `InterfaceError`, now naming the field (`Timeouts.httpx_request_timeout_secs must be positive, got 0`). `Connection.http_timeout_secs` remains as a read-only shorthand for `connection.timeouts.httpx_request_timeout_secs`. (#236)
- `confluent_sql.oauth.__all__` shrinks to the supported public surface: `OAuthMetrics` and `discard_login`, the function behind the documented `confluent_sql.oauth_discard_login()`, which is unchanged and remains the way to call it. (#313)

### Added

- `cloud_provider` and `cloud_region` may now be omitted from `connect()` when the connection has control-plane reach (a global API key or `auth="oauth"`) and `database` (or `database_kafka_cluster_id`) is given. The lookup runs during `connect()`, so no match, several matches (`AmbiguousClusterError`, below) or a lookup failure surface there. Supplying only one of `cloud_provider` / `cloud_region` no longer raises when inference is possible: the other half is filled in from the cluster and the one supplied is checked against it (`ClusterMismatchError`, below), as is a `database` supplied beside a `database_kafka_cluster_id`; a complete provider+region pair is still trusted with no lookup. Private networking is not derivable, so private-link users keep passing `endpoint` (a cluster that looks private-only, attached to a network with no public access point, draws a warning to do so); BYOIDC and non-global API keys keep today's requirements, with the `InterfaceError` now naming the inference route as well. (#310)
- `ClusterMismatchError`, a subclass of `OperationalError` importable from `confluent_sql`, raised from `connect()` while cloud and region are being inferred when a supplied `database`, `cloud_provider` or `cloud_region` disagrees with the Kafka cluster the driver resolved. It carries the cluster as `.cluster_id` and every disagreement as `.mismatches` (`(parameter, supplied, actual)` triples; `.parameters` for just the names). Nothing is checked on paths that make no lookup (explicit `endpoint`, or a complete provider+region pair). (#310)
- `AmbiguousClusterError`, a subclass of `OperationalError` importable from `confluent_sql`, raised when several Kafka clusters in the environment share the connection's `database` name. It carries the candidates as `.clusters` (`(cluster_id, cloud, region)` triples; `.cluster_ids` for just the ids), so callers can catch it by type and pick one to pass as `database_kafka_cluster_id`. (#310)
- `AmbiguousOrganizationError`, a subclass of `OperationalError` importable from `confluent_sql`, raised when `organization_id` is omitted and the credential can reach more than one organization. It carries the candidates as `.organizations` (`(id, display_name)` pairs; `.organization_ids` for just the ids) and names them in its message, so callers can catch it by type instead of matching message text, and pick one to pass as `organization_id`. (#311)
- `ConnectorApi` and `TableflowApi` are now importable from `confluent_sql` (as `ArtifactsApi` already was), so callers can annotate what `get_connector_api()` and `get_tableflow_api()` return. (#289)
- `RequestTimeoutError`, a subclass of `OperationalError` importable from `confluent_sql`, raised when an individual HTTP request times out. Existing `except OperationalError` handlers keep working. (#236)

- `Timeouts.statement_results_response_wallclock_secs` (default 30.0), passed as `connect(..., timeouts=Timeouts(statement_results_response_wallclock_secs=...))`: the most wall-clock time a blocking result read spends getting one response to a fetch of statement results, however many timed-out attempts that takes. It is not a cap on a read's total duration. Override a single field with `dataclasses.replace(DEFAULT_TIMEOUTS, statement_results_response_wallclock_secs=60)`. A window no longer than `httpx_request_timeout_secs` leaves no room for a retry, so `Timeouts` emits a `UserWarning` for it. (#236)

### Fixed

- `confluent_sql.paramstyle` now reads `"format"` (positional `%s` placeholders, which is what the driver has always accepted) instead of the incorrect `"pyformat"`. Code that branches on `paramstyle` (e.g. SQLAlchemy-style dialect detection) now sees the truth. (#223)
- Under `auth="oauth"`, an omitted `organization_id` is no longer taken silently from the login's default organization, which for a multi-organization user led to a confusing "environment not found" failure much later. The driver now lists the user's organizations (`GET /org/v2/organizations`) as part of the login, during `connect()`, applying the rule it already used for a global API key: exactly one is used, and more than one raises `AmbiguousOrganizationError`. That is a behavior change for multi-organization OAuth users who omitted `organization_id`: they now get the error from `connect()` and must pass `organization_id`. The login is refused along with the connection, so retrying with `organization_id` in the same process works (at the cost of a second browser login). A `connect()` that reuses an established login inherits its organization without listing again. A global key now behaves the same way: where an omitted `organization_id` used to be inferred lazily on first use of the connection, `connect()` now lists the organizations itself and raises `AmbiguousOrganizationError` (instead of a bare `OperationalError` from some later call) when several are reachable, so the failure moves from first use to `connect()` and costs one extra GET per `connect()` (message text changed; no organizations visible still raises `OperationalError`). (#311)
- Inside a timed wait (`Cursor.execute()`, the `wait_for_*` and `timeout=` calls) and a blocking result read's `statement_results_response_wallclock_secs` window, each HTTP request's timeouts are now capped at the time the wait has left, so a slow request can no longer overrun the wait's `timeout` by up to one `httpx_request_timeout_secs`. The cap applies to each of httpx's connect/read/write/pool timeouts separately, not to the request as a whole (httpx has no total-request deadline), so a server that trickles bytes can still run a little over. A retried GET also stops retrying once that deadline cannot outlast its next backoff, so neither a request nor a backoff sleep runs past it. (#236)
- A single slow status poll (an `httpx` connect/read/write/pool timeout, e.g. against a cold compute pool) no longer aborts `Cursor.execute()`'s readiness wait, `stop_statement(wait_for_stopped=True)`, the Tableflow `wait_for_running`/`wait_for_removal` waits, or the Connect (create/pause/resume/delete) and Artifacts (delete) waits. Such a poll is treated as "no news yet" and polled again until the call's own `timeout` expires. (#236)
- A single slow results-page fetch no longer aborts blocking reads of a statement's results (iterating a cursor, `fetchall()`, and snapshot-mode `fetchone()`/`fetchmany()`). The page is requested again, and `RequestTimeoutError` is raised only once timeouts have gone on for the connection's `Timeouts.statement_results_response_wallclock_secs` (default 30 seconds) of wall-clock time. Streaming-mode `fetchone()`/`fetchmany()` still make at most one request and raise `RequestTimeoutError` as before; the failed fetch leaves the cursor untouched, so calling again retries the same page. (#236)
- Idempotent GETs against the Connect, Tableflow, CMK and organization-lookup control-plane routes are now retried on transient transport errors (connection resets) and transient HTTP statuses (429/500/502/503/504), as Flink-gateway and Artifacts GETs already were. Mutating requests are still sent once. (#235)

## 0.8.0, 2026-10-30

### Changed - Breaking

- `Connection.__init__`'s positional parameters are reordered: `organization_id` now comes after `cloud_provider`/`cloud_region`/`endpoint` (previously it was second, right after `environment_id`).

### Added

- Interactive browser login: `connect(auth="oauth", ...)` signs in once through your browser instead of requiring API keys, and the login is shared by every connection in the process. `organization_id` is optional. While the login is in progress the driver listens on the fixed loopback port `127.0.0.1:26642`, which must be free (otherwise `OAuthLoginError` with reason `PORT_IN_USE`). See the README and `examples/interactive_oauth_login.py` (#150).
  - `confluent_sql.oauth_discard_login()`: discard the process's shared interactive OAuth login. Closing a `Connection` never does this; the next `connect(auth="oauth", ...)` opens the browser again. (#150)
  - `connect(..., reauth="auto"|"raise")` (with `auth="oauth"` only): what to do once an OAuth session can no longer be refreshed. `"auto"` (default) opens the browser for a fresh login and retries the request; `"raise"` raises `ReauthenticationRequired` instead, for unattended runs. (#150)
  - New exceptions, all subclasses of `OperationalError` and importable from `confluent_sql` (#150):
    - `OAuthLoginError`: the interactive browser login could not complete. Its `reason` is an `OAuthLoginFailure`: `TIMED_OUT`, `PORT_IN_USE`, `AUTHORIZATION_DENIED`, `SERVER_ERROR`, or (on re-authentication) `USER_MISMATCH`.
    - `OAuthTokenEndpointError`: the auth service's token endpoint rejected a request. Carries the OAuth `error_code` (e.g. `"invalid_grant"`) and `http_status_code`.
    - `ReauthenticationRequired`: the session can only be recovered by a fresh login. Its `reason` is a `ReauthenticationReason`: `ABSOLUTE_EXPIRY` (the ~8h session limit) or `REFRESH_REJECTED`.

### Changed

- `organization_id` is now genuinely optional on both `connect()` and `Connection()` when it can be self-discovered (configured to use either oauth or a global API key).
- Direct `Connection()` construction's `organization_id` requirement (introduced in 0.6.0, #213) does not apply under `auth="oauth"`, which discovers the organization from the interactive login's session.

## 0.7.0, 2026-10-19

### Added

- `Connection.dry_run_statement(statement_text, *, mode=ExecutionMode.SNAPSHOT, compute_pool_id=None)`: validate a statement with Flink's `sql.dry-run` in a single request, without running or storing it, and return the resulting `Statement`. The returned `Statement`'s `schema` and `is_append_only` may then be of interest to the caller. Raises `OperationalError` with the server's detail if Flink rejects the statement. (#246)
- New property `Statement.is_dry_run`: whether the statement was submitted with the `sql.dry-run` statement property. (#246)
- Support for the Flink Artifact API (`/artifact/v1/flink-artifacts` and `/presigned-upload-url`), for uploading UDF packages (a JAR, or for Python a ZIP) to Confluent Cloud.
  See `examples/artifact_upload_example.py` for a full example of packaging, uploading and calling a Python UDF artifact end to end.
  Artifact calls authenticate with a global key, or a dedicated Cloud resource management key via the new `cloud_api_key`/`cloud_api_secret` parameters of `connect()`.

### Changed

- `Cursor.execute()` rejects `sql.dry-run` property being supplied as True with an `InterfaceError` pointing to use `Connection.dry_run_statement()` instead. Previously, valid SQL raised `StatementNotFoundError` (the cursor polled for a statement the server never stores) and invalid SQL raised `OperationalError`. (#246)

## 0.6.0, 2026-09-29

### Changed - Breaking

- `Connection.enable_tableflow()`: Renamed the `tableflow_formats` parameter to `table_formats`. Update calls from `enable_tableflow(tableflow_formats=...)` to `enable_tableflow(table_formats=...)`. (#214)
- `TableflowTopicSpec.config`: Now parsed as a typed `TableflowTopicConfig` instead of being left as a raw mapping. If you need unmodeled wire fields, read `topic.spec.raw.get("config")` instead. (#214)

### Added

- Support for enabling TableFlow against GCP/GCS. Use kind=`"GoogleCloudStorage"` and new related class `GcsStorage`, peer to ByobAwsStorage/AzureAdlsStorage/ManagedStorage. See new example `examples/tableflow_gcs_example.py` for more details. (#239)
- Ability to adjust an existing TableFlow configuration: `Connection.update_tableflow(table_name, *, table_formats=None, config=None, wait_for_running=True, timeout=300)` updates an already-enabled Tableflow topic's `table_formats`/`config` in place via `PATCH /tableflow/v1/tableflow-topics/{display_name}`, avoiding the disable/re-enable cycle `enable_tableflow` would otherwise require. `None` (the default) means "leave unchanged," for both of this method's own arguments and for each of `config`'s own sub-fields. `storage`/`display_name` remain immutable and have no in-place path; a caller needing to change either must recreate the topic. By default blocks until the topic returns to `RUNNING`; pass `wait_for_running=False` to return as soon as the update is accepted. Raises `TableflowTopicNotFoundError` if Tableflow isn't enabled for the table. (#214)
- Support for the new VARIANT type: VARIANT result columns are now decoded into typed Python values instead of raising `NotImplementedError`. An OBJECT becomes a `dict`, an ARRAY a `list`, and each scalar its matching Python type (`bool`, `int`, `float`, `Decimal`, `str`, `date`, `time`, `datetime`, `bytes`). Nanosecond-precision timestamps are truncated to microseconds. An undecodable node is returned as the new `UndecodableVariant`. VARIANT is not yet supported as a statement parameter (Flink has no VARIANT literal syntax).
- `Statement.warnings` exposes non-fatal warnings (`severity`, `created_at`, `reason`, `message`) reported by the server for a statement, parsed from `status.warnings` into a list of `StatementWarning`. `Cursor.warnings` is a convenience that delegates to `cursor.statement.warnings`, returning an empty list before a statement has been executed; unlike most cursor state, it remains readable after `Cursor.close()`. (#234)

### Fixed

- Type conversion methods across `types.py` now consistently raise dbapi-mandated exceptions (`DataError`, `InterfaceError`) rather than a bare builtin (`ValueError`, `decimal.InvalidOperation`) for problems with a Flink response value, a Python value that can't be represented as a Flink SQL literal, or a converter misconfigured with the wrong column type. (#204)
- `stop_statement(wait_for_stopped=True)` (the default) on a statement that had already reached FAILED on its own -- before the stop was ever requested -- no longer raises `OperationalError`. The blocking wait mistook "the statement is currently FAILED" for "the statement transitioned to FAILED while we were waiting for it to stop," when the former is really the same "already terminal, nothing to stop" success the `Statement`-object short-circuit already returns for a cached terminal statement; only a transition *into* FAILED partway through the wait is a genuine failure to stop cleanly. (#203)

### Changed

- Pushed the remaining `connect()`-only validation (`environment_id` and the endpoint-vs-`cloud_provider`/`cloud_region` requirement) down into `Connection.__init__()` as the single source of truth, so `connect()` and direct `Connection()` construction validate uniformly. `connect()` callers see no new errors; direct `Connection()` construction now fails fast with the same `InterfaceError`s (and the more specific per-field message for missing cloud info) instead of deferring to a confusing server-side failure later. (#213)
- **Behavior change for direct `Connection()` construction:** `organization_id` validation is now centralized in `Connection.__init__()` as well, extending the same fail-fast treatment to the constructor. Constructing a `Connection` directly with an empty `organization_id` and no global key now raises `InterfaceError("Organization ID is required")` rather than being silently accepted, and the `organization_id` property's former "no global key → return `""`" fallback has been removed as now-unreachable. 
- `Statement.can_fetch_results()`'s snapshot-mode branch is now kind/trait-based (schema presence, `is_pure_ddl`, `is_bounded`, `is_append_only`) instead of unconditionally waiting for a terminal phase -- the same logic streaming mode already used. A bounded, append-only snapshot query that actually produces a result set (e.g. a plain projection) is now reported ready as soon as the statement reaches `RUNNING`, instead of blocking `Cursor.execute()` / `Connection.execute_snapshot_ddl()` until `COMPLETED`. Bounded, non-append-only snapshot queries (aggregations that could still retract) and any statement with no result schema at all -- `INSERT INTO`, snapshot CTAS (`CREATE TABLE ... AS SELECT`), and other DML/DDL that produces no rows -- are unaffected and still wait for terminal, since a finite write or population job isn't guaranteed to have landed until then (unlike its streaming counterpart, which may run forever and is ready once RUNNING). This can make `Cursor.execute()` and iteration/`fetchall()` return sooner for snapshot-mode queries that produce a result set. (#205)

### Removed

- The `dbname` parameter of `connect()`, deprecated in favor of `database` since 0.2.0, has been removed. Passing `dbname=` now raises `TypeError` for an unexpected keyword argument instead of emitting a `DeprecationWarning`. Use `database=` instead.

## 0.5.5, 2026-09-09

### Fixed

- `TableflowTopicConfig.to_spec()` now serializes `retention_ms`/`data_retention_ms` as strings rather than ints -- the API rejects non-string values for both, since the schema types them as int64, string-encoded to dodge JS/IEEE-754 double precision loss. (#215)

## 0.5.4, 2026-09-08

### Changed

- `connect()` no longer raises `InterfaceError` when both `endpoint` and `cloud_provider`/`cloud_region` are provided. A provided `endpoint` simply makes `cloud_provider`/`cloud_region` unnecessary rather than actually conflicting with it, so this now logs a warning ("No need to provide cloud_provider or cloud_region when also providing endpoint. Only using endpoint.") and proceeds using `endpoint`. (#210)

## 0.5.3, 2026-08-27

### Fixed

- `Statement.from_response()` no longer raises `OperationalError` for a `PENDING` statement with no `status.traits`, which can possibly happen. (#194)

## 0.5.2, 2026-08-26

### Fixed

- `Statement.is_pure_ddl` / `_PURE_DDL_KINDS` now include `CREATE_MATERIALIZED_TABLE`, `CREATE_OR_ALTER_MATERIALIZED_TABLE`, `ALTER_MATERIALIZED_TABLE` (the bare, query-evolving form), and `DROP_MATERIALIZED_TABLE`.
  - Previously these kinds weren't classified as pure or impure DDL, so in **streaming** execution mode, `Statement.can_fetch_results` fell through to the "ready when RUNNING" branch used for CTAS -- meaning a streaming-mode `Cursor.execute()` (and therefore `Connection.execute_streaming_ddl()`) on one of these statements could in principle return control as soon as the statement was RUNNING rather than waiting for it to reach a terminal phase, the same way `execute_streaming_ddl()` correctly waits out a genuinely perpetual CTAS job's RUNNING phase. Snapshot execution mode (the default, and what `execute_snapshot_ddl()` always uses) was unaffected -- it already waits for a terminal phase regardless of `is_pure_ddl`.

## 0.5.1, 2026-08-25

### Fixed

- Streaming changelog compressor fixes for nontrivial changelog streams written to Kafka topics with multiple partitions:
  - The changelog compressor for streaming non-append-only queries **without** upsert columns (`cursor.changelog_compressor()` on a keyless result, e.g. a global aggregation) no longer raises `InterfaceError` on legitimately out-of-order changelog events. When such a changelog is sinked to a multi-partition keyless topic, partitions are assigned by whole-row hash, so an updated row's `+U`/`-D` spelling can land on a different partition than its original `+I`/`-U` spelling; since Kafka only guarantees ordering within a partition, the events can be observed in a surprising order across spellings (a `+U` before its logical `-U`, or a `-D` before a later `+I`). The compressor previously assumed each `UPDATE_BEFORE` was immediately followed by its `UPDATE_AFTER` and failed on those sequences. It now treats the two additive ops (`+I`, `+U`) as inserts and the two retracting ops (`-U`, `-D`) as deletions, makes no ordering assumptions across different rows' spellings, and converges to the correct result set (intermediate snapshots may transiently show an extra row). Adds `Op.treat_as_insert` / `Op.treat_as_delete` helper properties. (#184)
  - The changelog compressor for streaming non-append-only queries **with** upsert columns (`cursor.changelog_compressor()` on a keyed result, e.g. a `GROUP BY`) no longer raises `InterfaceError` when an unrelated key's changelog event arrives between one key's `UPDATE_BEFORE` and its own `UPDATE_AFTER`. A consumer reading a keyed upsert topic drains multiple partitions per poll; same-key events stay ordered (a key always hashes to the same partition), but a single fetch batch can still interleave *different* keys' events. The compressor previously modeled `UPDATE_BEFORE`/`UPDATE_AFTER` as a single-slot pending pair that had to be adjacent, and failed on that interleaving even though nothing was actually wrong. `UPDATE_BEFORE` is now treated as an unconditional no-op (it carries no information the matching insert/update doesn't already supply under key-based upsert semantics), and `UPDATE_AFTER` is handled exactly like `INSERT` (last write for the key wins); `DELETE` is unaffected and still validates that the key exists. As part of the same cleanup, the now-unused pending-update tracking hooks are removed from the shared compressor base class. (#185)

## 0.5.0, 2026-08-07

### Added

- `connect()`/`Connection()` accept a `local_time_zone` keyword argument that seeds a read/write `Connection.local_time_zone` property: a connection-level default for the `sql.local-time-zone` statement property, applied to every statement created by the connection unless that statement's own `properties=`/`StatementProperties` sets `local_time_zone`, which takes precedence.
- `StatementProperties` -- a frozen, keyword-only dataclass giving a typed, autocomplete-friendly way to set the curated statement options instead of hand-building a `sql.*` dict. Fields (all optional): `snapshot_write_mode`, `state_ttl` (a `timedelta`, rendered to a Flink duration such as `"3600 s"`), `scan_startup_mode`, `local_time_zone`, plus an `extra` dict escape hatch for options not yet modeled. Only set fields are emitted, so an instance never pins a default nor collides with the driver-owned overlay. The enum-typed fields also accept a bare `str` so a Flink value newer than this driver can still be passed; a wrong-property enum value, a field of the wrong Python type, or an `extra` key that duplicates a modeled field, raises at construction. `extra` is copied into a read-only mapping, so the frozen guarantee holds after construction too. Pass one anywhere a `properties=` dict is accepted (`Cursor.execute`, `execute_snapshot_ddl`, `execute_streaming_ddl`, ...); it is downgraded to a dict and validated identically. Adds the `ScanStartupMode` value enum (`earliest-offset`/`latest-offset`/`timestamp`/`specific-offsets`). (#163)
- New module `confluent_sql.statement_properties` gives statement `SET` options a discoverable, type-checkable face alongside the existing open-ended `PropertiesDict`. `Property` is a `str` enum of the `sql.*` option keys from the [SET-options reference](https://docs.confluent.io/cloud/current/flink/reference/statements/set.html) (e.g. `Property.SNAPSHOT_WRITE_MODE`); `SnapshotWriteMode` (`default`/`fast-write`) and `SnapshotMode` (`now`/`off`) enumerate the fixed value sets, sharing the `PropertyValue` base. Members are `str` instances that compare, hash, JSON-serialize, and stringify as their wire string, so they drop straight into a `properties=` dict with no `.value` unwrapping. `PropertiesDict` now advertises `Property` keys and `PropertyValue` values. (#162)
- class `Connection` now has methods to enable / inspect / disable [Tableflow](https://www.confluent.io/product/tableflow/) materialization of the Kafka topic backing a Flink table (#117). Tableflow-enabled topics/tables can be snapshot queried in an optimized fashion.
  - `Connection.enable_tableflow(table_name, *, tableflow_formats, storage, config=None, wait_for_running=True, timeout=300)` adds an Iceberg/Delta sink. `tableflow_formats` takes a single `TableFormat` (e.g. `TableFormat.ICEBERG`) or a collection for several; `storage` is one of `ManagedStorage()` (zero-config), `ByobAwsStorage`, or `AzureAdlsStorage`; `config` is an optional `TableflowTopicConfig`. By default it blocks until the topic reaches `RUNNING`; pass `wait_for_running=False` to return as soon as the create is accepted (topic in `PENDING`). Raises `TableflowTopicAlreadyExistsError` if Tableflow is already enabled.
  - `Connection.get_tableflow(table_name)` returns the current `TableflowTopic` (phase, spec, status), raising `TableflowTopicNotFoundError` if Tableflow is not enabled for the topic.
  - `Connection.disable_tableflow(table_name, *, wait_for_removal=True, timeout=300)` tears the sink down (all-or-nothing in v1, no per-format disable). By default it blocks until the topic is confirmed gone; pass `wait_for_removal=False` to return as soon as the delete is accepted.
- `organization_id` is now optional in `connect()`/`Connection()` when a global API key is supplied: if omitted, it's inferred via `GET /org/v2/organizations` -- lazily, on first use of the connection (not at `connect()` time) -- and used when exactly one organization is visible to the key. Raises `OperationalError` on first use if zero or multiple organizations are visible. Unchanged (still required, validated eagerly by `connect()`) for a Flink-region-only key or a dedicated Tableflow/Connect key, neither of which has `/org/v2` reach. (#132)
- BYOIDC bearer-token authentication for the Flink data plane: `connect()`/`Connection()` now accept an `external_access_token` / `identity_pool_id` pair, letting you authenticate with a bearer token minted by your own OAuth/OIDC identity provider (an "external" token) instead of a Confluent API key + secret. The `external_access_token` name mirrors the Confluent Flink Table API plugin's `client.oauth.external-access-token` option. When supplied, every Flink request carries `Authorization: Bearer <external_access_token>` and `Confluent-Identity-Pool-Id: <identity_pool_id>`. The two are mutually exclusive with every API-key parameter and must be provided together. Scope is the Flink data plane only -- Confluent's authorization model accepts no external token on the control-plane routes this driver calls, so Tableflow, Connectors, and the CMK cluster-id lookup fail closed under BYOIDC (they require an API-key connection), and `organization_id` stays mandatory (there is no control-plane reach to infer it). The token is used verbatim with no refresh; an expired token starts failing requests (surfaced as `OperationalError`) and the connection must be re-opened with a fresh token. (#100)

### Fixed

- Every network-level transport failure from the Flink gateway (`httpx.ConnectError`, `httpx.ReadError`, `httpx.RemoteProtocolError`, timeouts, etc.) is now translated to `OperationalError` instead of leaking the raw `httpx` exception -- this applies uniformly to idempotent GETs (once #137's retry budget is exhausted) and to non-idempotent POST/PATCH/DELETE calls (statement submission, `stop_statement()`, `delete_statement()`), matching the DB-API v2 contract that every exception the driver raises is one of `confluent_sql`'s own `Error` subclasses. The original exception remains available via `__cause__`. (#138)

## 0.4.2, 2026-07-17

### Changed

- Snapshot queries on Confluent Cloud Flink SQL are now Generally Available. Removed the Early Access warning previously emitted on first creation of a snapshot-mode cursor, along with the Early Access advisories throughout the documentation (`README.md`, `ARCHITECTURE.md`, `DBAPI_EXTENSIONS.md`, `STREAMING.md`). (#119, #160)

## 0.4.1, 2026-07-07

### Fixed

- Idempotent GET requests (`list_statements()`'s page-fetch loop, `get_statement()`, and result-page fetching) now retry transient transport errors -- connection resets (`httpx.NetworkError`) and servers that close pooled connections without responding (`httpx.RemoteProtocolError`) -- up to 3 times with a short exponential backoff, instead of failing on the first blip. POST/PATCH/DELETE requests (statement submission, `stop_statement()`, `delete_statement()`) are deliberately left unretried, since re-issuing them after a connection reset could double-submit or double-mutate state. (#137)
- The same idempotent GET requests now also retry transient HTTP response statuses (429, 500, 502, 503, 504), not just transport-level exceptions -- a request that reaches Confluent Cloud but gets a momentarily-overloaded gateway response was previously failing on the first such response instead of being retried like a dropped connection. (#140)
- Increased the default HTTP timeout from 5 to 10s for safety. `connect()` and `Connection.__init__()` no longer accept explicit `None` for `http_timeout_secs`.

## 0.4.0, 2026-06-15

### Added

- Support for "Global" Confluent Cloud API keys: `confluent_sql.connect()` (and `Connection`) now accept `global_api_key` / `global_api_secret`. A Global key works against every route this driver touches, so it is preferred over a Flink Region key when both are supplied. `flink_api_key` / `flink_api_secret` remain supported and are now optional; at least one fully-specified pair must be provided. If both pairs are supplied, the Global pair is used (and the Flink pair ignored, with a warning); a half-specified pair (key without secret, or vice versa) is rejected. (#112)
- Support for "poolless Flink": `confluent_sql.connect()` now treats `compute_pool_id` as optional. Statements submitted w/o their own overriding `compute_pool_id` via a connection w/o a default compute pool id will make use of the default compute pool in the environment+cloud region (provisioning one if necessary). See [the Confluent documentation](https://docs.confluent.io/cloud/current/flink/concepts/compute-pools.html#default-compute-pools) for more details.
- New `Connection.stop_statement(statement, *, wait_for_stopped=True, timeout=300)` method to stop a running statement without deleting it, leaving the statement resource around for inspection (unlike `delete_statement()`, which also destroys it). Accepts a statement name or a `Statement` object. By default it blocks until the statement reaches `STOPPED`; pass `wait_for_stopped=False` to return as soon as the stop is accepted. A matching `Cursor.stop_statement()` stops the cursor's current statement. New `Statement.is_stopped`, `Statement.is_stopping`, and `Statement.stop_requested` properties expose the relevant state. (#61)

### Changed

- `Connection.list_statements()`:
  - New optional parameter `compute_pool_id` to list statements only in a single compute pool (otherwise environment-wide).
  - New optional parameter `name_contains: str` to filter statements server-side to those whose name contains the given substring (case-sensitive).
  - Existing parameter `label` is now optional.
  - The end result is that callers can now provide between zero and all of the possible kwargs to vary between 'no filtering at all, return all current statements in the environment' and 'apply all the possible filters as if ANDed together.'

## 0.3.1, 2026-05-21

### Added

- New `http_timeout_secs` parameter for `connect()` to let the caller control how long to wait in HTTP requests.

## 0.3.0, 2026-04-09

### Changed - Breaking

- `connect()` / `Connection.__init__()`: Renamed `environment` parameter to `environment_id` to clarify that an environment ID (_not_ name) is expected. The internal attribute `Connection.environment` has also been renamed to `Connection.environment_id`. Update all calls from `connect(environment="env-123")` to `connect(environment_id="env-123")`. (#92)
- `Cursor.execute()` and peers: Respelled and re-typed the `statement_label: str | None` parameter to be `statement_labels: list[str] | None` to allow multiple labels to be applied to a statement, including `HIDDEN_LABEL`.

### Added

- New `Connection.get_statement(statement)` method to retrieve statement metadata by name or refresh a Statement object with the latest server state. Accepts either a statement name (string) or a Statement object. Returns a Statement object with current phase, schema, and execution traits. (#86)
- New `StatementNotFoundError` exception, a subclass of `OperationalError`, raised by `Connection.get_statement(statement)` when attempting to retrieve a statement that does not exist. Provides programmatic access to the statement name via the `statement_name` attribute.
- New constant `confluent_sql.HIDDEN_LABEL` used for driving `Cursor.execute()` to indicate that the statement should be hidden in default listings in Confluent Cloud UIs. This feature is intended to be used for minor queries, such as when investigating `INFORMATION_SCHEMA`.
- Added documentation regarding use of `connect(endpoint=)` parameter to make use of private networking endpoints (README.md, docstrings).

## 0.2.0, 2026-03-26

### Changed

- Respelled the `connect()` parameter `dbname` to `database`. The old spelling `dbname` is deprecated and will be removed in after one release cycle.
- Class `SqlNone` now gracefully strips trailing `NOT NULL` constraints from type names (case-insensitively), so that `str(SqlNone("DATE NOT NULL"))` returns valid FlinkSQL `"cast (null as DATE)"`.
- `connect()` is now keyword-only callable.
- The `host` parameter for `Connection.__init__()` has been renamed to `endpoint`.
- Clarified and improved documentation around Flink region API key use.

### Added

- New optional keyword parameter `properties: PropertiesDict | None` on `Cursor.execute()` and related methods to allow callers to provide [statement execution properties](https://docs.confluent.io/cloud/current/flink/reference/statements/set.html#table-options). Note: connection or cursor-level properties for default catalog, database, and execution mode cannot be overridden by this parameter.
- New optional `endpoint` parameter on `connect()` and `Connection.__init__` to allow users to specify a custom Confluent Cloud API base endpoint (e.g., for private networking, staging, etc.). Mutually exclusive with (`cloud_provider`, `cloud_region`) -- either `endpoint` or (`cloud_provider`, `cloud_region`) must be provided. This replaces the `host` parameter in `Connection.__init__()`. (#66)

### Removed

- The unused control-plane `api_key` and `api_secret` `connect()` parameters have been removed. The Flink Region API key params `flink_api_key` and `flink_api_secret` remain.

## 0.1.x

Early access release of the driver.

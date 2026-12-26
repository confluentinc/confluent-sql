"""
Cursor module for Confluent SQL DB-API driver.

This module provides the Cursor class for executing SQL statements and
retrieving results from Confluent SQL services.
"""

from __future__ import annotations

import logging
import sys
import warnings
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, Generic, TypeAlias, TypeGuard, overload

# TODO(python-3.13-floor): `typing.TypeVar` only accepts `default=` (PEP 696) from Python 3.13, so
# until our minimum Python is 3.13 we take `TypeVar` from `typing_extensions`, a dependency declared
# in pyproject.toml for `python_version < '3.13'` only. When `requires-python` rises to >=3.13:
#   1. Replace this whole if/else with `from typing import TypeVar` (add it to the `typing`
#      import above), and drop the `import sys` if nothing else uses it.
#   2. Delete the `typing_extensions` line from `dependencies` in pyproject.toml, and re-lock.
#   3. Note the dependency's removal under "Removed" in that release's changelog section (leave the
#      0.11 "Added" entry alone; released changelog history is not rewritten).
# Find every site with: grep -rn "python-3.13-floor" src pyproject.toml
if sys.version_info >= (3, 13):
    from typing import TypeVar
else:
    from typing_extensions import TypeVar

from .changelog_compressor import ChangelogCompressor, create_changelog_compressor
from .context import BACKGROUND, Context
from .exceptions import (
    InterfaceError,
    OperationalError,
    ProgrammingError,
    StatementNotFoundError,
)
from .execution_mode import ExecutionMode
from .polling import poll_until
from .result_readers import (
    AppendOnlyResultReader,
    ChangelogEventReader,
    ChangeloggedRow,
    FetchMetrics,
    ResultReader,
    ResultTupleOrDict,
    StatementResultTuple,
)
from .statement import Statement, StatementWarning, raise_if_broken, raise_if_pool_exhausted
from .statement_properties import Property, StatementProperties, validate_properties_dict
from .types import PropertiesDict, StrAnyDict, convert_statement_parameters

if TYPE_CHECKING:
    from .connection import Connection

logger = logging.getLogger(__name__)

ResultRow: TypeAlias = (
    ResultTupleOrDict
    | ChangeloggedRow[StatementResultTuple]
    | ChangeloggedRow[StrAnyDict]
    | ChangeloggedRow[ResultTupleOrDict]
)
"""A single row of results returned from a cursor fetch or iteration.
Can be a dict or tuple depending on cursor configuration and statement schema, or a ChangeloggedRow
containing the changelog operation and a dict or tuple if the statement is not append-only."""


RowT_co = TypeVar("RowT_co", covariant=True, bound=ResultRow, default=ResultRow)
"""The type of row a `Cursor` yields."""


class Cursor(Generic[RowT_co]):
    """
    A cursor for executing SQL statements and retrieving results.

    This class provides methods for executing SQL statements and fetching
    results from a Confluent SQL service connection.

    Result Consumption Methods
    --------------------------
    Two approaches are available for consuming query results, with different
    blocking behaviors in streaming mode:

    1. **Iteration (for row in cursor):**
       - Always blocking, waits for data to become available
       - Suitable for consuming complete result sets
       - Will retry fetching until data arrives or stream ends

    2. **Fetch methods (fetchone/fetchmany/fetchall):**
       - Snapshot mode: Blocking (traditional DB-API behavior)
       - Streaming mode: Non-blocking for fetchone/fetchmany (single request max)
       - Use cursor.may_have_results to check if more data might come

    For streaming queries, choose based on your use case:
    - Continuous consumption: Use iteration
    - Polling/async patterns: Use fetch methods with may_have_results

    Result Type Determination
    -------------------------
    The cursor exposes properties to help determine what type of results will be returned:

    - `cursor.as_dict`: True if rows are dicts, False if tuples
    - `cursor.execution_mode`: SNAPSHOT or STREAMING_QUERY
    - `cursor.is_streaming`: True if in streaming mode (convenience for execution_mode check)
    - `cursor.returns_changelog`: True if results are ChangeloggedRow namedtuples
    - `cursor.statement.is_append_only`: True if only INSERT operations (after execute)

    Example:
        cursor.execute("SELECT * FROM orders")
        if cursor.returns_changelog:
            # Results are ChangeloggedRow(op=..., row=...)
            row = cursor.fetchone()
            if row:
                op, data = row  # Unpack operation and row data
        else:
            # Results are plain tuples or dicts
            row = cursor.fetchone()  # tuple or dict based on cursor.as_dict

    Typing
    ------
    The class is `Cursor[RowT_co]`, where the type parameter is what `fetchone()`, `fetchmany()`,
    `fetchall()` and iteration yield. Get a precisely typed cursor from the `Connection` factories
    (`cursor()`, `streaming_cursor()` and their `closing_` variants), which are overloaded on
    literal `as_dict` / `mode` arguments:

    - snapshot or streaming query, `as_dict=False` (default):
      `Cursor[StatementResultTuple | ChangeloggedRow[StatementResultTuple]]`
    - snapshot or streaming query, `as_dict=True`:
      `Cursor[StrAnyDict | ChangeloggedRow[StrAnyDict]]`
    - DDL modes: `Cursor[Never]` (they yield no rows)
    - non-literal `as_dict` / `mode`: `Cursor[ResultRow]`, the wide fallback

    Whether a statement is append-only is only known after `execute()`, and a non-append-only
    snapshot (e.g. an aggregation) yields `ChangeloggedRow` too, so it is not part of the type;
    after `execute()`, narrow the cursor with `is_append_only(cursor)` (plain rows from then on),
    or a single row with `isinstance(row, ChangeloggedRow)`.

    The type parameter defaults to `ResultRow`, so a bare `Cursor` annotation means the wide
    `Cursor[ResultRow]`: rows are still type-checked, just as the full union of row shapes. Use
    `is_append_only(cursor)` to narrow it to plain rows.
    """

    def __init__(
        self,
        connection: Connection,
        *,
        as_dict: bool = False,
        execution_mode: ExecutionMode,
    ):
        """
        Initialize a new cursor.

        Args:
            connection: The Connection object this cursor is associated with.
            as_dict: If True, fetch results as dictionaries; otherwise, as tuples.
        """
        self.rowcount = -1
        self._arraysize = 1

        # Cursor state
        self._connection = connection
        self._closed = False
        self._next_page = None
        self._results_as_dicts = as_dict
        self._execution_mode = execution_mode

        # Statement execution state
        self._statement: Statement | None = None
        # Did execute() let the driver name the statement (`dbapi-{uuid4}`, never reused)? Only
        # then may close() look up a statement by name and delete what it finds: see
        # _is_deletable_on_close.
        self._statement_name_is_generated = False
        self._result_reader: AppendOnlyResultReader | ChangelogEventReader | None = None

    @property
    def description(self) -> list[tuple] | None:
        self._raise_if_closed()

        # Required by DB-API: https://peps.python.org/pep-0249/#description
        if self._statement is None:
            return None
        else:
            return self._statement.description

    @property
    def warnings(self) -> list[StatementWarning]:
        """
        Get non-fatal warnings reported by the server for the current statement, if any.

        Returns an empty list if no statement has been executed yet. Unlike most cursor
        operations, this remains readable after the cursor has been closed, since it's a
        pure read of already-cached statement state rather than an I/O operation.
        """
        if self._statement is None:
            return []
        return self._statement.warnings

    @property
    def arraysize(self) -> int:
        """
        Get the number of rows to fetch in a single fetchmany() call.

        Returns:
            The current arraysize value (default: 1).
        """
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        """
        Set the number of rows to fetch in a single fetchmany() call.

        Args:
            value: A positive integer representing the number of rows to fetch.

        Raises:
            InterfaceError: If value is not an integer, or is not a positive number.
        """
        if not isinstance(value, int) or isinstance(value, bool):
            raise InterfaceError(
                f"arraysize must be a positive integer, got {type(value).__name__}"
            )
        if value <= 0:
            raise InterfaceError(f"arraysize must be a positive integer, got {value}")
        self._arraysize = value

    @property
    def statement(self) -> Statement:
        """
        Get the current statement associated with the cursor.

        Returns:
            The current Statement object.

        Raises:
            InterfaceError: If no statement has been executed yet.
        """
        if self._statement is None:
            raise InterfaceError("No statement has been executed yet.")
        return self._statement

    def execute(
        self,
        statement_text: str,
        parameters: tuple | list | None = None,
        *,
        timeout: int = 3000,
        statement_name: str | None = None,
        statement_labels: list[str] | None = None,
        properties: PropertiesDict | StatementProperties | None = None,
        compute_pool_id: str | None = None,
    ) -> None:
        """
        Execute a SQL statement.

        Args:
            statement_text: The SQL statement to execute
            parameters: Parameters for the SQL statement (optional)
            timeout: Maximum seconds to wait for the statement to be ready (default: 3000).
                    A query is ready as soon as the server has accepted it, often while still
                    PENDING (#357), so this also bounds how long the statement may stay PENDING:
                    the fetches that follow keep checking its status meanwhile, and raise
                    `OperationalError` once the timeout runs out, or if the statement fails or
                    its compute pool is exhausted. A snapshot write or DDL statement waits for
                    completion; a streaming one, for RUNNING.
            statement_name: Optional name for the statement (defaults to DB-API UUID
                            if not provided). close() deletes a caller-named statement only if
                            this cursor already saw it settled, never after a fresh lookup by
                            name: a name can be reused, and the API's DELETE can't be made
                            conditional on the statement's identity.
            statement_labels: Optional list of labels for the statement. Labels can be used to
                             group and manage related statements. Each label will be
                             prefixed with "user.confluent.io/" when stored but you only
                             need to provide the label values (e.g., ["my-batch-job", "daily"]).
                             Use Connection.list_statements(label=...) to retrieve statements
                             by label. The special HIDDEN_LABEL constant can be used to mark
                             statements as hidden from default views in UIs and monitoring tools.
            properties: Optional statement properties to set for this execution -- a raw dict or a
                       `StatementProperties` (downgraded to a dict, then validated identically).
                       In a raw dict, keys must be strings and values str, int, or bool;
                       `StatementProperties` accepts richer Python types (e.g. a `timedelta`
                       state_ttl) and renders them to wire values before that validation. System
                       properties (sql.current-catalog, sql.current-database, sql.snapshot.mode)
                       are always set by the driver and cannot be overridden.
            compute_pool_id: Optional compute pool ID to use for this statement execution.
                            If not provided, uses the Connection's default compute_pool_id,
                            if any; otherwise Confluent Cloud Flink runs the statement in the
                            environment+region default compute pool.
                            The compute pool must be accessible to the API key used for the
                            connection. Validation of compute pool accessibility is performed
                            by Confluent Cloud Flink.

        Raises:
            InterfaceError: If the cursor is closed, if invalid properties are provided, or if
                `properties` sets `sql.dry-run` to true (use `Connection.dry_run_statement()`).
            ProgrammingError: If the SQL statement is invalid
            OperationalError: If the statement cannot be executed
            StatementStoppedError: If the statement stops before it is ready (a subclass of
                OperationalError)
        """
        self._raise_if_closed()

        if not statement_text.strip():
            raise ProgrammingError("SQL statement cannot be empty")

        # Validate before touching the previous statement: a caller error (such as scan fields on
        # a snapshot cursor) must not cost them the statement they already have. A dry-run is
        # answered in the POST response and never stored server-side, which doesn't fit the
        # cursor's submit / poll / fetch / delete lifecycle.
        dry_run = validate_properties_dict(properties, execution_mode=self._execution_mode).get(
            Property.DRY_RUN, False
        )
        if str(dry_run).lower() == "true":
            raise InterfaceError(
                f"Cursor.execute() does not support '{Property.DRY_RUN}'; use"
                " Connection.dry_run_statement() to validate a statement without running it"
            )

        # Delete any previous statement if present and in a deletable state
        if self._statement is not None and not self._statement.is_deleted:
            if self._statement.is_deletable:
                self.delete_statement()
            else:
                warnings.warn(
                    "Executing a new statement on a cursor with an existing active"
                    f" statement. The previous statement {self._statement.name} will not be deleted"
                    " automatically.",
                    stacklevel=2,
                )

        # Reset internal state
        self._statement = None
        self._statement_handle = None
        self._result_reader = None
        self.rowcount = -1
        self._next_page = None

        # Now submit the statement ...
        self._statement_name_is_generated = statement_name is None
        self._statement = self._submit_statement(
            statement_text,
            parameters,
            statement_name,
            statement_labels,
            properties,
            compute_pool_id=compute_pool_id,
        )

        if self._statement.is_failed:
            raise OperationalError(
                f"Statement '{self._statement.name}' submission failed:"
                f" {self._statement.status.get('detail', '')}"
            )

        # ... and wait for it to be "ready" (either in a terminal state or running) based on
        # execution mode and statement type.
        self._wait_for_statement_ready(timeout)

    def executemany(self, operation: str, seq_of_parameters: list[tuple | list | dict]):
        # Implement this if needed.
        # XXX: We need to handle multiple statements with a single cursor here,
        #      the logic currently implies each cursor handles a single statement at a time
        raise NotImplementedError("executemany not implemented")

    def _raise_if_ddl_mode(self):
        """Raise if cursor is in a DDL mode that doesn't support result fetching."""
        if self._execution_mode.is_ddl:
            raise InterfaceError(
                f"Cannot fetch results in {self._execution_mode}. "
                "DDL statements do not produce result sets."
            )

    def _get_result_reader(self) -> ResultReader[Any]:
        """Raise if result reader is not initialized, which should be the case if the
        statement is not append-only or if we haven't successfully waited for the statement to
        be ready."""
        if self._result_reader is None:
            raise InterfaceError(
                "Result reader not initialized. This likely means the statement"
                " is not ready for fetching results yet."
            )  # pragma: no cover

        return self._result_reader

    def fetchone(self) -> RowT_co | None:
        """
        Fetch the next row of a query result set.

        Behavior depends on execution mode:
        - Snapshot mode with bounded queries: Uses traditional blocking behavior,
          fetching additional pages if needed to return a row.
        - Streaming mode or changelog queries: Non-blocking, makes at most one
          server request and returns None if no data is immediately available.

        Important for streaming mode:
            When fetchone() returns None, check cursor.may_have_results to determine:
            - If may_have_results is True: No data currently available, but more may
              arrive later. Continue polling.
            - If may_have_results is False: End of results reached. No more data will
              arrive.

        Timeouts in streaming mode:
            "Non-blocking" means at most one server request, not "returns immediately". If
            rows are already buffered locally, they are returned with no I/O. Otherwise the
            one page fetch runs with no deadline beyond the connection's
            `Timeouts.httpx_request_timeout_secs` (default 10s), which httpx applies to
            each of connect, read, write and pool wait separately -- so one call can take
            longer than that figure -- and it may first sleep out what is left of
            `result_page_fetch_pause_millis` (default 100ms) since the previous fetch.

            A fetch that times out is not retried here: `RequestTimeoutError` (an
            `OperationalError`) is raised straight to the caller. Transient transport
            errors and 429/5xx statuses are still retried (up to 3 times, with a short
            backoff) before surfacing, and that retrying is not bounded by any overall
            deadline either. The `Timeouts.statement_results_response_wallclock_secs`
            tolerance applies only to blocking reads, not to this path.

            The failed fetch leaves the cursor untouched, so it is safe to call
            fetchone() again: the same page is requested again. A polling loop that
            wants to ride out a slow server can catch `RequestTimeoutError` and carry on.

            For a blocking read that tolerates slow responses, use
            `next(cursor, None)` (or iterate the cursor) instead: iteration always blocks,
            in streaming mode too, waiting for rows to arrive and retrying a timed-out
            page for up to `statement_results_response_wallclock_secs`.

        Example (streaming mode):
            while True:
                try:
                    row = cursor.fetchone()
                except RequestTimeoutError:
                    continue  # One slow response; the same page is requested again
                if row is not None:
                    process_row(row)
                elif not cursor.may_have_results:
                    break  # End of results
                else:
                    time.sleep(0.1)  # Wait before polling again

        Returns:
            A single row (tuple or dict based on cursor settings) or None if no
            rows are available.

        Raises:
            InterfaceError: If cursor is closed or in DDL mode.
            RequestTimeoutError: In streaming mode, if the page fetch timed out. In snapshot
                mode, only once timeouts have gone on for
                `Timeouts.statement_results_response_wallclock_secs`.
            StatementDeletedError: If the statement has been deleted.
            OperationalError: If the results request otherwise fails.
        """
        self._raise_if_closed()
        self._raise_if_ddl_mode()

        return self._get_result_reader().fetchone()

    def fetchmany(self, size: int | None = None) -> list[RowT_co]:
        """
        Fetch up to 'size' rows from the query result set.

        Behavior depends on execution mode:
        - Snapshot mode with bounded queries: Uses traditional blocking behavior,
          fetching multiple pages if needed to return up to 'size' rows.
        - Streaming mode or changelog queries: Non-blocking, makes at most one
          server request and may return fewer rows than requested.

        Important for streaming mode:
            When fetchmany() returns an empty list, check cursor.may_have_results to
            determine:
            - If may_have_results is True: No data currently available, but more may
              arrive later. Continue polling.
            - If may_have_results is False: End of results reached. No more data will
              arrive.

        Timeouts in streaming mode:
            Same as fetchone(): a streaming fetch makes at most one page request, which can
            still take up to the connection's `Timeouts.httpx_request_timeout_secs` per
            httpx phase (plus a brief pacing sleep), and a timeout is raised as
            `RequestTimeoutError` rather than retried. The cursor is left untouched, so
            calling again re-requests the same page. See fetchone() for details, and for
            `next(cursor)` / iteration as the blocking alternative.

        Example (streaming mode):
            while cursor.may_have_results:
                try:
                    rows = cursor.fetchmany(10)
                except RequestTimeoutError:
                    continue  # One slow response; the same page is requested again
                if rows:
                    for row in rows:
                        process_row(row)
                else:
                    time.sleep(0.1)  # Wait before polling again

        Args:
            size: Maximum number of rows to return. If None, uses cursor.arraysize.

        Returns:
            List of 0 to 'size' rows. In snapshot mode, will attempt to return
            exactly 'size' rows if available. In streaming mode, returns whatever
            is immediately available (possibly empty list).
            Rows are returned as tuples or dicts based on cursor settings.

        Raises:
            InterfaceError: If cursor is closed or in DDL mode.
            RequestTimeoutError: In streaming mode, if the page fetch timed out. In snapshot
                mode, only once timeouts have gone on for
                `Timeouts.statement_results_response_wallclock_secs`.
            StatementDeletedError: If the statement has been deleted.
            OperationalError: If the results request otherwise fails.
        """
        self._raise_if_closed()
        self._raise_if_ddl_mode()

        return self._get_result_reader().fetchmany(size if size is not None else self.arraysize)

    def fetchall(self) -> list[RowT_co]:
        """
        Fetch all remaining rows of a query result, blocking until complete.

        This method will fetch all remaining pages from the server and accumulate
        them in memory. Unlike fetchone() and fetchmany(), this method blocks and
        makes multiple server requests as needed to retrieve all results.

        Warning:
            This downloads the entire remaining result set into memory.
            For large result sets, consider using iteration or fetchmany()
            to process results in batches.

        Returns:
            A list of all remaining rows (tuples or dicts based on cursor settings).
            Returns an empty list if no rows are available.

        Raises:
            InterfaceError: If cursor is closed or in DDL mode.
            NotSupportedError: If called on an unbounded streaming statement,
                since fetchall() would never complete.
        """
        self._raise_if_closed()
        self._raise_if_ddl_mode()

        return self._get_result_reader().fetchall()

    def __iter__(self) -> Iterator[RowT_co]:
        """Return the cursor as an iterator, so that our __next__ can ensure .close() checks."""
        self._raise_if_closed()
        self._raise_if_ddl_mode()
        return self

    def __next__(self) -> RowT_co:
        """Defer to the result reader's iterator after proving
        the cursor is not yet closed."""
        self._raise_if_closed()
        return self._get_result_reader().__next__()

    def close(self) -> None:
        """
        Close the cursor and free associated resources.

        This method marks the cursor as closed and releases any
        local resources associated with it.

        If the statement is in a deletable state, it will also attempt to
        delete the statement from the server to free server-side resources.
        `execute()` returns a query while it is still PENDING or RUNNING (#357), so if the
        cursor's copy of the statement hasn't settled, the server is asked first, but only for a
        statement the driver named (see `execute()`'s `statement_name`). That status
        check gets `Timeouts.httpx_request_timeout_secs` as a budget, not a hard cap: each phase
        of each HTTP attempt is capped at the time left, and a retry is begun only if the time
        left outlasts its backoff sleep (checked before sleeping, so a late wake-up can still
        begin one with very little time left). An OAuth token refresh the check sets off runs
        on its own HTTP timeouts. A failed check is logged, not raised. Neither the
        check nor the deletion ever waits on an OAuth browser login: an expired session fails
        them instead.

        Active statements (e.g., running streaming queries) will not be deleted.
        """
        if not self._closed:
            statement = self._statement
            if statement is not None and self._is_deletable_on_close(statement):
                try:
                    # Marks `statement` deleted: the very object `cursor.statement` handed out.
                    self._connection._statements.delete(
                        statement, ctx=BACKGROUND.without_interactive_reauth()
                    )
                except Exception as e:
                    logger.error(
                        f"Error deleting statement {statement.name} during cursor close: {e}"
                    )

            self.rowcount = -1
            self._closed = True
            self._result_reader = None

    def _is_deletable_on_close(self, statement: Statement) -> bool:
        """For close(): should `statement` be deleted? A copy already terminal decides by
        itself. One not yet terminal may have settled since it was last seen, so the server's
        copy decides, but only if the driver generated its name. The statements API's DELETE is
        by name alone, with no `uid`/`resource_version` precondition, so a caller's name could
        pass to another statement between our lookup and our DELETE. A generated
        `dbapi-{uuid4}` name is never reused; a caller's may be."""
        if statement.is_deleted:
            return False
        if statement.phase.is_terminal:
            return statement.is_deletable
        if not self._statement_name_is_generated:
            return False
        current = self._server_copy_for_close(statement)
        return current is not None and current.is_deletable

    def _server_copy_for_close(self, statement: Statement) -> Statement | None:
        """The server's current copy of `statement`, or None when there is none to act on.

        The copy is only consulted, never adopted: the cursor keeps the object it handed out, so
        a caller holding it sees it marked deleted. A statement found gone is marked deleted, and
        so is one whose name now belongs to a different server UID (this cursor's own statement
        was deleted). Any other failure is logged and leaves it be."""
        # Bounded, so close() can't hang through a slow GET's retries, and never blocking on an
        # OAuth browser login: an expired session just fails the check.
        ctx = BACKGROUND.with_timeout(
            self._connection.timeouts.httpx_request_timeout_secs
        ).without_interactive_reauth()
        try:
            current = self._connection._statements.get(statement.name, ctx=ctx)
        except StatementNotFoundError:
            statement.set_deleted()
            return None
        except Exception as e:
            logger.warning(f"Could not refresh statement {statement.name} during close: {e}")
            return None
        if current.statement_id != statement.statement_id:
            statement.set_deleted()
            return None
        return current

    def setinputsizes(self, sizes: Any) -> None:
        """
        Set the sizes of input parameters.

        This method is a no-op for this implementation, as input sizes
        are not explicitly handled.
        """
        pass  # pragma: no cover

    def setoutputsize(self, size: Any, column: int | None = None) -> None:
        """
        Set the size of output columns.

        This method is a no-op for this implementation, as output sizes
        are not explicitly handled.
        """
        pass  # pragma: no cover

    def delete_statement(self) -> None:
        """
        Delete any possible CCloud Flink-side statement to prevent orphaned jobs / statement
        records.

        If no statement was executed, or if the statement was already deleted, this is a no-op.

        Raises:
            OperationalError: If statement deletion fails.
            InterfaceError: If the cursor or connection is closed.
        """
        self._raise_if_closed()

        if self._statement is None or self._statement.is_deleted:
            return

        self._connection.delete_statement(self._statement.name)
        self._statement.set_deleted()

    def stop_statement(self, *, wait_for_stopped: bool = True, timeout: int = 300) -> Statement:
        """
        Stop this cursor's statement without deleting it, keeping it around for inspection.

        Delegates to Connection.stop_statement and reassigns the cursor's tracked statement to the
        returned Statement. Unlike delete_statement(), stopping with no active statement
        is an error -- there is no statement to stop and no sensible Statement to return.

        Args:
            wait_for_stopped: If True (default), block until the statement reaches a terminal phase
                -- normally STOPPED, but COMPLETED if a bounded query finished before the stop
                landed.
            timeout: Maximum seconds to wait for a terminal phase when wait_for_stopped is True.

        Returns:
            The updated Statement: a terminal phase (normally STOPPED, possibly COMPLETED) when
            blocking, otherwise the just-accepted statement with stop_requested true and phase
            possibly still RUNNING.

        Raises:
            InterfaceError: If the cursor is closed or no statement has been executed.
            StatementNotFoundError: If the statement no longer exists.
            OperationalError: On other API errors, on timeout, or if the statement FAILED.
        """
        self._raise_if_closed()

        if self._statement is None:
            raise InterfaceError("No active statement to stop")

        self._statement = self._connection.stop_statement(
            self._statement.name, wait_for_stopped=wait_for_stopped, timeout=timeout
        )
        return self._statement

    @property
    def is_closed(self) -> bool:
        """
        Check if the cursor is closed.

        Returns:
            True if the cursor is closed, False otherwise
        """
        return self._closed

    @property
    def may_have_results(self) -> bool:
        """
        Check if there may be results available to fetch.

        This property is essential for streaming mode to distinguish between:
        - Temporary emptiness: fetchone() returns None but may_have_results is True
          (more data might arrive later)
        - Permanent end: fetchone() returns None and may_have_results is False
          (no more data will ever arrive)

        Returns:
            True if the statement can produce results and more data may be available.
            False if the statement cannot produce results or results are exhausted.

        Raises:
            InterfaceError: If statement.has_schema() raises (e.g., FAILED statements
                without traits, or before statement is first polled).
        """
        return (
            self._statement is not None
            and self._statement.has_schema()
            and self._statement.schema is not None
            and self._get_result_reader().may_have_results
        )

    @property
    def metrics(self) -> FetchMetrics:
        """Return the current fetch metrics from the result reader, if available."""
        if self._result_reader is None:
            raise InterfaceError(
                "No result reader initialized, cannot get metrics."
            )  # pragma: no cover
        return self._result_reader.metrics

    @property
    def as_dict(self) -> bool:
        """
        Check if the cursor returns row data as dictionaries.

        Returns:
            True if rows are returned as dicts, False if as tuples.
            This applies to the row data portion whether in plain rows or
            within ChangeloggedRow namedtuples.

        Example:
            cursor = conn.cursor(as_dict=True)
            if cursor.as_dict:
                print("Results will have column names as dict keys")
        """
        return self._results_as_dicts

    @property
    def execution_mode(self) -> ExecutionMode:
        """
        Get the execution mode of this cursor.

        Returns:
            ExecutionMode.SNAPSHOT for bounded queries or
            ExecutionMode.STREAMING_QUERY for continuous/unbounded queries.

        Example:
            cursor = conn.cursor(mode=ExecutionMode.STREAMING_QUERY)
            if cursor.execution_mode == ExecutionMode.STREAMING_QUERY:
                print("This is a streaming cursor")
        """
        return self._execution_mode

    @property
    def is_streaming(self) -> bool:
        """
        Check if this cursor is in streaming mode.

        This is a convenience property equivalent to checking:
        `cursor.execution_mode == ExecutionMode.STREAMING_QUERY`

        Returns:
            True if the cursor is in streaming mode, False if in snapshot mode.

        Example:
            cursor = conn.streaming_cursor()
            if cursor.is_streaming:
                # Use non-blocking fetch pattern for streaming
                while cursor.may_have_results:
                    row = cursor.fetchone()
                    if row:
                        process(row)
                    else:
                        time.sleep(0.1)
            else:
                # Use standard blocking fetch for snapshot
                for row in cursor:
                    process(row)
        """
        return self._execution_mode == ExecutionMode.STREAMING_QUERY

    @property
    def returns_changelog(self) -> bool:
        """
        Check if the cursor returns changelog events with row data.

        This property helps determine the result structure:
        - True: Results are ChangeloggedRow namedtuples with (op, row)
        - False: Results are plain rows (tuples or dicts)

        For streaming non-append-only queries, this will be True,
        meaning each result includes an operation type (INSERT, DELETE,
        UPDATE_BEFORE, UPDATE_AFTER) along with the row data.

        Returns:
            True if results include changelog operations, False otherwise.
            Returns False if no statement has been executed yet.

        Example:
            cursor.execute("SELECT user_id, COUNT(*) FROM orders GROUP BY user_id")
            if cursor.returns_changelog:
                row = cursor.fetchone()
                if row:
                    op, data = row  # ChangeloggedRow unpacks to (operation, row_data)
                    print(f"Operation: {op}, Data: {data}")
            else:
                row = cursor.fetchone()  # Plain tuple or dict
        """
        if self._statement is None:
            return False
        # Changelog results occur when:
        # 1. Query is streaming (not snapshot), AND
        # 2. Query is not append-only (has updates/deletes)
        return self.is_streaming and not self._statement.is_append_only

    def changelog_compressor(self) -> ChangelogCompressor:
        """Create a changelog compressor for streaming non-append-only results.

        The compressor accumulates and applies changelog operations to maintain
        a logical result set that changes over time.

        Returns:
            A ChangelogCompressor instance appropriate for this cursor's configuration.

        Raises:
            InterfaceError: If the cursor is not configured for changelog results or
                           if there is no statement.
        """
        if not self._statement:
            raise InterfaceError("Cannot create changelog compressor without a statement")

        return create_changelog_compressor(self, self._statement)

    def _raise_if_closed(self) -> None:
        """Raise InterfaceError if the cursor or connection is closed."""
        if self._closed:
            raise InterfaceError("Cursor is closed")
        if self._connection.is_closed:
            raise InterfaceError("Connection is closed")

    def _wait_for_statement_ready(self, timeout: int) -> None:
        """
        Wait for self._statement to be ready: `Statement.can_fetch_results()`, which a query is
        once its status carries traits, PENDING or not (#357).
        Uses exponential backoff with jitter to prevent thundering herd problems.

        Reassigns to self._statement with updated status on each poll.

        Args:
            timeout: Maximum time to wait in seconds

        Raises:
            OperationalError: If polling times out or fails
        """

        if self._statement is None:
            raise InterfaceError(
                "Calling _wait_for_statement_ready but _statement is None, this is probably a bug"
            )  # pragma: no cover

        poll_until(
            lambda ctx: self._poll_ready_once(ctx) or None,
            timeout=timeout,
            on_timeout=lambda: OperationalError(
                f"Statement submission timed out after {timeout} seconds"
            ),
        )

    def _poll_ready_once(self, ctx: Context) -> bool:
        """Refresh self._statement from the server once; return True if results are now fetchable.

        Reassigns self._statement with the latest server state, raises if the statement is broken
        (failed/degraded/pool-exhausted), and on readiness installs the appropriate result reader
        before returning True. Returns False if the statement is not yet ready to fetch from.
        `ctx` is the readiness wait's `Context`, which bounds the request. A query is ready while
        still PENDING (#357), so the reader is handed `ctx` too: execute()'s deadline goes on
        bounding how long the statement may stay PENDING.
        """
        if self._statement is None:
            raise InterfaceError(
                "Calling _poll_ready_once but _statement is None, this is probably a bug"
            )  # pragma: no cover

        logger.info(f"Checking statement '{self._statement.name}' status...")

        response = self._connection._get_statement(self._statement.name, ctx=ctx)
        self._statement = Statement.from_response(self._connection._row_type_registry, response)

        self._raise_if_statement_is_broken(ctx)

        if not self._statement.can_fetch_results(self._execution_mode):
            return False

        if self._statement.is_append_only:
            # Append-only statements return row tuples or dicts depending on
            # self._results_as_dicts.
            self._result_reader = AppendOnlyResultReader(
                self._connection,
                self._statement,
                self._execution_mode,
                as_dict=self._results_as_dicts,
                pending_ctx=ctx,
            )
        else:
            # Non-append-only statements return pairs of the changelog operation and the
            # type-promoted row data as a dict or tuple depending on self._results_as_dicts.
            self._result_reader = ChangelogEventReader(
                self._connection,
                self._statement,
                self._execution_mode,
                as_dict=self._results_as_dicts,
                pending_ctx=ctx,
            )
        return True

    def _raise_if_statement_is_broken(self, ctx: Context = BACKGROUND) -> None:
        """Raise an exception if self._statement is in a failed, degraded, stopped, or
        pool-exhausted state. `ctx` bounds the extra request a FAILED statement costs (its
        `/exceptions` cause): pass the readiness wait's, so reporting can't outrun its deadline.

        Raises:
            OperationalError: If the statement is failed or degraded.
            StatementStoppedError: If the statement is stopped (a subclass of OperationalError).
            ComputePoolExhaustedError: If the statement is pool-exhausted (a subclass of
                OperationalError).
        """
        if self._statement is None:
            raise InterfaceError(
                "Calling _raise_if_statement_is_broken but _statement is None, this is probably"
                " a bug"
            )  # pragma: no cover

        statement = self._statement
        statements = self._connection._statements
        raise_if_broken(
            statement, cause=lambda: statements.latest_exception_message(statement.name, ctx=ctx)
        )

        # Submitted to an overloaded compute pool: delete the statement, and raise a specific
        # exception.
        raise_if_pool_exhausted(statement, delete=self.delete_statement)

    def _submit_statement(
        self,
        statement_text: str,
        parameters: tuple | list | None = None,
        statement_name: str | None = None,
        statement_labels: list[str] | None = None,
        properties: PropertiesDict | StatementProperties | None = None,
        *,
        compute_pool_id: str | None = None,
    ) -> Statement:
        """
        Submit a SQL statement for execution.

        Args:
            operation: The SQL statement to execute
            parameters: Parameters for the SQL statement (optional)
            statement_name: Optional name for the statement (defaults to DB-API UUID if
                            not provided)
            statement_labels: Optional list of labels for the statement for easier identification
                             in server logs and UIs (defaults to None)
            properties: Optional statement properties -- a raw dict or a `StatementProperties`
            compute_pool_id: Optional compute pool ID to use for this statement execution.
                            If not provided, uses the Connection's default compute_pool_id,
                            if any; otherwise Confluent Cloud Flink runs the statement in the
                            environment+region default compute pool.

        Returns:
            The submitted Statement object

        Raises:
            OperationalError: If statement submission fails
            ProgrammingError: If template parameter interpolation fails
            InterfaceError: If the provided properties are invalid
        """
        logger.info(f"Submitting statement {statement_text}")

        interpolated_statement = self._interpolate_parameters(statement_text, parameters)

        logger.debug(f"Interpolated statement: {interpolated_statement}")

        response = self._connection._execute_statement(
            interpolated_statement,
            self._execution_mode,
            statement_name,
            statement_labels,
            properties,
            compute_pool_id=compute_pool_id,
        )
        return Statement.from_response(self._connection._row_type_registry, response)

    def _interpolate_parameters(
        self,
        statement_template: str,
        parameters: tuple | list | None = None,
    ) -> str:
        """Interpolate parameters (if any) into the statement template, returning
        the final statement.

        Raises ProgrammingError if wrong number of parameters provided.
        """
        if parameters is None or len(parameters) == 0:
            return statement_template

        if not isinstance(parameters, (list, tuple)):
            raise TypeError(f"Parameters must be a tuple or list, got {type(parameters)}")

        # May raise InterfaceError if unsupported parameter type found
        converted_params = convert_statement_parameters(parameters)

        # Interpolate parameters using the %s placeholders in statement_template.
        try:
            interpolated_statement = statement_template % converted_params
        except TypeError as e:
            raise ProgrammingError(f"Error interpolating parameters into statement: {e}") from e

        return interpolated_statement


@overload
def is_append_only(
    cursor: Cursor[StatementResultTuple | ChangeloggedRow[StatementResultTuple]],
) -> TypeGuard[Cursor[tuple[Any, ...]]]: ...
@overload
def is_append_only(
    cursor: Cursor[StrAnyDict | ChangeloggedRow[StrAnyDict]],
) -> TypeGuard[Cursor[StrAnyDict]]: ...
@overload
def is_append_only(
    cursor: Cursor[ResultRow],
) -> TypeGuard[Cursor[tuple[Any, ...] | StrAnyDict]]: ...
def is_append_only(cursor: Cursor[Any]) -> bool:
    """
    Narrow an executed query cursor to one that yields plain rows, never `ChangeloggedRow`.

    Whether a statement is append-only is decided by the server, so it is only known once
    `execute()` has run, and the `Connection` cursor factories therefore type query cursors as
    `Cursor[Row | ChangeloggedRow[Row]]`. After `execute()`, this tells a type checker (and you)
    which it is. Inside the `if`, `fetchone()`, `fetchall()` and iteration yield plain rows:
    `dict[str, Any]` for an `as_dict=True` cursor, and `tuple[Any, ...]` otherwise. A cursor of the
    wide `Cursor[ResultRow]` type (a bare `Cursor` annotation, or non-literal `as_dict` / `mode`
    arguments to the factory) narrows to `Cursor[tuple[Any, ...] | dict[str, Any]]`.

    The tuple elements become `Any` here, like the dict values, and like the rows of most DB-API
    drivers: before this check the precise `SupportedPythonTypes` elements are what keep plain rows
    and `ChangeloggedRow` distinguishable to a type checker, and once you have committed to plain
    rows there is nothing left to distinguish, so unpacking `for a, b in cursor.fetchall()` needs
    no per-column narrowing. Narrow a column yourself (`isinstance`) where you need its type.

    This is a `TypeGuard`, not a `TypeIs`: there is no narrowing in the `else` branch, and
    `tuple[Any, ...]` cannot statically exclude a `ChangeloggedRow`, which is structurally a
    2-tuple. The exclusion is carried by this runtime check, not by the type.

    The narrowing describes the statement executed *now*: a later `execute()` on the same cursor may
    run a non-append-only statement, so test again after each `execute()`.

    Args:
        cursor: A cursor on which a statement has been executed.

    Returns:
        True if the statement's results are plain rows, False if they are `ChangeloggedRow`.

    Raises:
        InterfaceError: If no statement has been executed on the cursor yet.

    Example:
        cursor = connection.cursor()
        cursor.execute("SELECT a, b FROM t")
        if not is_append_only(cursor):
            raise RuntimeError("expected a plain SELECT")
        for a, b in cursor.fetchall():
            ...
    """
    return cursor.statement.is_append_only

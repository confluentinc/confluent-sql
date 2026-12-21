"""
Result reading and buffering for Confluent SQL DB-API driver.

This module provides low-level result readers that fetch statement results
from the server, handle paging, and convert row data from JSON to Python types.

- AppendOnlyResultReader: For append-only streaming (or all snapshot mode)
  queries (returns row data only).
- ChangelogEventReader: For non-append-only queries -- a subset of streaming queries
  (returns ChangeloggedRow with operation + row).

These readers fetch and expose either result rows or changelog events including
result rows but do NOT apply or interpret them. These implementations back
the iteration, fetchone/fetchmany/fetchall methods of our Cursor class.

For stateful compression of changelog events into a logical result set, see
the `changelog_compressor` module, which makes use of the sequence of ChangeloggedRow
returned by ChangelogEventReader to produce a compressed result set ("interpreted changelog")
that applies the changelog operations to maintain the current state of each row in the result
and the logical result set at large over time. That functionality is exposed from the Cursor
class's `changelog_compressor()` method (only callable for non-append-only streaming statements).
"""

from __future__ import annotations

import abc
import logging
import time
from collections import deque
from dataclasses import dataclass
from itertools import islice
from typing import TYPE_CHECKING, Generic, NamedTuple, TypeAlias, TypeVar

from .context import BACKGROUND, Context
from .exceptions import (
    InterfaceError,
    NotSupportedError,
    OperationalError,
    RequestTimeoutError,
    ResultsNotReadyError,
    StatementDeletedError,
    StatementNotFoundError,
)
from .execution_mode import ExecutionMode
from .statement import Op, Phase, Schema, Statement, raise_if_broken, raise_if_pool_exhausted
from .types import StrAnyDict, SupportedPythonTypes

if TYPE_CHECKING:
    from .connection import Connection

logger = logging.getLogger(__name__)

ReaderOutput = TypeVar("ReaderOutput")
"""Type that a result reader produces as output from its __iter__ method."""


StatementResultTuple: TypeAlias = tuple[SupportedPythonTypes, ...]
"""The tuple representation of a row of Flink statement results
   after type conversion from Results API JSON to Python types."""


ResultTupleOrDict: TypeAlias = StatementResultTuple | StrAnyDict
"""Output type for AppendOnlyResultReader fetch methods and iteration."""


@dataclass()
class FetchMetrics:
    """Holds metrics related to fetch results route operations in ResultReader."""

    total_page_fetches: int = 0
    """Total number of times the reader fetched a page of results from the server."""

    total_changelog_rows_fetched: int = 0
    """Total number of changelog rows fetched from the server across all pages."""

    empty_page_fetches: int = 0
    """Number of times the reader fetched a page of results that contained no rows."""

    not_ready_fetches: int = 0
    """Number of times the server answered that results weren't readable yet
    (`ResultsNotReadyError`: a 409 "not ready", or a 200 with no data). Not counted as page
    fetches."""

    fetch_request_secs: float = 0.0
    """Total elapsed seconds spent on results fetch requests, "not ready" answers included
    (excluding any pauses)."""

    paused_times: int = 0
    """Number of times the reader paused before fetching the next page of results."""

    paused_secs: float = 0.0
    """Total number of seconds the reader spent paused before fetching pages."""

    _before_fetch_timestamp: float | None = None
    """Internal timestamp to track when a fetch operation started, used for metrics calculation."""

    @property
    def avg_rows_per_page(self) -> float:
        """Average number of changelog rows fetched per page."""
        if self.total_page_fetches == 0:
            return 0.0
        return self.total_changelog_rows_fetched / self.total_page_fetches

    def paused_before_fetch(self, pause_secs: float) -> None:
        """Record that the reader paused for some time before fetching results."""
        self.paused_times += 1
        self.paused_secs += pause_secs

    def prep_for_fetch(self) -> None:
        """Call before starting a fetch operation to record the start time."""
        self._before_fetch_timestamp = time.monotonic()

    def record_not_ready(self) -> None:
        """Call when a fetch was answered "not ready yet" instead of with a page. The request's
        time still counts toward `fetch_request_secs`."""
        self._record_request_time()
        self.not_ready_fetches += 1

    def record_fetch_completion(self, rows_fetched: int) -> None:
        """Call after completing a fetch operation to update metrics.

        Args:
            rows_fetched: The number of changelog rows fetched in the completed operation.
        """
        self._record_request_time()
        self.total_changelog_rows_fetched += rows_fetched
        self.total_page_fetches += 1
        if rows_fetched == 0:
            self.empty_page_fetches += 1

    def _record_request_time(self) -> None:
        """Add the time since `prep_for_fetch()` to `fetch_request_secs`."""
        if self._before_fetch_timestamp is None:
            raise InterfaceError(
                "prep_for_fetch() must be called before recording a fetch's outcome."
            )  # pragma: no cover
        self.fetch_request_secs += time.monotonic() - self._before_fetch_timestamp
        self._before_fetch_timestamp = None


class RowFormatter(abc.ABC):
    """Base class for row formatters that convert statement result tuples to requested format.

    This abstraction encapsulates the logic for formatting rows based on the cursor's
    `as_dict` configuration. It centralizes the format decision in the result reader layer,
    ensuring that compressors work with already-formatted rows.
    """

    @abc.abstractmethod
    def format(self, row: StatementResultTuple) -> ResultTupleOrDict:
        """Convert a tuple row to the configured format.

        Args:
            row: A tuple of values representing a result row.

        Returns:
            A row in the appropriate format for this formatter.
        """

    @staticmethod
    def create(as_dict: bool, schema: Schema | None) -> RowFormatter:
        """Factory method to create the appropriate formatter.

        Args:
            as_dict: If True, create a dict formatter; if False, create a tuple formatter.
            schema: The statement schema for column names (required if as_dict=True).

        Returns:
            A RowFormatter instance configured for the requested format.

        Raises:
            InterfaceError: If as_dict is True but schema is not available.
        """
        if as_dict:
            if not schema:
                raise InterfaceError("Schema required to format rows as dicts")
            return DictRowFormatter(schema)
        return TupleRowFormatter()


class TupleRowFormatter(RowFormatter):
    """Formatter that returns rows as tuples (pass-through, no conversion)."""

    def format(self, row: StatementResultTuple) -> StatementResultTuple:
        """Return the row unchanged as a tuple.

        Args:
            row: A tuple of values representing a result row.

        Returns:
            The input row as-is.
        """
        return row


class DictRowFormatter(RowFormatter):
    """Formatter that converts result tuples to dictionaries using column names."""

    def __init__(self, schema: Schema):
        """Initialize the dict formatter with column names from schema.

        Args:
            schema: The statement schema containing column definitions.
        """
        self._column_names = [col.name for col in schema.columns]

    def format(self, row: StatementResultTuple) -> StrAnyDict:
        """Convert a tuple row to a dictionary using column names.

        Args:
            row: A tuple of values representing a result row.

        Returns:
            A dictionary mapping column names to values.
        """
        return dict(zip(self._column_names, row, strict=True))


COMPLETED_RESULTS_GRACE_SECS = 10.0
"""How long `/results` may go on answering "not ready" for a statement whose status says
COMPLETED before the reader gives up on it. A status check can follow the statement finishing
between two requests, so one such answer isn't conclusive; this many seconds of them are."""


def _expired(ctx: Context) -> bool:
    """Whether `ctx` has a deadline and it has passed."""
    remaining = ctx.remaining_secs()
    return remaining is not None and remaining <= 0


class ResultReader(Generic[ReaderOutput], abc.ABC):
    """Abstract base class for result readers.

    Important: Iteration vs Fetch Methods Behavior
    ------------------------------------------------
    This reader provides two ways to consume results, with different
    blocking behaviors in streaming mode:

    1. **Iteration (for row in reader):**
       - Always blocking in both snapshot and streaming modes
       - Waits for data to become available or until definitively complete
       - Suitable for consuming complete result sets
       - Will retry fetching pages until data arrives

    2. **Fetch methods (fetchone/fetchmany):**
       - Blocking in snapshot mode (traditional DB-API behavior)
       - Non-blocking in streaming mode (at most one server request)
       - Suitable for polling patterns in streaming applications
       - Use may_have_results to distinguish temporary vs permanent emptiness
       - "Non-blocking" means one request, not an instant return: that request can take up to
         the connection's `Timeouts.httpx_request_timeout_secs` (per httpx phase), after a
         possible brief pacing sleep. A timeout is raised as `RequestTimeoutError`, not retried,
         and leaves reader state untouched so the next call asks for the same page again.

    Recommendations:
    - For snapshot queries: Use either approach (both block until complete)
    - For streaming queries: Use fetch methods for polling, iteration for continuous consumption
    """

    _connection: Connection
    """The connection associated with this result reader."""

    _statement: Statement
    """The statement associated with this result reader."""

    _fetch_next_page_called: bool
    """Whether _fetch_next_page has been called at least once.
        TODO: discard in favor of _most_recent_results_fetch_time
    """

    _next_page: str | None
    """The URL of the next page of results, if any. 

       Initial state is None, but may also be set to None after fetching a page if there are
       no more pages to fetch (distinguished from the initial state by
       `_fetch_next_page_called` being set to `True`)."""

    _results: deque[ReaderOutput]
    """Deque of unconsumed results. Rows are removed via popleft() as they
    are consumed, freeing memory incrementally."""

    _most_recent_results_fetch_time: float | None
    """Timestamp of the most recent results fetch operation, in seconds since epoch.
        Used for result page fetch pacing."""

    _metrics: FetchMetrics
    """Metrics related to results fetching operations"""

    _execution_mode: ExecutionMode
    """The execution mode for this reader (snapshot vs streaming)."""

    _pending_ctx: Context
    """`Cursor.execute()`'s deadline (its `timeout`), which bounds how long the statement may stay
    PENDING. execute() returns as soon as a query has traits, often still PENDING (#357)."""

    _awaiting_running: bool
    """Whether the statement may still be PENDING, so an empty or not-ready answer is followed by
    a status refresh. It turns False once a refresh shows any other phase."""

    def __init__(
        self,
        connection: Connection,
        statement: Statement,
        execution_mode: ExecutionMode,
        as_dict: bool = False,
        *,
        pending_ctx: Context = BACKGROUND,
    ):
        self._connection = connection
        self._statement = statement
        self._execution_mode = execution_mode
        self._as_dict = as_dict
        self._pending_ctx = pending_ctx
        self._awaiting_running = statement.phase is Phase.PENDING

        self._next_page = None
        self._fetch_next_page_called = False
        self._most_recent_results_fetch_time = None
        self._completed_unreadable_since: float | None = None

        self._results: deque[ReaderOutput] = deque()
        self._metrics = FetchMetrics()
        self._row_formatter: RowFormatter | None = None

    @abc.abstractmethod
    def _retain(self, op: Op, decoded: ResultTupleOrDict) -> None:
        """Retain the changelog row in the reader's internal state.

        This is used by ChangelogEventReader to retain the full changelog result,
        and by AppendOnlyResultReader to retain just the row data (after validating
        that the operation is an INSERT if provided by the server).

        The exact retention logic is left to the concrete implementations since it may differ
        based on whether we are retaining full changelog results or just row data.
        """
        raise NotImplementedError("Abstract method")  # pragma: no cover

    def __iter__(self) -> ResultReader[ReaderOutput]:
        """Returns an iterator over the result reader results.

        Important: Iteration always uses blocking behavior, even in streaming mode.
        When the buffer is empty, iteration will fetch and wait for more data to
        become available. This differs from fetchone/fetchmany which are non-blocking
        in streaming mode.

        For streaming queries where non-blocking behavior is desired, use fetchone()
        or fetchmany() in a polling loop instead of iteration.
        """
        return self

    def fetchone(self) -> ReaderOutput | None:
        """
        Fetch the next row from the query result.

        Behavior depends on execution mode:
        - Snapshot mode: Blocking behavior, may fetch multiple pages to return a row
        - Streaming mode: Non-blocking, fetches at most one page per call

        Returns:
            A single row or None if no rows are available.
            In streaming mode, use may_have_results property to distinguish between
            temporary emptiness (more data may come) and end of results.

        Note: This non-blocking behavior in streaming mode differs from iteration.
        When iterating (for row in reader), the reader will block waiting
        for data. Use fetchone() in a polling loop for non-blocking streaming:

        Example:
            # Streaming mode polling pattern
            while reader.may_have_results:
                row = reader.fetchone()
                if row is not None:
                    process(row)
                else:
                    # No data right now, could sleep/yield control
                    time.sleep(0.1)
        """
        res = self._get_next_results(1)
        assert len(res) <= 1, "fetchone returned more than one result, this is probably a bug"
        # If no results are available, `res` is an empty list,
        # but we want to return None in this case: https://peps.python.org/pep-0249/#fetchone
        return res[0] if res else None

    @property
    def metrics(self) -> FetchMetrics:
        """Return the current metrics over results fetching activity."""
        return self._metrics

    def _consume_from_buffer(self, limit: int) -> list[ReaderOutput]:
        """
        Consume up to 'limit' results from the deque buffer.

        Uses popleft() to remove rows from the front of the deque. This is destructive
        consumption: once removed, rows cannot be re-accessed. Memory is released
        incrementally as deque blocks become empty (approximately every 64 popleft()
        calls in CPython). This automatic freeing eliminates the need for manual
        buffer clearing and enables O(page_size) memory usage instead of O(total_rows).

        Args:
            limit: Maximum number of results to consume from buffer.

        Returns:
            List of up to 'limit' results from the buffer.
        """
        actual_limit = min(limit, len(self._results))
        consumed = []
        for _ in range(actual_limit):
            consumed.append(self._results.popleft())
        return consumed

    def _get_next_results(self, limit: int | None) -> list[ReaderOutput]:
        """
        Retrieve up to `limit` results, with behavior depending on execution mode.

        This is the core result-fetching method that all public fetch methods
        delegate to. The behavior differs based on execution mode:

        - Snapshot mode: Uses blocking behavior for bounded result sets, fetching
          multiple pages if needed to satisfy the requested limit (traditional
          DB-API behavior).
        - Streaming mode: Non-blocking, makes at most one request to the server,
          returning whatever is available (suitable for polling).
        - Unlimited fetches (fetchall): Always blocking.

        Args:
            limit: Maximum number of results to return, or None for all remaining.

        Returns:
            A list of result rows (as tuples or dicts based on `as_dict` flag).
            Behavior depends on mode and reader type.

        Raises:
            InterfaceError: If limit is None and the statement is unbounded (streaming),
                since iteration would never complete.
        """
        if limit is None:
            # fetchall() - maintain blocking behavior to fetch everything
            return list(self)

        # Determine if we should use blocking behavior
        # Snapshot mode uses traditional blocking behavior for bounded result sets
        # Streaming mode uses non-blocking for efficient polling
        if self._execution_mode.is_snapshot:
            # Traditional blocking behavior for snapshot mode with append-only
            # Use iteration to fetch as many pages as needed to satisfy limit
            return list(islice(self, limit))

        # Non-blocking behavior for streaming mode or changelog processing
        # Check if we have buffered results (unconsumed rows in deque)
        if len(self._results) > 0:
            return self._consume_from_buffer(limit)

        # Buffer is empty.

        # Check if we can fetch more
        if self._is_exhausted():
            # We've already fetched all available pages
            return []

        # Try to fetch one page of results
        self._fetch_next_page()

        # Return up to 'limit' results from what we just fetched (check unconsumed rows in deque)
        if len(self._results) > 0:
            return self._consume_from_buffer(limit)

        return []  # Fetched but got no results

    @property
    def may_have_results(self) -> bool:
        """Whether there may be results to fetch."""
        return (
            # We haven't fetched any pages yet to know about results or next page token
            (not self._fetch_next_page_called)
            # Or we have unconsumed results in the local buffer (deque)
            or len(self._results) > 0
            # Or we know there are more pages to fetch.
            or self._next_page is not None
        )

    def _is_exhausted(self) -> bool:
        """Whether we've fetched all available pages (no more pages to fetch)."""
        return self._fetch_next_page_called and not self._next_page

    def fetchmany(self, size: int) -> list[ReaderOutput]:
        """
        Fetch up to 'size' rows from the query result.

        Behavior depends on execution mode:
        - Snapshot mode: Blocking behavior, may fetch multiple pages to satisfy count
        - Streaming mode: Non-blocking, fetches at most one page per call and may
          return fewer rows than requested (including an empty list)

        Use may_have_results property to distinguish between temporary emptiness
        and end of results in streaming mode.

        Note: This non-blocking behavior in streaming mode differs from iteration.
        Direct iteration will block waiting for data to fill the requested size.

        Example:
            # Streaming mode batch polling pattern
            while reader.may_have_results:
                batch = reader.fetchmany(100)
                if batch:
                    for row in batch:
                        process(row)
                else:
                    # No data available right now
                    time.sleep(0.1)

        Args:
            size: Maximum number of rows to return. Must be positive.

        Returns:
            List of 0 to 'size' rows, depending on what's available.
            In streaming mode, may return empty list even if more data will come.

        Raises:
            InterfaceError: If size is not positive.
        """
        if size <= 0:
            raise InterfaceError(f"size must be a positive integer, got {size}")

        return self._get_next_results(size)

    def fetchall(self) -> list[ReaderOutput]:
        """
        Fetch all remaining rows of a query result.

        This method will fetch all remaining pages from the server
        and accumulate them in memory.

        Warning:
            This downloads the entire remaining result set into memory.
            For large result sets, consider using iteration or `fetchmany()`
            to process results in batches.

        Returns:
            A list of tuples or dicts (based on `as_dict` flag).
            Returns an empty list if no rows are available.

        Raises:
            NotSupportedError: If called on an unbounded streaming statement,
                since fetchall() would never complete.

        See Also:
            https://peps.python.org/pep-0249/#fetchall
        """

        if self._statement.is_bounded is False:
            raise NotSupportedError(
                "Cannot call fetchall() on an unbounded streaming statement. "
                "Use fetchone(), fetchmany(), or iterate with a limit instead."
            )

        return self._get_next_results(None)

    def __next__(self) -> ReaderOutput:
        """Implementation of iterator protocol.

        If there are buffered results in the deque, return the next one immediately.

        This method implements blocking iteration behavior:
        - When the buffer is empty and we know there may be more data, it calls
          _fetch_next_page() to (try) to get it.
        - Raises StopIteration only when no more results will ever be available
        - In streaming mode, this means iteration will block/wait for new data
        - A single results page that times out (`RequestTimeoutError`) is retried, since
          blocking is this method's contract, for up to the connection's
          `timeouts.statement_results_response_wallclock_secs` of wall-clock time since the
          run's first attempt, after the pacing pause (however many attempts that takes); then the
          last one is raised. A successful fetch, even an empty page, ends the run. The failed
          fetch leaves reader state untouched, so the retry (or a caller's own retry after the
          raise) asks for the same page again.
        - A "not ready yet" answer (#357) is handled within the same window: once the statement's
          status shows it isn't broken, the same page is asked for again. Such an answer is
          neither progress nor a failure, so it doesn't restart the window; if the window runs
          out first, `ResultsNotReadyError` is raised.

        Note: This blocking behavior differs from fetchone/fetchmany in streaming
        mode, which return immediately with None/empty list if no data is buffered.
        """
        run_ctx: Context | None = None
        # Why the run's last attempt served nothing, raised if the window ends before another.
        last_error: OperationalError | None = None
        while True:
            # If buffer has results, return one immediately
            if len(self._results) > 0:
                return self._results.popleft()

            # Buffer is empty. Check if we've exhausted all available pages.
            # Using _fetch_next_page_called flag rather than buffer state because
            # deque's destructive popleft() consumption leaves an empty deque
            # indistinguishable from "never fetched yet".
            if self._is_exhausted():
                raise StopIteration

            # Try to fetch the next page. In streaming scenarios, this may return
            # an empty page if data hasn't arrived yet (and self._results will remain empty).
            # Keep looping to retry.
            #
            # (This is not a completely hard loop because _fetch_next_page() internally
            # pauses to avoid hammering the server with requests when data currently available.)
            # Each fetch is bounded by the run's `Context`, created when a run starts and kept
            # until a response ends it: the request itself is capped at the time the window has
            # left, so a fetch started near its end cannot run past it. The window bounds server
            # response time, so the run's first pacing pause is served before it starts, not
            # charged to it. A retry's pause falls inside the window, so it is capped at the time
            # left, and a retry the window has no time left for is not sent.
            if run_ctx is None:
                self._pause_before_fetch()
                run_ctx = BACKGROUND.with_timeout(
                    self._connection.timeouts.statement_results_response_wallclock_secs
                )
            else:
                self._pause_before_fetch(max_secs=run_ctx.remaining_secs())
                if _expired(run_ctx) and last_error is not None:
                    raise last_error
            try:
                served = self._fetch_next_page(ctx=run_ctx)
            except RequestTimeoutError as e:
                if _expired(run_ctx):
                    raise
                logger.info(
                    f"Results page fetch timed out ({run_ctx.remaining_secs():.1f}s left),"
                    f" will retry: {e}"
                )
                last_error = e
            else:
                if served:
                    run_ctx = None
                    last_error = None
                else:
                    window = self._connection.timeouts.statement_results_response_wallclock_secs
                    last_error = ResultsNotReadyError(
                        f"Results for statement '{self._statement.name}' were not readable"
                        f" within {window}s",
                        self._statement.name,
                    )
                    if _expired(run_ctx):
                        raise last_error

    def _pause_before_fetch(self, max_secs: float | None = None) -> None:
        """Sleep out what is left of the configured pause since the last fetch, if anything, so the
        endpoint is not hit more often than that, but for at most `max_secs` (the time a deadline
        leaves; None for no cap). Idempotent: once slept, a repeat call finds the pause elapsed
        and does nothing."""
        if self._most_recent_results_fetch_time is None:
            return
        elapsed_secs = time.monotonic() - self._most_recent_results_fetch_time
        if elapsed_secs < self._connection.statement_results_page_fetch_pause_secs:
            pause_secs = self._connection.statement_results_page_fetch_pause_secs - elapsed_secs
            if max_secs is not None:
                pause_secs = min(pause_secs, max_secs)
            if pause_secs <= 0:
                return
            time.sleep(pause_secs)
            self._metrics.paused_before_fetch(pause_secs)

    def _fetch_next_page(self, *, ctx: Context = BACKGROUND) -> bool:
        """Try to fetch and process the next page of results, under `ctx` (the blocking read's
        current window; no deadline for a non-blocking fetch).

        Pauses momentarily periodically if configured to avoid hard loops
        and possible rate limiting when data isn't available yet in streaming scenarios.

        Returns True if a page was served (perhaps empty), or False if the server answered that
        results aren't readable yet. Then the statement's status has been checked, and paging state
        is untouched, so the next fetch asks for the same page again. An empty page is followed by
        a status check too while the statement may still be PENDING.

        Raises:
            OperationalError: If a status check finds the statement failed, stopped
                (`StatementStoppedError`), deleted (`StatementDeletedError`), out of compute pool
                (`ComputePoolExhaustedError`, after deleting it) or still PENDING past
                execute()'s timeout.
        """

        if not self._statement.can_fetch_results(self._execution_mode):
            raise InterfaceError("Statement is not ready for result fetching.")

        if not self._statement.schema:
            raise InterfaceError("Trying to fetch results for a non-query statement")

        self._pause_before_fetch(max_secs=ctx.remaining_secs())
        self._metrics.prep_for_fetch()

        # Get (possibly empty) list of ChangelogRow results from the server and the next page link,
        # if any, for the next fetch.
        try:
            results, next_page_link = self._connection._get_statement_results(
                self._statement.name, self._next_page, ctx=ctx
            )
        except ResultsNotReadyError:
            # Pacing still counts this request; paging state (_fetch_next_page_called, _next_page)
            # must not, or an unread result would look exhausted.
            self._most_recent_results_fetch_time = time.monotonic()
            self._metrics.record_not_ready()
            try:
                current = self._raise_if_statement_broken(ctx)
            except RequestTimeoutError:
                # A blocking read whose window ran out during the check reports what it knows:
                # not ready within the window. Otherwise the timeout is the caller's to handle.
                remaining = ctx.remaining_secs()
                if remaining is None or remaining > 0:
                    raise
            else:
                if current.phase is Phase.COMPLETED:
                    self._raise_if_completed_results_unreadable()
            return False

        # Do the accounting that we did just fetch results
        self._completed_unreadable_since = None
        self._fetch_next_page_called = True
        self._most_recent_results_fetch_time = time.monotonic()
        self._metrics.record_fetch_completion(len(results))
        self._next_page = next_page_link

        if len(results) == 0:
            # An empty page: nothing to process, but the fetch is accounted for.
            if self._awaiting_running:
                self._check_on_pending_statement(ctx)
            return True

        # Process each changelog row just fetched ...

        # Capture the needed parts into local variables for faster access in the per-result-row loop
        type_converter_to_python_row = self._statement.type_converter.to_python_row
        if self._row_formatter is None:
            # Lazily initialize formatter when we first need it (ensures schema is available)
            self._row_formatter = RowFormatter.create(self._as_dict, self._statement.schema)
        row_formatter_format = self._row_formatter.format
        retain = self._retain

        for res in results:
            # Promote row members from their JSON encoding to Python types
            decoded_row = type_converter_to_python_row(res.row)
            # Format row according to cursor's as_dict setting (tuple or dict)
            formatted_row = row_formatter_format(decoded_row)
            # Retain the row (and perhaps also the operation) in the reader's internal state
            retain(res.op, formatted_row)
        return True

    def _raise_if_completed_results_unreadable(self) -> None:
        """After a "not ready" answer for a statement whose status says COMPLETED: raise once
        such answers have gone on for `COMPLETED_RESULTS_GRACE_SECS` since the first, with no page
        served in between. A finished statement's results don't become readable later, so
        without this a non-blocking polling loop would never end."""
        now = time.monotonic()
        if self._completed_unreadable_since is None:
            self._completed_unreadable_since = now
            return
        waited = now - self._completed_unreadable_since
        if waited >= COMPLETED_RESULTS_GRACE_SECS:
            raise OperationalError(
                f"Statement '{self._statement.name}' completed, but its results could not be"
                f" read: still not ready {waited:.1f}s after its status said COMPLETED"
            )

    def _check_on_pending_statement(self, ctx: Context) -> None:
        """After an empty page, check on a statement that may still be PENDING. The page was
        progress, so a status check that times out is only put off to the next empty page, while
        execute()'s timeout leaves time for one (past it, the check raises instead). Empty pages
        restart a blocking read's window, so that timeout is the only bound on how long a
        statement whose status can't be fetched is waited on."""
        try:
            self._raise_if_statement_broken(ctx)
        except RequestTimeoutError as e:
            logger.info(f"Status check after an empty page timed out, will retry: {e}")

    def _raise_if_statement_broken(self, ctx: Context) -> Statement:
        """Fetch the statement's current status and raise if it failed, stopped or was deleted,
        or if it is still PENDING and either out of compute pool or past execute()'s timeout;
        return the status if not.

        The reader's own `_statement` is the copy it was created with, which it keeps. A "not
        ready" answer is the moment to look again: a statement failing at run time answers so even
        before its status says FAILED, so a status that is still fine just means "ask again
        later". So is an empty page while the statement may still be PENDING, which is what
        execute()'s own wait used to watch for.

        While the statement may still be PENDING and execute()'s timeout has time left, the
        requests are capped at that time as well as by `ctx`, and one timing out there raises
        `OperationalError`. Past that timeout they get `ctx` alone, so a late fetch can still find
        the statement RUNNING.
        """
        statements = self._connection._statements
        statement = self._statement
        name = statement.name
        refresh_ctx = ctx
        pending_left = self._pending_ctx.remaining_secs()
        if self._awaiting_running and pending_left is not None and pending_left > 0:
            refresh_ctx = ctx.with_timeout(pending_left)
        try:
            current = statements.get(name, ctx=refresh_ctx)
        except StatementNotFoundError as e:
            raise StatementDeletedError(f"Statement '{name}' has been deleted", name) from e
        except RequestTimeoutError as e:
            if self._awaiting_running and _expired(self._pending_ctx):
                raise OperationalError(
                    f"Statement '{name}' could not be seen past PENDING before execute()'s"
                    " timeout ran out: its status check timed out"
                ) from e
            raise
        raise_if_broken(
            current, cause=lambda: statements.latest_exception_message(name, ctx=refresh_ctx)
        )

        def delete() -> None:
            self._connection.delete_statement(name)
            statement.set_deleted()  # the cursor's copy too: it is the same object

        raise_if_pool_exhausted(current, delete=delete)

        if current.phase is not Phase.PENDING:
            self._awaiting_running = False
        elif _expired(self._pending_ctx):
            raise OperationalError(
                f"Statement '{name}' was still PENDING when execute()'s timeout ran out"
            )
        return current


class AppendOnlyResultReader(ResultReader[ResultTupleOrDict]):
    """Append-only result reader implementation.

    Returns statement result rows as either tuples or dicts based on the `as_dict` flag.
    """

    def _retain(self, op: Op, decoded: ResultTupleOrDict) -> None:
        """Retain the changelog row in the reader's internal state.

        For AppendOnlyResultReader, we only retain the row data (after validating
        that the operation is an INSERT if provided by the server), since we only return
        the row data in fetch and iteration methods.

        Raise NotSupportedError if a non-INSERT operation is encountered.

        Args:
            op: The changelog operation type.
            decoded: The row data as either a tuple or dict based on the `as_dict` flag,
                     after type conversion from Results API JSON to Python types.
        """
        if op is not None and op != Op.INSERT:
            # Only expect INSERT operations for append-only
            logger.error(f"Received non-INSERT op {op} in results for append-only statement.")
            raise NotSupportedError(f"Non-INSERT op was received by AppendOnlyResultReader: {op}. ")

        self._results.append(decoded)


RowT_co = TypeVar("RowT_co", covariant=True, bound=ResultTupleOrDict)
"""The row payload of a `ChangeloggedRow`: a tuple, a dict, or (bound, not constrained) either.
Covariant because the (NamedTuple) field is read-only: a narrower payload type stays usable."""


class ChangeloggedRow(NamedTuple, Generic[RowT_co]):
    """Changelog operation and corresponding row data after type conversion from Results API JSON
    to Python types. Returned by cursors using ChangelogEventReader for non-append-only statements.
    """

    op: Op
    """The changelog operation type."""
    row: RowT_co
    """The row data as either a tuple or dict based on the `as_dict` flag, after type conversion
    from Results API JSON to Python types."""


class ChangelogEventReader(ResultReader[ChangeloggedRow[ResultTupleOrDict]]):
    """Non-append-only changelog event reader implementation.

    Returns changelog results as `ChangeloggedRow` namedtuples containing both the operation
    type (op) and the tuple or dict row data (`row`).

    Used for the subset of streaming statements that are not append-only, where we need to return
    the changelog operation type along with each row.

    No changelog interpretation is done at this level.
    """

    def _retain(self, op: Op, decoded: ResultTupleOrDict) -> None:
        """Retain the changelog row in the reader's internal state.

        For ChangelogEventReader, we retain both the operation type and the row data

        Args:
            op: The changelog operation type.
            decoded: The row data as either a tuple or dict based on the `as_dict` flag,
                     after type conversion from Results API JSON to Python types.
        """

        self._results.append(ChangeloggedRow(op, decoded))

"""Unit tests for result readers module (RowFormatter family)."""

import time
from dataclasses import dataclass
from unittest.mock import MagicMock

import pytest

from confluent_sql.context import BACKGROUND, Context
from confluent_sql.exceptions import (
    ComputePoolExhaustedError,
    InterfaceError,
    OperationalError,
    RequestTimeoutError,
    ResultsNotReadyError,
    StatementDeletedError,
    StatementNotFoundError,
    StatementStoppedError,
)
from confluent_sql.execution_mode import ExecutionMode
from confluent_sql.result_readers import (
    AppendOnlyResultReader,
    ChangeloggedRow,
    DictRowFormatter,
    RowFormatter,
    TupleRowFormatter,
)
from confluent_sql.statement import Op, Phase, Schema, Statement


@pytest.fixture
def schema_fixture():
    """Create a test schema with id, name, and value columns."""
    schema = MagicMock(spec=Schema)
    col_id = MagicMock()
    col_id.name = "id"
    col_name = MagicMock()
    col_name.name = "name"
    col_value = MagicMock()
    col_value.name = "value"
    schema.columns = [col_id, col_name, col_value]
    return schema


@pytest.fixture
def mock_connection():
    """Create a mock connection for testing, with a real blocking-read window: readers do
    arithmetic on it (a retry's pacing pause is capped by the time it leaves)."""
    connection = MagicMock()
    connection.timeouts.statement_results_response_wallclock_secs = 30.0
    return connection


@pytest.fixture
def mock_statement_with_schema(schema_fixture):
    """Create a mock statement with schema."""
    statement = MagicMock(spec=Statement)
    statement.name = "test-query"
    statement.schema = schema_fixture
    statement.type_converter = MagicMock()
    return statement


class TestRowFormatter:
    """Tests for RowFormatter family (RowFormatter, TupleRowFormatter, DictRowFormatter)."""

    def test_create_tuple_formatter(self, schema_fixture):
        """Test creating a TupleRowFormatter via factory."""
        formatter = RowFormatter.create(as_dict=False, schema=schema_fixture)

        assert isinstance(formatter, TupleRowFormatter)

    def test_create_dict_formatter(self, schema_fixture):
        """Test creating a DictRowFormatter via factory."""
        formatter = RowFormatter.create(as_dict=True, schema=schema_fixture)

        assert isinstance(formatter, DictRowFormatter)

    def test_create_dict_formatter_requires_schema(self):
        """Test that creating a DictRowFormatter without schema raises InterfaceError."""
        with pytest.raises(InterfaceError, match="Schema required to format rows as dicts"):
            RowFormatter.create(as_dict=True, schema=None)

    def test_tuple_formatter_pass_through(self, schema_fixture):
        """Test that TupleRowFormatter returns rows unchanged."""
        formatter = RowFormatter.create(as_dict=False, schema=schema_fixture)
        row = (1, "hello", 3.14)

        result = formatter.format(row)

        assert result is row
        assert result == (1, "hello", 3.14)

    def test_dict_formatter_converts_to_dict(self, schema_fixture):
        """Test that DictRowFormatter converts tuples to dicts."""
        formatter = RowFormatter.create(as_dict=True, schema=schema_fixture)
        row = (1, "hello", 3.14)

        result = formatter.format(row)

        assert isinstance(result, dict)
        assert result == {"id": 1, "name": "hello", "value": 3.14}

    def test_dict_formatter_with_none_value(self, schema_fixture):
        """Test that DictRowFormatter handles None values in rows."""
        formatter = RowFormatter.create(as_dict=True, schema=schema_fixture)
        row = (42, None, 2.71)

        result = formatter.format(row)

        assert result == {"id": 42, "name": None, "value": 2.71}

    def test_dict_formatter_preserves_column_order(self, schema_fixture):
        """Test that DictRowFormatter maps values to correct column names."""
        formatter = RowFormatter.create(as_dict=True, schema=schema_fixture)
        # Column order: id, name, value
        row = (999, "test", 1.23)

        result = formatter.format(row)

        assert isinstance(result, dict)
        assert result["id"] == 999
        assert result["name"] == "test"
        assert abs(result["value"] - 1.23) < 1e-9  # Avoid floating point equality issues


class TestAppendOnlyResultReader:
    """Tests for AppendOnlyResultReader initialization and lazy formatter creation."""

    @pytest.fixture
    def mock_statement_without_schema(self):
        """Create a mock statement without schema (simulating pre-execution state)."""
        statement = MagicMock(spec=Statement)
        statement.name = "test-query"
        statement.schema = None  # Schema not yet available
        statement.type_converter = MagicMock()
        return statement

    @pytest.fixture
    def mock_statement_with_schema(self, schema_fixture):
        """Create a mock statement with schema (simulating post-execution state)."""
        statement = MagicMock(spec=Statement)
        statement.name = "test-query"
        statement.schema = schema_fixture
        statement.type_converter = MagicMock()
        return statement

    def test_initialization_with_as_dict_true_and_no_schema(
        self, mock_connection, mock_statement_without_schema
    ):
        """Test that ResultReader can be initialized with as_dict=True even when schema is None.

        This is critical because schema is populated asynchronously for DML queries.
        The formatter should be created lazily when actually needed, not at initialization.

        This test would have caught the bug where RowFormatter.create() was called
        too early in __init__(), before statement.schema was available.
        """
        # This should NOT raise an error, even though as_dict=True and schema=None
        reader = AppendOnlyResultReader(
            connection=mock_connection,
            statement=mock_statement_without_schema,
            execution_mode=ExecutionMode.SNAPSHOT,
            as_dict=True,
        )

        # Formatter should not be created yet
        assert reader._row_formatter is None
        assert reader._as_dict is True

    def test_lazy_formatter_creation_on_fetch(self, mock_connection, mock_statement_with_schema):
        """Test that the formatter is lazily created when first needed during _fetch_next_page().

        The formatter should be created on the first call to _fetch_next_page(),
        at which point statement.schema is guaranteed to be available.
        """
        # Setup mock to simulate results fetching
        mock_statement_with_schema.can_fetch_results.return_value = True
        mock_statement_with_schema.type_converter.to_python_row.return_value = (1, "test", 3.14)

        mock_connection._get_statement_results.return_value = (
            [ChangeloggedRow(Op.INSERT, (1, "test", 3.14))],
            None,  # No next page
        )

        reader = AppendOnlyResultReader(
            connection=mock_connection,
            statement=mock_statement_with_schema,
            execution_mode=ExecutionMode.SNAPSHOT,
            as_dict=True,
        )

        # Formatter should not exist yet
        assert reader._row_formatter is None

        # Call _fetch_next_page which should lazily create the formatter
        reader._fetch_next_page()

        # Now formatter should be created and be a DictRowFormatter
        assert reader._row_formatter is not None
        assert isinstance(reader._row_formatter, DictRowFormatter)

    def test_formatter_created_with_tuple_mode(self, mock_connection, mock_statement_with_schema):
        """Test that TupleRowFormatter is created when as_dict=False."""
        mock_statement_with_schema.can_fetch_results.return_value = True
        mock_statement_with_schema.type_converter.to_python_row.return_value = (1, "test", 3.14)

        mock_connection._get_statement_results.return_value = (
            [ChangeloggedRow(Op.INSERT, (1, "test", 3.14))],
            None,
        )

        reader = AppendOnlyResultReader(
            connection=mock_connection,
            statement=mock_statement_with_schema,
            execution_mode=ExecutionMode.SNAPSHOT,
            as_dict=False,
        )

        # Formatter should not exist yet
        assert reader._row_formatter is None

        # Call _fetch_next_page which should lazily create the formatter
        reader._fetch_next_page()

        # Now formatter should be created and be a TupleRowFormatter
        assert reader._row_formatter is not None
        assert isinstance(reader._row_formatter, TupleRowFormatter)

    def test_iteration_handles_empty_first_page_with_next_page_available(
        self, mock_connection, mock_statement_with_schema
    ):
        """Test that iteration doesn't short-circuit when the first page is empty but more pages
        exist.

        This test reproduces the bug where iteration would raise StopIteration immediately
        after fetching an empty page, even though _next_page indicates more pages are available.

        In streaming mode, the server may return an empty initial page while data is still arriving.
        The iterator should keep trying to fetch data instead of giving up prematurely.

        Scenario:
        1. First __next__() call fetches page 1: empty results, but _next_page="page_2_token"
        2. Second __next__() call should fetch page 2: has actual row data
        3. Iterator should return rows, not raise StopIteration after empty page
        """
        # Setup: Mock the server to return empty first page, then results on second page
        mock_statement_with_schema.can_fetch_results.return_value = True
        mock_statement_with_schema.type_converter.to_python_row.side_effect = [
            # Second fetch will return actual rows
            (1, "alice", 100),
            (2, "bob", 200),
        ]

        # Mock the connection's pause configuration (no pause between fetches)
        mock_connection.statement_results_page_fetch_pause_secs = 0.0

        # First call to _get_statement_results returns empty page with next_page token
        # Second call returns actual rows with no next page
        mock_connection._get_statement_results.side_effect = [
            ([], "page_2_token"),  # Empty first page, but more to come
            (
                [
                    ChangeloggedRow(Op.INSERT, (1, "alice", 100)),
                    ChangeloggedRow(Op.INSERT, (2, "bob", 200)),
                ],
                None,
            ),  # Rows on second page, no more after
        ]

        reader = AppendOnlyResultReader(
            connection=mock_connection,
            statement=mock_statement_with_schema,
            execution_mode=ExecutionMode.STREAMING_QUERY,
            as_dict=False,
        )

        # Attempt to iterate and collect all rows
        collected_rows = []
        try:
            for row in reader:
                collected_rows.append(row)
        except StopIteration:
            # If we get StopIteration before collecting rows, the bug is present
            pass

        # EXPECTED: Should have collected both rows (1, "alice", 100) and (2, "bob", 200)
        # ACTUAL WITH BUG: Iterator raises StopIteration after empty first page, never fetching
        # page 2
        assert len(collected_rows) == 2, (
            f"Expected 2 rows but got {len(collected_rows)}. "
            "Bug present: __next__() raises StopIteration after empty page, "
            "even though _next_page indicates more pages are available."
        )
        assert collected_rows[0] == (1, "alice", 100)
        assert collected_rows[1] == (2, "bob", 200)


class TestIsExhausted:
    """Tests for the _is_exhausted() helper method."""

    def test_is_exhausted_when_fetch_called_and_no_next_page(
        self, mock_connection, mock_statement_with_schema
    ):
        """Test that _is_exhausted() returns True when we've fetched and there's no next page."""
        mock_statement_with_schema.can_fetch_results.return_value = True
        mock_statement_with_schema.type_converter.to_python_row.return_value = (1, "test", 3.14)

        mock_connection._get_statement_results.return_value = (
            [ChangeloggedRow(Op.INSERT, (1, "test", 3.14))],
            None,  # No next page
        )

        reader = AppendOnlyResultReader(
            connection=mock_connection,
            statement=mock_statement_with_schema,
            execution_mode=ExecutionMode.SNAPSHOT,
            as_dict=False,
        )

        # Fetch once, which sets _fetch_next_page_called=True and _next_page=None
        reader._fetch_next_page()

        # Should be exhausted
        assert reader._is_exhausted() is True

    def test_is_exhausted_false_when_never_fetched(
        self, mock_connection, mock_statement_with_schema
    ):
        """Test that _is_exhausted() returns False when we've never fetched yet."""
        reader = AppendOnlyResultReader(
            connection=mock_connection,
            statement=mock_statement_with_schema,
            execution_mode=ExecutionMode.SNAPSHOT,
            as_dict=False,
        )

        # Should not be exhausted (we haven't fetched yet)
        assert reader._is_exhausted() is False

    def test_is_exhausted_false_when_next_page_available(
        self, mock_connection, mock_statement_with_schema
    ):
        """Test that _is_exhausted() returns False when there's a next page available."""
        mock_statement_with_schema.can_fetch_results.return_value = True
        mock_statement_with_schema.type_converter.to_python_row.return_value = (1, "test", 3.14)

        mock_connection._get_statement_results.return_value = (
            [ChangeloggedRow(Op.INSERT, (1, "test", 3.14))],
            "next_page_token",  # Next page available
        )

        reader = AppendOnlyResultReader(
            connection=mock_connection,
            statement=mock_statement_with_schema,
            execution_mode=ExecutionMode.SNAPSHOT,
            as_dict=False,
        )

        # Fetch once, which sets _fetch_next_page_called=True and _next_page="next_page_token"
        reader._fetch_next_page()

        # Should not be exhausted (more pages available)
        assert reader._is_exhausted() is False


class _PageReplayingReaders:
    """Builds a reader over a mock connection whose result-page fetches replay canned pages."""

    PAGE_TOKEN = "page-2"

    # A blocking read's tolerance is a wall-clock window, not an attempt count.
    WINDOW_SECS = 30.0

    @staticmethod
    def _rows(*ids: int) -> list[ChangeloggedRow]:
        return [ChangeloggedRow(Op.INSERT, (i, f"n{i}", i * 100)) for i in ids]

    def _reader(
        self, mock_connection, mock_statement_with_schema, mode, *pages, pending_ctx=BACKGROUND
    ):
        """A reader whose result-page fetches replay `pages`: each an exception to raise or a
        (rows, next_page) result to return. `pending_ctx` is execute()'s deadline for a
        statement still PENDING."""
        mock_statement_with_schema.can_fetch_results.return_value = True
        mock_statement_with_schema.type_converter.to_python_row.side_effect = lambda row: row
        mock_connection.statement_results_page_fetch_pause_secs = 0.0
        mock_connection.timeouts.statement_results_response_wallclock_secs = self.WINDOW_SECS
        mock_connection._get_statement_results.side_effect = list(pages)
        return AppendOnlyResultReader(
            connection=mock_connection,
            statement=mock_statement_with_schema,
            execution_mode=mode,
            as_dict=False,
            pending_ctx=pending_ctx,
        )


class TestBlockingIterationToleratesPageTimeouts(_PageReplayingReaders):
    """One slow results GET (an httpx timeout, surfaced as RequestTimeoutError) is "no news yet" to
    a reader that is blocking by contract -- iteration, fetchall(), snapshot fetches -- not a
    failure (#236's shape, for result pages). The non-blocking streaming fetch path makes at most
    one request and keeps surfacing the error, since its caller owns the polling loop."""

    def test_iteration_survives_a_timed_out_page_and_refetches_the_same_page(
        self, mock_connection, mock_statement_with_schema
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.STREAMING_QUERY,
            ([], self.PAGE_TOKEN),
            RequestTimeoutError("slow"),
            (self._rows(1, 2), None),
        )

        assert [row for row in reader] == [(1, "n1", 100), (2, "n2", 200)]

        calls = mock_connection._get_statement_results.call_args_list
        assert [c.args for c in calls] == [
            ("test-query", None),
            ("test-query", self.PAGE_TOKEN),
            ("test-query", self.PAGE_TOKEN),
        ]

    # How many slow pages fit in the window depends only on how long each one took.

    @dataclass
    class _SlowPage:
        """A page fetch that takes `secs` of (fake) time and then times out."""

        secs: float
        error: RequestTimeoutError

    @pytest.fixture(autouse=True)
    def fake_clock(self, monkeypatch):
        clock = [1000.0]
        monkeypatch.setattr(time, "monotonic", lambda: clock[0])
        return clock

    def _timing_out_reader(self, mock_connection, mock_statement_with_schema, clock, mode, *pages):
        """Like `_reader`, but a `_SlowPage` advances the fake clock before raising."""
        replay = iter(pages)
        self.fetch_remaining_secs: list[float | None] = []

        def fetch(*_args, ctx):
            self.fetch_remaining_secs.append(ctx.remaining_secs())
            page = next(replay)
            if isinstance(page, self._SlowPage):
                clock[0] += page.secs
                raise page.error
            return page

        reader = self._reader(mock_connection, mock_statement_with_schema, mode)
        mock_connection._get_statement_results.side_effect = fetch
        return reader

    def _slow(self, count: int, secs: float) -> list:
        return [self._SlowPage(secs, RequestTimeoutError(f"slow-{i}")) for i in range(count)]

    def test_many_quick_timeouts_inside_the_window_are_tolerated(
        self, mock_connection, mock_statement_with_schema, fake_clock
    ):
        # Ten timeouts in a row would have blown the old three-attempt limit.
        reader = self._timing_out_reader(
            mock_connection,
            mock_statement_with_schema,
            fake_clock,
            ExecutionMode.SNAPSHOT,
            *self._slow(10, 1.0),
            (self._rows(1), None),
        )

        assert list(reader) == [(1, "n1", 100)]

    def test_timeouts_spanning_the_window_raise_the_last_one(
        self, mock_connection, mock_statement_with_schema, fake_clock
    ):
        slow = self._slow(5, 10.0)
        reader = self._timing_out_reader(
            mock_connection, mock_statement_with_schema, fake_clock, ExecutionMode.SNAPSHOT, *slow
        )

        with pytest.raises(RequestTimeoutError) as exc_info:
            next(reader)

        # 10s + 10s + 10s reaches the 30s window on the third slow page.
        assert exc_info.value is slow[2].error
        assert mock_connection._get_statement_results.call_count == 3

    def test_every_fetch_in_a_run_is_bounded_by_the_runs_deadline(
        self, mock_connection, mock_statement_with_schema, fake_clock
    ):
        """The window is a `Context` handed to each page fetch, so the request itself is capped at
        the time left: a fetch started near the end of the window cannot run past it."""
        reader = self._timing_out_reader(
            mock_connection,
            mock_statement_with_schema,
            fake_clock,
            ExecutionMode.SNAPSHOT,
            *self._slow(2, 10.0),
            (self._rows(1), None),
        )

        assert list(reader) == [(1, "n1", 100)]
        assert self.fetch_remaining_secs == [self.WINDOW_SECS, 20.0, 10.0]

    def test_a_response_starts_a_fresh_window_for_the_next_fetch(
        self, mock_connection, mock_statement_with_schema, fake_clock
    ):
        reader = self._timing_out_reader(
            mock_connection,
            mock_statement_with_schema,
            fake_clock,
            ExecutionMode.STREAMING_QUERY,
            *self._slow(1, 10.0),
            ([], self.PAGE_TOKEN),  # an empty page is still a response: it ends the run
            *self._slow(1, 10.0),
            (self._rows(1), None),
        )

        assert list(reader) == [(1, "n1", 100)]
        assert self.fetch_remaining_secs == [self.WINDOW_SECS, 20.0, self.WINDOW_SECS, 20.0]

    def test_the_pacing_pause_is_not_charged_to_the_window(
        self, mock_connection, mock_statement_with_schema, fake_clock, monkeypatch
    ):
        """The deliberate pause between fetches is not server response time: even one longer than
        the whole window must leave the next fetch its full window, not a 1ms timeout."""
        monkeypatch.setattr(
            time, "sleep", lambda secs: fake_clock.__setitem__(0, fake_clock[0] + secs)
        )
        reader = self._timing_out_reader(
            mock_connection,
            mock_statement_with_schema,
            fake_clock,
            ExecutionMode.STREAMING_QUERY,
            ([], self.PAGE_TOKEN),
            (self._rows(1), None),
        )
        mock_connection.statement_results_page_fetch_pause_secs = self.WINDOW_SECS + 10.0

        assert list(reader) == [(1, "n1", 100)]
        assert self.fetch_remaining_secs == [self.WINDOW_SECS, self.WINDOW_SECS]

    def test_a_successful_page_restarts_the_window(
        self, mock_connection, mock_statement_with_schema, fake_clock
    ):
        streak = self._slow(2, 10.0)  # 20s of the 30s window, twice over
        reader = self._timing_out_reader(
            mock_connection,
            mock_statement_with_schema,
            fake_clock,
            ExecutionMode.STREAMING_QUERY,
            *streak,
            ([], self.PAGE_TOKEN),  # an empty page still counts as a successful fetch
            *streak,
            (self._rows(1), None),
        )

        assert list(reader) == [(1, "n1", 100)]

    def test_snapshot_fetchmany_and_fetchall_block_through_a_timeout(
        self, mock_connection, mock_statement_with_schema
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.SNAPSHOT,
            RequestTimeoutError("slow"),
            (self._rows(1, 2, 3), None),
        )

        assert reader.fetchmany(2) == [(1, "n1", 100), (2, "n2", 200)]
        assert reader.fetchall() == [(3, "n3", 300)]

    def test_other_operational_errors_are_not_tolerated(
        self, mock_connection, mock_statement_with_schema
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.SNAPSHOT,
            OperationalError("boom"),
            (self._rows(1), None),
        )

        with pytest.raises(OperationalError, match="boom") as exc_info:
            next(reader)

        assert not isinstance(exc_info.value, RequestTimeoutError)
        assert mock_connection._get_statement_results.call_count == 1

    def test_nonblocking_streaming_fetch_still_surfaces_the_timeout_and_stays_retryable(
        self, mock_connection, mock_statement_with_schema
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.STREAMING_QUERY,
            RequestTimeoutError("slow"),
            (self._rows(1), None),
        )

        with pytest.raises(RequestTimeoutError):
            reader.fetchone()
        assert mock_connection._get_statement_results.call_count == 1  # one request, no retry

        assert reader.fetchone() == (1, "n1", 100)  # the caller's own retry works: state intact


class _StatusCheckingReaders(_PageReplayingReaders):
    """Readers that refresh their statement's status (#357), under a fake clock: `status` sets
    the phase the refresh reports."""

    NAME = "test-query"

    @pytest.fixture(autouse=True)
    def fake_clock(self, monkeypatch):
        """Fake time; a sleep advances it and is recorded in `self.slept`."""
        clock = [1000.0]
        self.slept: list[float] = []

        def sleep(secs: float) -> None:
            self.slept.append(secs)
            clock[0] += secs

        monkeypatch.setattr(time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(time, "sleep", sleep)
        return clock

    @pytest.fixture
    def status(self, mock_connection, row_type_registry, statement_response_factory):
        """Set the phase (and detail) the status refresh reports; RUNNING until told otherwise."""

        def set_status(phase: str = "RUNNING", detail: str = "") -> None:
            mock_connection._statements.get.return_value = Statement.from_response(
                row_type_registry,
                statement_response_factory(name=self.NAME, phase=phase, status_detail=detail),
            )

        set_status()
        mock_connection._statements.latest_exception_message.return_value = None
        return set_status

    @staticmethod
    def _not_ready() -> ResultsNotReadyError:
        return ResultsNotReadyError("not ready (409)", "test-query", http_status_code=409)


class TestNotReadyResults(_StatusCheckingReaders):
    """`ResultsNotReadyError` (a 409 "not ready", or a 200 with no data) is "nothing yet" (#357):
    the reader checks the statement's status, raising if it failed, stopped or was deleted, and
    otherwise asks for the same page again. Blocking reads keep at it within their window, which a
    not-ready answer does not restart; a non-blocking fetch returns empty."""

    def test_iteration_asks_for_the_same_page_again(
        self, mock_connection, mock_statement_with_schema, status
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.STREAMING_QUERY,
            self._not_ready(),
            ([], self.PAGE_TOKEN),
            self._not_ready(),
            (self._rows(1), None),
        )

        assert list(reader) == [(1, "n1", 100)]
        calls = mock_connection._get_statement_results.call_args_list
        assert [c.args for c in calls] == [
            (self.NAME, None),
            (self.NAME, None),
            (self.NAME, self.PAGE_TOKEN),
            (self.NAME, self.PAGE_TOKEN),
        ]
        # The status was checked after each not-ready answer, bounded by the read's window.
        assert mock_connection._statements.get.call_count == 2
        assert mock_connection._statements.get.call_args.kwargs["ctx"].remaining_secs() is not None

    def test_a_nonblocking_fetch_returns_empty_with_reader_state_untouched(
        self, mock_connection, mock_statement_with_schema, status
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.STREAMING_QUERY,
            self._not_ready(),
            (self._rows(1), None),
        )

        assert reader.fetchone() is None
        assert mock_connection._get_statement_results.call_count == 1  # one request, no retry
        assert reader.may_have_results  # not mistaken for the end of the results

        assert reader.fetchone() == (1, "n1", 100)
        assert mock_connection._get_statement_results.call_args.args == (self.NAME, None)

    @pytest.mark.parametrize(
        ("phase", "error", "match"),
        [
            ("FAILED", OperationalError, "failed: bad cast"),
            ("DEGRADED", OperationalError, "DEGRADED state: bad cast"),
            ("STOPPED", StatementStoppedError, "stopped before it was ready: bad cast"),
        ],
    )
    @pytest.mark.parametrize("mode", [ExecutionMode.SNAPSHOT, ExecutionMode.STREAMING_QUERY])
    def test_a_broken_statement_raises(
        self, mock_connection, mock_statement_with_schema, status, phase, error, match, mode
    ):
        status(phase, "bad cast")
        reader = self._reader(mock_connection, mock_statement_with_schema, mode, self._not_ready())

        with pytest.raises(error, match=match):
            reader.fetchone()

    def test_a_failure_names_its_cause_from_the_exceptions_list(
        self, mock_connection, mock_statement_with_schema, status
    ):
        """The status detail only paraphrases a run-time failure; /exceptions has the cause."""
        status("FAILED", "a value could not be converted to a numeric")
        mock_connection._statements.latest_exception_message.return_value = (
            "Failed to parse number: Invalid character found."
        )
        reader = self._reader(
            mock_connection, mock_statement_with_schema, ExecutionMode.SNAPSHOT, self._not_ready()
        )

        with pytest.raises(OperationalError) as exc_info:
            reader.fetchone()

        message = str(exc_info.value)
        assert "a value could not be converted to a numeric" in message
        assert "Failed to parse number: Invalid character found." in message

    def test_a_deleted_statement_raises_statement_deleted(
        self, mock_connection, mock_statement_with_schema, status
    ):
        mock_connection._statements.get.side_effect = StatementNotFoundError("gone", self.NAME)
        reader = self._reader(
            mock_connection, mock_statement_with_schema, ExecutionMode.SNAPSHOT, self._not_ready()
        )

        with pytest.raises(StatementDeletedError) as exc_info:
            next(reader)

        assert exc_info.value.statement_name == self.NAME

    def test_not_ready_past_the_window_raises_and_does_not_restart_it(
        self, mock_connection, mock_statement_with_schema, status, fake_clock
    ):
        """Not-ready answers are neither progress nor a failure: they don't restart the window,
        so a statement whose results never become readable can't block a read forever."""

        def slow_not_ready(*_args, ctx):  # noqa: ARG001
            fake_clock[0] += 10.0
            raise self._not_ready()

        reader = self._reader(mock_connection, mock_statement_with_schema, ExecutionMode.SNAPSHOT)
        mock_connection._get_statement_results.side_effect = slow_not_ready

        with pytest.raises(ResultsNotReadyError, match="30"):
            next(reader)

        # 10s + 10s + 10s reaches the 30s window on the third not-ready answer.
        assert mock_connection._get_statement_results.call_count == 3

    def test_a_status_check_timing_out_past_the_window_reports_not_ready(
        self, mock_connection, mock_statement_with_schema, status, fake_clock
    ):
        """The window runs out during the status check that follows a not-ready answer: the read
        reports what it knows (not ready within the window), not the check's request timeout."""
        reader = self._reader(
            mock_connection, mock_statement_with_schema, ExecutionMode.SNAPSHOT, self._not_ready()
        )

        def slow_status(*_args, **_kwargs):
            fake_clock[0] += self.WINDOW_SECS + 1
            raise RequestTimeoutError("status check timed out")

        mock_connection._statements.get.side_effect = slow_status

        with pytest.raises(ResultsNotReadyError, match="30"):
            next(reader)

    def test_a_status_check_timing_out_within_the_window_is_retried(
        self,
        mock_connection,
        mock_statement_with_schema,
        status,
        fake_clock,
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.SNAPSHOT,
            self._not_ready(),
            (self._rows(1), None),
        )
        mock_connection._statements.get.side_effect = RequestTimeoutError("status check timed out")

        assert list(reader) == [(1, "n1", 100)]

    def test_a_nonblocking_fetch_surfaces_a_status_check_timeout(
        self, mock_connection, mock_statement_with_schema, status
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.STREAMING_QUERY,
            self._not_ready(),
            (self._rows(1), None),
        )
        mock_connection._statements.get.side_effect = RequestTimeoutError("status check timed out")

        with pytest.raises(RequestTimeoutError):
            reader.fetchone()
        assert reader.fetchone() == (1, "n1", 100)  # state intact: the caller's retry works

    def test_a_retry_pause_is_capped_by_the_window_and_no_request_outlives_it(
        self, mock_connection, mock_statement_with_schema, status
    ):
        """A pacing pause longer than the window left must not overrun it, nor be followed by a
        request the window can't wait for: the read reports not ready at the deadline."""
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.SNAPSHOT,
            self._not_ready(),
            (self._rows(1), None),
        )
        mock_connection.statement_results_page_fetch_pause_secs = self.WINDOW_SECS + 10

        with pytest.raises(ResultsNotReadyError, match="30"):
            next(reader)

        assert sum(self.slept) == pytest.approx(self.WINDOW_SECS)
        assert mock_connection._get_statement_results.call_count == 1

    def test_a_retry_pause_that_fits_the_window_is_served_whole(
        self, mock_connection, mock_statement_with_schema, status
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.SNAPSHOT,
            self._not_ready(),
            self._not_ready(),
            (self._rows(1), None),
        )
        mock_connection.statement_results_page_fetch_pause_secs = 10.0

        assert list(reader) == [(1, "n1", 100)]
        assert self.slept == [pytest.approx(10.0), pytest.approx(10.0)]

    # A COMPLETED statement whose results stay unreadable: the status check may follow the
    # statement finishing between two requests, so this is a wall-clock grace, not one answer.

    def _paced_by(self, mock_connection, fake_clock, secs, *answers):
        """Make each results request take `secs` of fake time, then give the next answer."""
        replay = iter(answers)

        def fetch(*_args, ctx):  # noqa: ARG001
            fake_clock[0] += secs
            answer = next(replay)
            if isinstance(answer, Exception):
                raise answer
            return answer

        mock_connection._get_statement_results.side_effect = fetch

    def test_a_completed_statement_s_results_lagging_briefly_are_read(
        self, mock_connection, mock_statement_with_schema, status
    ):
        status("COMPLETED")
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.STREAMING_QUERY,
            self._not_ready(),
            (self._rows(1), None),
        )

        assert reader.fetchone() is None
        assert reader.fetchone() == (1, "n1", 100)

    @pytest.mark.parametrize("blocking", [True, False], ids=["blocking", "nonblocking"])
    def test_a_completed_statement_s_results_never_readable_raise_past_the_grace(
        self, mock_connection, mock_statement_with_schema, status, fake_clock, blocking
    ):
        """Not an endless polling loop, nor (blocking) a generic not-ready error at the end of
        the read window: the statement completed, and its results can't be read."""
        status("COMPLETED")
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.SNAPSHOT if blocking else ExecutionMode.STREAMING_QUERY,
        )
        self._paced_by(mock_connection, fake_clock, 4.0, *[self._not_ready()] * 10)

        with pytest.raises(OperationalError, match="completed, but its results could not be read"):
            if blocking:
                next(reader)
            else:
                while reader.may_have_results:
                    reader.fetchone()

        # COMPLETED first seen after the 1st answer; the 4th comes 12s later, past the 10s grace.
        assert mock_connection._get_statement_results.call_count == 4

    def test_a_served_page_restarts_the_completed_grace(
        self, mock_connection, mock_statement_with_schema, status, fake_clock
    ):
        status("COMPLETED")
        reader = self._reader(mock_connection, mock_statement_with_schema, ExecutionMode.SNAPSHOT)
        self._paced_by(
            mock_connection,
            fake_clock,
            6.0,
            self._not_ready(),  # COMPLETED seen at 6s
            ([], self.PAGE_TOKEN),  # served at 12s: progress
            self._not_ready(),  # 18s: a fresh grace starts here, not at 6s
            self._not_ready(),  # 24s: 6s into it
            (self._rows(1), None),
        )

        assert list(reader) == [(1, "n1", 100)]

    def test_not_ready_answers_are_counted_apart_from_pages(
        self, mock_connection, mock_statement_with_schema, status
    ):
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.SNAPSHOT,
            self._not_ready(),
            self._not_ready(),
            (self._rows(1), None),
        )

        assert reader.fetchall() == [(1, "n1", 100)]
        assert reader.metrics.not_ready_fetches == 2
        assert reader.metrics.total_page_fetches == 1

    def test_not_ready_requests_count_toward_fetch_request_time(
        self, mock_connection, mock_statement_with_schema, status, fake_clock
    ):
        reader = self._reader(mock_connection, mock_statement_with_schema, ExecutionMode.SNAPSHOT)
        answers = iter([(self._not_ready(), 2.0), (self._not_ready(), 3.0), (self._rows(1), 0.5)])

        def fetch(*_args, ctx):
            answer, secs = next(answers)
            fake_clock[0] += secs
            if isinstance(answer, ResultsNotReadyError):
                raise answer
            return answer, None

        mock_connection._get_statement_results.side_effect = fetch

        assert reader.fetchall() == [(1, "n1", 100)]
        assert reader.metrics.fetch_request_secs == pytest.approx(5.5)


class TestPendingStatementWatch(_StatusCheckingReaders):
    """execute() returns as soon as a query has traits, often while it is still PENDING (#357).
    While its statement is PENDING, a reader refreshes the status after each empty or not-ready
    answer: it raises if the statement broke, ran out of compute pool, or is still PENDING past
    execute()'s timeout, and stops looking once the statement is RUNNING. Rows are read as they
    come, PENDING or not."""

    @pytest.fixture
    def statuses(self, mock_connection, row_type_registry, statement_response_factory):
        """Set the phases successive status refreshes report."""

        def set_statuses(*phases: str, scaling_state: str = "OK") -> None:
            mock_connection._statements.get.side_effect = [
                Statement.from_response(
                    row_type_registry,
                    statement_response_factory(
                        name=self.NAME, phase=phase, scaling_state=scaling_state
                    ),
                )
                for phase in phases
            ]

        mock_connection._statements.latest_exception_message.return_value = None
        return set_statuses

    @pytest.fixture
    def pending_statement(self, mock_statement_with_schema):
        mock_statement_with_schema.phase = Phase.PENDING
        return mock_statement_with_schema

    def _empty(self):
        return ([], self.PAGE_TOKEN)

    def test_empty_pages_refresh_the_status_until_running(
        self, mock_connection, pending_statement, statuses
    ):
        statuses("PENDING", "RUNNING")
        reader = self._reader(
            mock_connection,
            pending_statement,
            ExecutionMode.STREAMING_QUERY,
            self._empty(),
            self._empty(),
            self._empty(),
            (self._rows(1), None),
        )

        assert list(reader) == [(1, "n1", 100)]
        assert mock_connection._statements.get.call_count == 2  # not after RUNNING was seen

    def test_rows_served_while_pending_need_no_status_refresh(
        self, mock_connection, pending_statement, statuses
    ):
        reader = self._reader(
            mock_connection, pending_statement, ExecutionMode.SNAPSHOT, (self._rows(1), None)
        )

        assert list(reader) == [(1, "n1", 100)]
        mock_connection._statements.get.assert_not_called()

    def test_a_running_statement_s_empty_pages_need_no_status_refresh(
        self, mock_connection, mock_statement_with_schema, statuses
    ):
        mock_statement_with_schema.phase = Phase.RUNNING
        reader = self._reader(
            mock_connection,
            mock_statement_with_schema,
            ExecutionMode.STREAMING_QUERY,
            self._empty(),
            (self._rows(1), None),
        )

        assert list(reader) == [(1, "n1", 100)]
        mock_connection._statements.get.assert_not_called()

    def test_a_statement_failing_while_pending_raises(
        self, mock_connection, pending_statement, statuses
    ):
        statuses("FAILED")
        reader = self._reader(
            mock_connection, pending_statement, ExecutionMode.STREAMING_QUERY, self._empty()
        )

        with pytest.raises(OperationalError, match=f"Statement '{self.NAME}' failed"):
            reader.fetchone()

    def test_pool_exhaustion_deletes_the_statement_and_raises(
        self, mock_connection, pending_statement, statuses
    ):
        statuses("PENDING", scaling_state="POOL_EXHAUSTED")
        reader = self._reader(
            mock_connection, pending_statement, ExecutionMode.STREAMING_QUERY, self._empty()
        )

        with pytest.raises(ComputePoolExhaustedError) as exc_info:
            reader.fetchone()

        assert exc_info.value.statement_deleted is True
        mock_connection.delete_statement.assert_called_once_with(self.NAME)
        pending_statement.set_deleted.assert_called_once()  # the cursor's copy, shared

    def test_still_pending_past_execute_s_timeout_raises(
        self, mock_connection, pending_statement, statuses, fake_clock
    ):
        """execute()'s timeout bounds the time a statement may stay PENDING, as it did when
        execute() waited for RUNNING itself; empty pages don't extend it."""
        statuses("PENDING", "PENDING", "PENDING")

        def slow_empty(*_args, ctx):  # noqa: ARG001
            fake_clock[0] += 3.0
            return self._empty()

        reader = self._reader(
            mock_connection,
            pending_statement,
            ExecutionMode.STREAMING_QUERY,
            pending_ctx=Context(deadline=fake_clock[0] + 5.0),
        )
        mock_connection._get_statement_results.side_effect = slow_empty

        with pytest.raises(OperationalError, match="still PENDING"):
            next(reader)

        # 3s leaves time; 6s is past the 5s deadline.
        assert mock_connection._get_statement_results.call_count == 2

    def test_execute_s_timeout_no_longer_applies_once_running(
        self, mock_connection, pending_statement, statuses, fake_clock
    ):
        statuses("RUNNING")
        reader = self._reader(
            mock_connection,
            pending_statement,
            ExecutionMode.STREAMING_QUERY,
            self._empty(),
            self._empty(),
            (self._rows(1), None),
            pending_ctx=Context(deadline=fake_clock[0] - 1.0),
        )

        assert list(reader) == [(1, "n1", 100)]

    def test_status_refreshes_timing_out_past_execute_s_timeout_raise(
        self, mock_connection, pending_statement, statuses, fake_clock
    ):
        """A refresh that times out is put off only while execute()'s timeout has time left:
        empty pages restart a blocking read's window, so otherwise a statement whose status
        can't be fetched could be waited on forever."""
        mock_connection._statements.get.side_effect = RequestTimeoutError("slow")

        def slow_empty(*_args, ctx):  # noqa: ARG001
            fake_clock[0] += 3.0
            return self._empty()

        reader = self._reader(
            mock_connection,
            pending_statement,
            ExecutionMode.STREAMING_QUERY,
            pending_ctx=Context(deadline=fake_clock[0] + 5.0),
        )
        mock_connection._get_statement_results.side_effect = slow_empty

        with pytest.raises(OperationalError, match="execute\\(\\)'s timeout") as exc_info:
            next(reader)

        assert isinstance(exc_info.value.__cause__, RequestTimeoutError)
        # 3s leaves time; 6s is past the 5s deadline.
        assert mock_connection._get_statement_results.call_count == 2

    def test_a_status_refresh_is_capped_at_execute_s_remaining_budget(
        self, mock_connection, pending_statement, statuses, fake_clock
    ):
        """With 1s of execute()'s timeout left, a slow refresh can't use up the 30s read window
        before the deadline is checked."""
        statuses("RUNNING")
        reader = self._reader(
            mock_connection,
            pending_statement,
            ExecutionMode.SNAPSHOT,
            self._empty(),
            (self._rows(1), None),
            pending_ctx=Context(deadline=fake_clock[0] + 1.0),
        )

        assert list(reader) == [(1, "n1", 100)]
        refresh_ctx = mock_connection._statements.get.call_args.kwargs["ctx"]
        assert refresh_ctx.remaining_secs() == pytest.approx(1.0)

    def test_a_refresh_past_execute_s_timeout_gets_the_read_s_window(
        self, mock_connection, pending_statement, statuses, fake_clock
    ):
        """Past the deadline the refresh isn't capped at nothing: a late fetch can still find
        the statement RUNNING."""
        statuses("RUNNING")
        reader = self._reader(
            mock_connection,
            pending_statement,
            ExecutionMode.SNAPSHOT,
            self._empty(),
            (self._rows(1), None),
            pending_ctx=Context(deadline=fake_clock[0] - 1.0),
        )

        assert list(reader) == [(1, "n1", 100)]
        refresh_ctx = mock_connection._statements.get.call_args.kwargs["ctx"]
        assert refresh_ctx.remaining_secs() == pytest.approx(self.WINDOW_SECS)

    def test_a_capped_refresh_timing_out_after_not_ready_raises_past_execute_s_timeout(
        self, mock_connection, pending_statement, statuses, fake_clock
    ):
        """The refresh after a not-ready answer runs to execute()'s deadline and times out
        there: that is the statement outlasting execute()'s timeout, not a slow page to retry."""

        def refresh_until_deadline(_name, *, ctx):
            fake_clock[0] += ctx.remaining_secs()
            raise RequestTimeoutError("slow")

        mock_connection._statements.get.side_effect = refresh_until_deadline
        reader = self._reader(
            mock_connection,
            pending_statement,
            ExecutionMode.SNAPSHOT,
            self._not_ready(),
            pending_ctx=Context(deadline=fake_clock[0] + 2.0),
        )

        with pytest.raises(OperationalError, match="execute\\(\\)'s timeout") as exc_info:
            next(reader)

        assert isinstance(exc_info.value.__cause__, RequestTimeoutError)
        assert mock_connection._get_statement_results.call_count == 1

    def test_a_status_refresh_timing_out_after_an_empty_page_is_tried_again_later(
        self, mock_connection, pending_statement, statuses
    ):
        """The page was progress; a slow status refresh only postpones the check."""
        statuses("RUNNING")
        mock_connection._statements.get.side_effect = [
            RequestTimeoutError("slow"),
            *mock_connection._statements.get.side_effect,
        ]
        reader = self._reader(
            mock_connection,
            pending_statement,
            ExecutionMode.STREAMING_QUERY,
            self._empty(),
            self._empty(),
            (self._rows(1), None),
        )

        assert list(reader) == [(1, "n1", 100)]
        assert mock_connection._statements.get.call_count == 2

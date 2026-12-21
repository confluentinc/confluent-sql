import re
import types
from unittest.mock import Mock

import pytest

from confluent_sql import (
    Cursor,
    InterfaceError,
    Property,
    ScanBoundedMode,
    StatementProperties,
)
from confluent_sql.connection import Connection
from confluent_sql.exceptions import (
    ComputePoolExhaustedError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    RequestTimeoutError,
    StatementNotFoundError,
    StatementStoppedError,
)
from confluent_sql.execution_mode import ExecutionMode
from confluent_sql.result_readers import ChangelogEventReader, ChangeloggedRow, FetchMetrics
from confluent_sql.statement import ChangelogRow, Op, Phase, Statement, WarningSeverity
from confluent_sql.statements_api import StatementsApi
from confluent_sql.types import RowTypeRegistry
from tests.unit.conftest import (
    CursorWithStatementFactory,
    MockConnectionFactory,
    ResultRowFactory,
    StatementResponseFactory,
)


@pytest.fixture()
def mock_connection_cursor(mock_connection_factory: MockConnectionFactory):
    """Fixture that provides a cursor from a mock connection. Closes the cursor after use."""
    mock_connection = mock_connection_factory(None, None)
    with mock_connection.closing_cursor() as mock_cursor:
        yield mock_cursor


class TestExecute:
    """Unit tests over cusor.execute*()."""

    @pytest.mark.parametrize(
        "properties",
        [
            {Property.DRY_RUN: "true"},
            {Property.DRY_RUN: "TRUE"},
            {Property.DRY_RUN: True},
            StatementProperties(extra={Property.DRY_RUN: "true"}),
        ],
        ids=["string", "uppercase", "bool", "statement-properties"],
    )
    def test_dry_run_property_points_to_connection_method(
        self, mock_connection_cursor: Cursor, properties
    ):
        with pytest.raises(InterfaceError, match="Connection.dry_run_statement"):
            mock_connection_cursor.execute("SELECT 1", properties=properties)
        mock_connection_cursor._connection._execute_statement.assert_not_called()  # type: ignore

    def test_dry_run_false_is_not_rejected(self, mock_connection_cursor: Cursor):
        mock_connection_cursor.execute("SELECT 1", properties={Property.DRY_RUN: "false"})
        mock_connection_cursor._connection._execute_statement.assert_called_once()  # type: ignore

    def test_executemany_throws(self, mock_connection_cursor: Cursor):
        """Test that executemany raises NotImplementedError (at this time)."""
        with pytest.raises(NotImplementedError):
            mock_connection_cursor.executemany("SELECT 1", [])

    def test_cursor_execute_deletes_prior_bounded_statement(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Prove that if executing a new statement after a bounded one, we delete the prior."""
        # Simulate that a prior statement for the cursor existed.
        mock_connection_cursor._statement = prior_statement = mocker.Mock()
        prior_statement.is_deletable = True
        prior_statement.is_deleted = False

        delete_statement_spy = mocker.spy(mock_connection_cursor, "delete_statement")

        mock_connection_cursor.execute("SELECT 1 AS col")

        delete_statement_spy.assert_called_once()

    def test_snapshot_scan_refusal_leaves_prior_statement_alone(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """A snapshot cursor refuses scan fields before touching its previous statement: the
        refusal is a caller error, so it must not cost them the statement they already have."""
        mock_connection_cursor._statement = prior_statement = mocker.Mock()
        prior_statement.is_deletable = True
        prior_statement.is_deleted = False
        delete_statement_spy = mocker.spy(mock_connection_cursor, "delete_statement")

        with pytest.raises(InterfaceError, match="scan options are streaming-only"):
            mock_connection_cursor.execute(
                "SELECT 1",
                properties=StatementProperties(scan_bounded_mode=ScanBoundedMode.LATEST_OFFSET),
            )

        delete_statement_spy.assert_not_called()
        assert mock_connection_cursor._statement is prior_statement
        mock_connection_cursor._connection._execute_statement.assert_not_called()  # type: ignore

    def test_execute_prior_unbounded_statement_logs_warning(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Prove that if executing a new statement after an unbounded one, we get a warning."""
        # Simulate that the prior statement was unbounded.
        mock_connection_cursor._statement = mocker.Mock()
        mock_connection_cursor._statement.is_deleted = False  # type: ignore
        mock_connection_cursor._statement.is_deletable = False  # type: ignore

        with pytest.warns(
            UserWarning,
            match="Executing a new statement on a cursor with an existing active statement",
        ):
            mock_connection_cursor.execute("SELECT 1 AS col")

    @pytest.mark.parametrize("empty_query", ["   ", "\n", "\t", ""])
    def test_hates_empty_statement(self, mock_connection_cursor: Cursor, empty_query: str):
        """Prove that executing an empty statement raises."""
        with pytest.raises(
            ProgrammingError,
            match="SQL statement cannot be empty",
        ):
            mock_connection_cursor.execute(empty_query)

    def test_execute_non_append_only_statement(
        self, mock_connection_cursor: Cursor, statement_response_factory: StatementResponseFactory
    ):
        """Prove that executing a non-append-only statement does not raise."""
        # Mock the connection's _get_statement to return a non-append-only statement.
        non_append_only_statement_dict = statement_response_factory(is_append_only=False)
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            non_append_only_statement_dict
        )

        mock_connection_cursor.execute("SELECT 1 AS col")

        # Prove that we set the result reader to a ChangelogEventReader, which can handle
        # non-append-only statements.
        assert isinstance(mock_connection_cursor._result_reader, ChangelogEventReader)

    def test_execute_raises_with_actual_statement_name_on_immediate_submission_failure(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
    ):
        """Prove that when the *submission* response (not a later poll) already reports FAILED,
        the raised OperationalError names the statement per the parsed response -- not the
        caller's statement_name argument, which is None on the common path where the caller lets
        the server generate a name. Regression test for the bug Copilot's review of #195 caught:
        interpolating the (usually None) statement_name parameter instead of
        self._statement.name."""
        failed_submission = statement_response_factory(
            phase="FAILED",
            status_detail="Invalid SQL syntax",
            name="dbapi-server-generated-name",
        )
        mock_connection_cursor._connection._execute_statement.return_value = (  # type: ignore
            failed_submission
        )

        with pytest.raises(
            OperationalError,
            match=r"Statement 'dbapi-server-generated-name' submission failed: Invalid SQL syntax",
        ):
            # statement_name intentionally omitted, as most callers do -- the server assigns one.
            mock_connection_cursor.execute("SELECT 1 AS col")

    def test_execute_calls_raise_if_statement_is_broken_for_failed_statement(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Prove that _raise_if_statement_is_broken is called for a FAILED statement."""
        # Mock the connection's _get_statement to return a FAILED statement.
        failed_statement_dict = statement_response_factory(phase="FAILED", status_detail="Boom!")
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            failed_statement_dict
        )

        # Mock _raise_if_statement_is_broken to raise OperationalError (its expected behavior)
        raise_if_broken_mock = mocker.patch.object(
            mock_connection_cursor,
            "_raise_if_statement_is_broken",
            side_effect=OperationalError("Statement failed"),
        )

        with pytest.raises(OperationalError):
            mock_connection_cursor.execute("SELECT 1 AS col")

        # Verify that _raise_if_statement_is_broken was called, after the cursor had refreshed
        # _statement to the FAILED state it inspects.
        raise_if_broken_mock.assert_called_once()
        (ctx,) = raise_if_broken_mock.call_args.args
        assert ctx.remaining_secs() is not None  # the readiness wait's deadline, forwarded
        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase.name == "FAILED"

    def test_execute_names_a_failed_statements_cause_from_its_exceptions(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
    ):
        """A run-time failure's status detail only paraphrases it; the FAILED error also carries
        the latest /exceptions message, as the result readers' does (#357)."""
        connection = mock_connection_cursor._connection
        connection._get_statement.return_value = statement_response_factory(  # type: ignore
            phase="FAILED", status_detail="a value could not be converted to a numeric"
        )
        connection._statements.latest_exception_message.return_value = (  # type: ignore
            "Failed to parse number: Invalid character found."
        )

        with pytest.raises(OperationalError) as exc_info:
            mock_connection_cursor.execute("SELECT 1 AS col")

        message = str(exc_info.value)
        assert "failed: a value could not be converted to a numeric" in message
        assert message.endswith("Cause: Failed to parse number: Invalid character found.")
        # The lookup is bounded by the readiness wait's deadline, not unbounded (BACKGROUND), so
        # decorating the error can't run past execute(timeout=...).
        lookup = connection._statements.latest_exception_message  # type: ignore
        assert lookup.call_args.kwargs["ctx"].remaining_secs() is not None  # type: ignore

    def test_execute_calls_raise_if_statement_is_broken_for_degraded_statement(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Prove that _raise_if_statement_is_broken is called for a DEGRADED statement."""
        # Mock the connection's _get_statement to return a DEGRADED statement.
        degraded_statement_dict = statement_response_factory(
            phase="DEGRADED", status_detail="Statement is ill"
        )
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            degraded_statement_dict
        )

        # Mock _raise_if_statement_is_broken to raise OperationalError (its expected behavior)
        raise_if_broken_mock = mocker.patch.object(
            mock_connection_cursor,
            "_raise_if_statement_is_broken",
            side_effect=OperationalError("Statement degraded"),
        )

        with pytest.raises(OperationalError):
            mock_connection_cursor.execute("SELECT 1 AS col")

        # Verify that _raise_if_statement_is_broken was called, after the cursor had refreshed
        # _statement to the DEGRADED state it inspects.
        raise_if_broken_mock.assert_called_once()
        (ctx,) = raise_if_broken_mock.call_args.args
        assert ctx.remaining_secs() is not None  # the readiness wait's deadline, forwarded
        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase.name == "DEGRADED"

    def test_execute_calls_raise_if_statement_is_broken_for_pool_exhausted(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Prove that _raise_if_statement_is_broken is called for pool-exhausted statements."""
        # Mock the connection's _get_statement to return a pool-exhausted statement.
        pool_exhausted_dict = statement_response_factory(
            phase="PENDING", scaling_state="POOL_EXHAUSTED"
        )
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            pool_exhausted_dict
        )

        # Mock _raise_if_statement_is_broken to raise ComputePoolExhaustedError (its
        # expected behavior)
        raise_if_broken_mock = mocker.patch.object(
            mock_connection_cursor,
            "_raise_if_statement_is_broken",
            side_effect=ComputePoolExhaustedError(
                "Pool exhausted",
                statement_name="test-statement",
                statement_deleted=True,
            ),
        )

        with pytest.raises(ComputePoolExhaustedError):
            mock_connection_cursor.execute("SELECT 1 AS col")

        # Verify that _raise_if_statement_is_broken was called, after the cursor had refreshed
        # _statement to the pool-exhausted state it inspects.
        raise_if_broken_mock.assert_called_once()
        (ctx,) = raise_if_broken_mock.call_args.args
        assert ctx.remaining_secs() is not None  # the readiness wait's deadline, forwarded
        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase.name == "PENDING"
        assert mock_connection_cursor._statement.is_pool_exhausted

    def test_execute_returns_a_pending_query_and_hands_its_reader_the_deadline(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """A query is ready once its status carries traits, while still PENDING (#357): execute()
        returns after one poll, and the reader it installs carries execute()'s deadline to bound
        how long the statement may stay PENDING."""
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            statement_response_factory(phase="PENDING")
        )
        mocker.patch("time.sleep", return_value=None)

        mock_connection_cursor.execute("SELECT 1 AS col", timeout=60)

        assert mock_connection_cursor._connection._get_statement.call_count == 1  # type: ignore
        assert mock_connection_cursor.statement.phase is Phase.PENDING
        reader = mock_connection_cursor._result_reader
        assert reader is not None
        remaining = reader._pending_ctx.remaining_secs()
        assert remaining is not None and 0 < remaining <= 60

    def test_execute_statement_times_out(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Prove that if a statement does not become ready in time, we raise."""
        # Mock the connection's _get_statement to always return a PENDING statement without
        # traits, which is never ready (a query with traits is ready while PENDING).
        pending_statement = statement_response_factory(phase="PENDING")
        pending_statement["status"]["traits"] = None

        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            pending_statement
        )

        # Mock out time.sleep to avoid actually waiting.
        sleep_mock = mocker.patch("time.sleep", return_value=None)

        # But must also mock out time.monotonic to simulate passage of time, say
        # each call to time.monotonic() returns +1 second
        start_time = 1000000.0
        time_mock = mocker.patch(
            "time.monotonic", side_effect=lambda: start_time + time_mock.call_count
        )

        with pytest.raises(
            OperationalError,
            match="Statement submission timed out",
        ):
            mock_connection_cursor.execute("SELECT 1 AS col")

        assert sleep_mock.called, "Expected time.sleep to have been called during wait loop."

    def test_first_poll_elapsed_counts_against_timeout(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """The timeout budget covers the initial poll, not just the paced retries: the monotonic
        origin captured *before* the first poll is handed to sleep_with_backoff via started_at, so
        a slow first poll cannot push total wall time past the requested timeout."""
        pending_statement = statement_response_factory(phase="PENDING", null_schema=True)

        # A clock that only advances when the first poll runs, so we can prove started_at was
        # captured before that poll consumed any time.
        clock = {"now": 0.0}
        mocker.patch("time.monotonic", side_effect=lambda: clock["now"])

        def slow_first_poll(*_args, **_kwargs):
            clock["now"] += 5.0
            return pending_statement

        mock_connection_cursor._connection._get_statement.side_effect = slow_first_poll  # type: ignore

        # Stub the pacer so the loop body never runs; we only assert how it was invoked.
        backoff = mocker.patch("confluent_sql.polling.sleep_with_backoff", return_value=iter([]))

        with pytest.raises(OperationalError, match="Statement submission timed out"):
            mock_connection_cursor.execute("SELECT 1 AS col", timeout=30)

        backoff.assert_called_once_with(30, started_at=0.0)

    def test_timed_out_poll_is_retried_not_fatal(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """A single slow status GET (RequestTimeoutError, e.g. a cold compute pool) neither kills
        execute() nor counts as readiness: the wait loop keeps polling (#236). Covers both the
        immediate first poll and a later paced one."""
        pending = statement_response_factory(phase="PENDING", null_schema=True)
        running = statement_response_factory(
            sql_statement="SELECT * FROM source_table",
            sql_kind="SELECT",
            phase="RUNNING",
            is_bounded=True,
            is_append_only=True,
        )
        mock_connection_cursor._execution_mode = ExecutionMode.STREAMING_QUERY
        mock_connection_cursor._connection._execute_statement.return_value = pending  # type: ignore
        mock_connection_cursor._connection._get_statement.side_effect = [  # type: ignore
            RequestTimeoutError("error sending request: ReadTimeout: slow"),
            pending,
            RequestTimeoutError("error sending request: ReadTimeout: slow"),
            running,
        ]
        mocker.patch("confluent_sql.polling.sleep_with_backoff", return_value=iter([None] * 3))

        mock_connection_cursor.execute("SELECT * FROM source_table")

        assert mock_connection_cursor._connection._get_statement.call_count == 4  # type: ignore
        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase is Phase.RUNNING

    def test_poll_timeouts_until_deadline_still_report_submission_timeout(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """If every poll times out until the budget is spent, the caller gets the ordinary
        'Statement submission timed out' error rather than a leaked RequestTimeoutError."""
        pending = statement_response_factory(phase="PENDING", null_schema=True)
        mock_connection_cursor._connection._execute_statement.return_value = pending  # type: ignore
        slow = RequestTimeoutError("error sending request: ReadTimeout: slow")
        mock_connection_cursor._connection._get_statement.side_effect = slow  # type: ignore
        mocker.patch("confluent_sql.polling.sleep_with_backoff", return_value=iter([None, None]))

        with pytest.raises(OperationalError, match="Statement submission timed out") as exc_info:
            mock_connection_cursor.execute("SELECT 1 AS col")

        assert not isinstance(exc_info.value, RequestTimeoutError)
        # ... but the last timeout is chained so a persistently dead server stays diagnosable.
        assert exc_info.value.__cause__ is slow

    def test_becomes_ready_after_pending_without_traits_then_running_with_traits(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """End-to-end lifecycle for #194: a statement is submitted PENDING with no traits (the
        documented shape of Confluent Cloud's initial response), stays PENDING with no traits for
        two more polls, then transitions to RUNNING with traits -- at which point execute() must
        return instead of raising or timing out."""
        pending_no_traits = statement_response_factory(phase="PENDING")
        pending_no_traits["status"]["traits"] = None

        running_with_traits = statement_response_factory(
            sql_statement="SELECT * FROM source_table",
            sql_kind="SELECT",
            phase="RUNNING",
            is_bounded=True,
            is_append_only=True,
        )

        mock_connection_cursor._execution_mode = ExecutionMode.STREAMING_QUERY

        # The initial submission (POST) response.
        mock_connection_cursor._connection._execute_statement.return_value = (  # type: ignore
            pending_no_traits
        )
        # Subsequent polls (GET): two more PENDING-without-traits observations, then RUNNING
        # with traits on the third.
        mock_connection_cursor._connection._get_statement.side_effect = (  # type: ignore
            [pending_no_traits, pending_no_traits, running_with_traits]
        )

        mocker.patch("time.sleep", return_value=None)
        start_time = 1000000.0
        time_mock = mocker.patch(
            "time.monotonic", side_effect=lambda: start_time + time_mock.call_count
        )

        mock_connection_cursor.execute("SELECT * FROM source_table")

        assert mock_connection_cursor._connection._get_statement.call_count == 3  # type: ignore
        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase is Phase.RUNNING
        assert mock_connection_cursor._statement.traits is not None
        assert mock_connection_cursor._statement.can_fetch_results(ExecutionMode.STREAMING_QUERY)

    @pytest.mark.parametrize(
        "streaming_mode",
        [ExecutionMode.STREAMING_QUERY, ExecutionMode.STREAMING_DDL],
        ids=["streaming_query", "streaming_ddl"],
    )
    def test_streaming_ddl_workaround_for_bounded_running_bug(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
        streaming_mode: ExecutionMode,
    ):
        """Test the workaround for the Jan 2026 bug where streaming statements
        like CTAS are erroneously marked as bounded while in RUNNING state.

        This tests the specific workaround in _wait_for_statement_ready() lines 624-629
        that checks if execution_mode.is_streaming and statement.is_running to treat
        the statement as ready even though it's marked as bounded.

        Tests both STREAMING_QUERY and STREAMING_DDL modes since the workaround
        applies to any streaming mode (checks execution_mode.is_streaming).

        See: https://confluent.slack.com/archives/C044A8FNSJ0/p1768575045244419
        """
        # Choose appropriate SQL based on the mode
        if streaming_mode == ExecutionMode.STREAMING_DDL:
            sql_statement = "CREATE TABLE new_table AS SELECT * FROM source_table"
            sql_kind = "CREATE_TABLE_AS"
            null_schema = True  # CTAS produces no result schema, same as pure DDL
        else:  # STREAMING_QUERY
            sql_statement = "SELECT * FROM source_table"
            sql_kind = "SELECT"
            null_schema = False

        # Create a statement that is:
        # - Erroneously marked as bounded (the bug)
        # - In RUNNING phase
        statement_response = statement_response_factory(
            sql_statement=sql_statement,
            sql_kind=sql_kind,
            is_bounded=True,  # This is the bug - streaming statement marked as bounded
            phase="RUNNING",  # Statement is running
            is_append_only=True,
            null_schema=null_schema,
        )

        # Set execution mode to the streaming mode being tested
        mock_connection_cursor._execution_mode = streaming_mode

        # Mock the connection's _get_statement to return the buggy statement
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            statement_response
        )

        # Mock time functions to avoid actual waiting
        mocker.patch("time.sleep", return_value=None)
        mocker.patch("time.monotonic", return_value=1000000.0)

        # Execute should succeed due to the workaround, not raise a timeout
        # The workaround treats it as ready because:
        # - execution_mode.is_streaming is True (for both STREAMING_QUERY and STREAMING_DDL)
        # - statement.is_running is True (phase="RUNNING")
        try:
            mock_connection_cursor.execute(sql_statement, timeout=5)
        except OperationalError as e:
            pytest.fail(
                f"Execute raised OperationalError despite workaround: {e}. "
                f"The workaround should treat {streaming_mode.name} in RUNNING state as ready."
            )

        # Verify the statement was set
        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase.name == "RUNNING"
        assert mock_connection_cursor._statement.is_bounded  # Verify the bug condition

    def test_readiness_polls_carry_the_waits_ctx(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Each poll's request is handed a `ctx` bounded by the execute() timeout, so a slow
        request cannot run past the wait's deadline."""
        mock_connection_cursor._execution_mode = ExecutionMode.STREAMING_QUERY
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            statement_response_factory(
                sql_statement="SELECT * FROM source_table",
                sql_kind="SELECT",
                is_bounded=True,
                phase="RUNNING",
                is_append_only=True,
            )
        )
        mocker.patch("time.sleep", return_value=None)

        mock_connection_cursor.execute("SELECT * FROM source_table", timeout=5)

        poll = mock_connection_cursor._connection._get_statement.call_args  # type: ignore
        assert 0 < poll.kwargs["ctx"].remaining_secs() <= 5

    def test_snapshot_mode_bounded_append_only_becomes_ready_at_running(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Bounded+append-only readiness is kind/trait-based, not mode-based (#205) -- a
        snapshot-mode query reaches this same RUNNING-is-ready path as its streaming
        counterpart, rather than blocking until a terminal phase.
        """
        bounded_running_statement = statement_response_factory(
            sql_statement="SELECT * FROM table",
            sql_kind="SELECT",
            is_bounded=True,
            phase="RUNNING",
            is_append_only=True,
        )

        # Set execution mode to SNAPSHOT (non-streaming)
        mock_connection_cursor._execution_mode = ExecutionMode.SNAPSHOT

        # Mock the connection to always return the bounded+RUNNING statement
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            bounded_running_statement
        )

        mocker.patch("time.sleep", return_value=None)
        mocker.patch("time.monotonic", return_value=1000000.0)

        try:
            mock_connection_cursor.execute("SELECT * FROM table", timeout=5)
        except OperationalError as e:
            pytest.fail(
                f"Execute raised OperationalError: {e}. Snapshot mode bounded+append-only "
                "queries should be ready at RUNNING, same as streaming mode."
            )

        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase.name == "RUNNING"

    def test_snapshot_ddl_ctas_waits_for_terminal_through_running(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """A snapshot-mode CTAS is a genuinely bounded, one-shot population job (unlike
        streaming CTAS, which runs forever) -- it must keep waiting through RUNNING rather
        than being reported ready early, per execute_snapshot_ddl's blocking-until-populated
        contract (#205).
        """
        ctas_running_statement = statement_response_factory(
            sql_statement="CREATE TABLE new_table AS SELECT * FROM source_table",
            sql_kind="CREATE_TABLE_AS",
            is_bounded=True,
            phase="RUNNING",
            is_append_only=True,
            null_schema=True,  # CTAS produces no result schema
        )

        mock_connection_cursor._execution_mode = ExecutionMode.SNAPSHOT_DDL

        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            ctas_running_statement
        )

        mocker.patch("time.sleep", return_value=None)
        start_time = 1000000.0
        time_mock = mocker.patch(
            "time.monotonic", side_effect=lambda: start_time + time_mock.call_count * 10
        )

        with pytest.raises(
            OperationalError,
            match="Statement submission timed out",
        ):
            mock_connection_cursor.execute(
                "CREATE TABLE new_table AS SELECT * FROM source_table", timeout=5
            )

    def test_streaming_pure_ddl_waits_for_terminal_through_running(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Test that streaming mode CREATE TABLE waits for terminal phase, not just RUNNING.

        This tests the core behavior fix: pure DDL statements in streaming mode should
        not return when RUNNING, but should wait until the statement reaches a terminal
        phase (COMPLETED, STOPPED, FAILED, or DELETED).
        """
        # Set execution mode to STREAMING_DDL
        mock_connection_cursor._execution_mode = ExecutionMode.STREAMING_DDL

        # Simulate statement progressing: RUNNING -> RUNNING -> COMPLETED
        call_count = [0]

        def get_statement_side_effect(statement_name, ctx=None):  # noqa: ARG001
            call_count[0] += 1
            if call_count[0] <= 2:
                # First two calls: return RUNNING phase
                return statement_response_factory(
                    sql_statement="CREATE TABLE new_table (id INT)",
                    sql_kind="CREATE_TABLE",
                    phase="RUNNING",
                    is_append_only=True,
                )
            else:
                # Third call and beyond: return COMPLETED phase
                return statement_response_factory(
                    sql_statement="CREATE TABLE new_table (id INT)",
                    sql_kind="CREATE_TABLE",
                    phase="COMPLETED",
                    is_append_only=True,
                )

        mock_connection_cursor._connection._get_statement.side_effect = (  # type: ignore
            get_statement_side_effect
        )

        # Mock time functions to avoid actual waiting
        mocker.patch("time.sleep", return_value=None)
        mocker.patch("time.monotonic", return_value=1000000.0)

        # Execute should succeed, waiting through RUNNING until COMPLETED
        mock_connection_cursor.execute("CREATE TABLE new_table (id INT)")

        # Verify the statement is now in COMPLETED phase
        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase.name == "COMPLETED"

        # Verify we polled the statement at least 3 times (2 RUNNING + 1 COMPLETED)
        assert call_count[0] >= 3

    def test_streaming_query_does_not_wait_for_terminal(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Test that streaming queries return immediately when RUNNING, not waiting for terminal.

        This contrasts with streaming DDL: a SELECT statement should return when RUNNING,
        while a CREATE TABLE should wait for terminal phase.
        """
        # Set execution mode to STREAMING_QUERY
        mock_connection_cursor._execution_mode = ExecutionMode.STREAMING_QUERY

        call_count = [0]

        def get_statement_side_effect(statement_name, ctx=None):  # noqa: ARG001
            call_count[0] += 1
            # Always return RUNNING - should return on first call for non-DDL statements
            return statement_response_factory(
                sql_statement="SELECT * FROM table",
                sql_kind="SELECT",
                phase="RUNNING",
                is_append_only=True,
                is_bounded=False,
            )

        mock_connection_cursor._connection._get_statement.side_effect = (  # type: ignore
            get_statement_side_effect
        )

        # Mock time functions
        mocker.patch("time.sleep", return_value=None)
        mocker.patch("time.monotonic", return_value=1000000.0)

        # Execute should succeed immediately (returns on RUNNING for non-DDL)
        mock_connection_cursor.execute("SELECT * FROM table")

        # Verify the statement is in RUNNING phase
        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase.name == "RUNNING"

        # Verify we only polled once (should not keep waiting once RUNNING)
        assert call_count[0] == 1

    def test_streaming_pure_ddl_returns_on_failed_terminal(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Test that streaming DDL returns immediately on FAILED (terminal) phase.

        Pure DDL statements should return as soon as they reach any terminal phase,
        including FAILED.
        """
        # Set execution mode to STREAMING_DDL
        mock_connection_cursor._execution_mode = ExecutionMode.STREAMING_DDL

        call_count = [0]

        def get_statement_side_effect(statement_name, ctx=None):  # noqa: ARG001
            call_count[0] += 1
            # Always return FAILED
            return statement_response_factory(
                sql_statement="CREATE TABLE new_table (id INT)",
                sql_kind="CREATE_TABLE",
                phase="FAILED",
                status_detail="Table already exists",
            )

        mock_connection_cursor._connection._get_statement.side_effect = (  # type: ignore
            get_statement_side_effect
        )

        # Mock time functions
        mocker.patch("time.sleep", return_value=None)
        mocker.patch("time.monotonic", return_value=1000000.0)

        # Execute should call _raise_if_statement_is_broken due to FAILED phase
        with pytest.raises(OperationalError, match="Statement .* failed"):
            mock_connection_cursor.execute("CREATE TABLE new_table (id INT)")

        # Verify we only polled once (should return on first FAILED check)
        assert call_count[0] == 1

    @pytest.mark.parametrize(
        ("execution_mode", "sql_kind", "null_schema", "phases"),
        [
            # A query is ready while PENDING or RUNNING, so its stop is seen while STOPPING.
            (ExecutionMode.SNAPSHOT, "SELECT", False, ["STOPPING", "STOPPED"]),
            # A snapshot CTAS runs, then the server stops it on its own.
            (ExecutionMode.SNAPSHOT_DDL, "CREATE_TABLE_AS", True, ["RUNNING", "STOPPED"]),
            (ExecutionMode.STREAMING_QUERY, "SELECT", False, ["STOPPING", "STOPPED"]),
            (ExecutionMode.STREAMING_DDL, "CREATE_TABLE_AS", True, ["STOPPING", "STOPPED"]),
        ],
    )
    def test_execute_raises_statement_stopped_error_when_statement_stops_while_waiting(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
        execution_mode: ExecutionMode,
        sql_kind: str,
        null_schema: bool,
        phases: list[str],
    ):
        """A statement that reaches STOPPED while execute() waits for it raises
        StatementStoppedError, in every execution mode, instead of being returned as ready."""
        mock_connection_cursor._execution_mode = execution_mode
        mock_connection_cursor._connection._get_statement.side_effect = [  # type: ignore
            statement_response_factory(
                sql_kind=sql_kind,
                phase=phase,
                status_detail="This statement was stopped manually.",
                null_schema=null_schema,
            )
            for phase in phases
        ]

        mocker.patch("time.sleep", return_value=None)
        mocker.patch("time.monotonic", return_value=1000000.0)

        with pytest.raises(
            StatementStoppedError,
            match=r"stopped before it was ready: This statement was stopped manually\.$",
        ):
            mock_connection_cursor.execute("SELECT 1")

        # Kept polling through the earlier phase, then raised on STOPPED.
        get_statement = mock_connection_cursor._connection._get_statement
        assert get_statement.call_count == len(phases)  # type: ignore

    def test_streaming_non_ddl_normal_bounded_returns_on_running(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        mocker,
    ):
        """Test that streaming queries return on RUNNING regardless of boundedness.

        This validates the normal (non-workaround) case where a streaming SELECT
        statement with normal is_bounded=False returns immediately when RUNNING.
        """
        # Set execution mode to STREAMING_QUERY
        mock_connection_cursor._execution_mode = ExecutionMode.STREAMING_QUERY

        call_count = [0]

        def get_statement_side_effect(statement_name, ctx=None):  # noqa: ARG001
            call_count[0] += 1
            # Always return RUNNING with is_bounded=False (normal case)
            return statement_response_factory(
                sql_statement="SELECT COUNT(*) FROM users",
                sql_kind="SELECT",
                phase="RUNNING",
                is_append_only=False,  # Non-append-only aggregation query
                is_bounded=False,  # Normal: streaming query is not bounded
            )

        mock_connection_cursor._connection._get_statement.side_effect = (  # type: ignore
            get_statement_side_effect
        )

        # Mock time functions
        mocker.patch("time.sleep", return_value=None)
        mocker.patch("time.monotonic", return_value=1000000.0)

        # Execute should succeed and return immediately
        mock_connection_cursor.execute("SELECT COUNT(*) FROM users")

        # Verify the statement is in RUNNING phase
        assert mock_connection_cursor._statement is not None
        assert mock_connection_cursor._statement.phase.name == "RUNNING"
        assert mock_connection_cursor._statement.is_bounded is False

        # Verify we only polled once (should return immediately on RUNNING)
        assert call_count[0] == 1


class TestCursorInterpolatingParameters:
    @pytest.mark.parametrize(
        "parameters_iterable_type",
        [list, tuple],
    )
    def test_success(self, mock_connection_cursor: Cursor, parameters_iterable_type):
        """Test that parameters are properly interpolated into the statement template."""
        statement_template = "SELECT * FROM users WHERE id = %s AND active = %s and name = %s"

        # pass as list or tuple ...
        parameters = parameters_iterable_type([123, True, "O'Reilly"])

        interpolated_statement = mock_connection_cursor._interpolate_parameters(
            statement_template, parameters
        )

        expected_statement = (
            "SELECT * FROM users WHERE id = 123 AND active = TRUE and name = 'O''Reilly'"
        )
        assert interpolated_statement == expected_statement

    def test_too_few_param_count_error(self, mock_connection_cursor: Cursor):
        """Test that too few params passed for query template InterfaceError."""
        statement_template = "SELECT * FROM users WHERE id = %s AND active = %s"
        parameters = (123,)  # Missing second parameter

        with pytest.raises(
            ProgrammingError,
            match="Error interpolating parameters into statement: .*",
        ):
            mock_connection_cursor.execute(statement_template, parameters)

    def test_unsupported_type_error(self, mock_connection_cursor: Cursor):
        """Test that unsupported parameter type raises InterfaceError."""
        statement_template = "SELECT * FROM users WHERE id = %s"

        class UnsupportedType:
            pass

        parameters = (
            UnsupportedType(),
        )  # Random user types definitely not supported at this time.

        with pytest.raises(
            InterfaceError,
            match="Conversion for parameter of type <class .*> is not implemented.",
        ):
            mock_connection_cursor.execute(statement_template, parameters)  # type: ignore

    def test_params_cannot_be_bare_string(self, mock_connection_cursor: Cursor):
        """Test that passing a bare string as parameters raises InterfaceError."""
        statement_template = "SELECT * FROM users WHERE id = %s"
        # Incorrectly passing a bare string. Is itself an iterable, but not a list or tuple
        # of parameters.
        parameters = "not-a-tuple-or-list"

        with pytest.raises(
            TypeError,
            match="Parameters must be a tuple or list, got <class 'str'>",
        ):
            mock_connection_cursor.execute(statement_template, parameters)  # type: ignore


class TestFetchMany:
    """Unit tests over cursor.fetchmany()."""

    def test_fetchmany_on_closed_cursor_raises(self, mock_connection_cursor: Cursor):
        """Test that calling fetchmany on a closed cursor raises."""
        mock_connection_cursor.close()
        with pytest.raises(InterfaceError, match="Cursor is closed"):
            mock_connection_cursor.fetchmany(size=10)

    def test_fetchmany_on_ddl_mode_raises(self, mock_connection_cursor: Cursor):
        """Test that calling fetchmany when execution mode is DDL raises."""
        mock_connection_cursor._execution_mode = ExecutionMode.SNAPSHOT_DDL
        with pytest.raises(
            InterfaceError,
            match="DDL statements do not produce result sets",
        ):
            mock_connection_cursor.fetchmany(size=10)

    def test_defaults_to_arraysize(self, mock_connection_cursor: Cursor, mocker):
        """Test that fetchmany with no size uses the cursor's arraysize."""
        expected_arraysize = 5
        mock_connection_cursor.arraysize = expected_arraysize

        result_reader_mock = mocker.Mock()
        result_reader_mock.fetchmany.return_value = []
        mocker.patch.object(
            mock_connection_cursor,
            "_get_result_reader",
            return_value=result_reader_mock,
        )

        mock_connection_cursor.fetchmany()
        result_reader_mock.fetchmany.assert_called_once_with(expected_arraysize)  # type: ignore

    def test_fetchmany_returns_buffered_rows_even_if_fewer_than_requested(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Test that fetchmany returns only buffered rows without fetching new pages.

        When the cursor's result reader has 3 rows cached and fetchmany(5)
        is called, only the 3 cached rows should be returned without triggering
        a new page fetch.
        """
        # Create mock result reader with 3 cached rows
        result_reader_mock = mocker.Mock()

        # The reader will return 3 rows when fetchmany(5) is called
        cached_rows = [("row1",), ("row2",), ("row3",)]
        result_reader_mock.fetchmany.return_value = cached_rows

        # Mock the _get_result_reader to return our mock reader
        mocker.patch.object(
            mock_connection_cursor,
            "_get_result_reader",
            return_value=result_reader_mock,
        )

        # Request 5 rows but only 3 are cached
        result = mock_connection_cursor.fetchmany(size=5)

        # Verify that fetchmany was called with size=5 on the reader
        result_reader_mock.fetchmany.assert_called_once_with(5)

        # Verify that only 3 rows were returned (the cached ones)
        assert result == cached_rows, (
            f"Expected only the 3 cached rows to be returned, got {result}"
        )
        assert len(result) == 3, f"Expected exactly 3 rows (what was cached), got {len(result)}"


class TestCursorFetching:
    """Unit tests over cursor fetching methods."""

    def test_handles_insert_changelog_rows(
        self,
        mock_connection_factory: MockConnectionFactory,
        statement_response_factory: StatementResponseFactory,
        result_row_maker: ResultRowFactory,
    ):
        """Test that a cursor can handle changelog rows with INSERT or missing ops."""

        # Statement columns needs to match the result rows being returned.
        statement_response = statement_response_factory(
            sql_statement="SELECT 'Joe' as name, TRUE AS value",
            schema_columns=[
                {
                    "name": "name",
                    "type": {
                        "type": "STRING",
                        "nullable": False,
                    },
                },
                {
                    "name": "value",
                    "type": {
                        "type": "BOOLEAN",
                        "nullable": False,
                    },
                },
            ],
        )

        # As if statement results included only INSERT changelog rows and no next page.
        statement_results_return_value = (
            [
                result_row_maker(["Joe", "TRUE"], Op.INSERT),
                result_row_maker(["Joe", "FALSE"], None),  # implied insert.
            ],
            None,
        )

        mock_connection = mock_connection_factory(
            statement_response, statement_results_return_value
        )

        cursor = mock_connection.cursor()
        cursor.execute("SELECT true as value")

        row1 = cursor.fetchone()
        assert row1 == ("Joe", True)

        row2 = cursor.fetchone()
        assert row2 == (
            "Joe",
            False,
        )

        row3 = cursor.fetchone()
        assert row3 is None  # No more rows

    def test_fetchall_append_only_mode_works(
        self,
        mock_connection_factory: MockConnectionFactory,
        statement_response_factory: StatementResponseFactory,
        result_row_maker: ResultRowFactory,
    ):
        """Test that fetchall() collects all rows properly in append-only mode and tracks metrics"""

        # Statement columns needs to match the result rows being returned.
        statement_response = statement_response_factory(
            sql_statement="SELECT 'Joe' as name, TRUE AS value",
            schema_columns=[
                {
                    "name": "name",
                    "type": {
                        "type": "STRING",
                        "nullable": False,
                    },
                },
                {
                    "name": "value",
                    "type": {
                        "type": "BOOLEAN",
                        "nullable": False,
                    },
                },
            ],
        )

        # As if statement results included only INSERT changelog rows and no next page.
        statement_results_return_value = (
            [
                result_row_maker(["Joe", "TRUE"], Op.INSERT),
                result_row_maker(["Jane", "FALSE"], Op.INSERT),
            ],
            None,
        )

        mock_connection = mock_connection_factory(
            statement_response, statement_results_return_value
        )

        cursor = mock_connection.cursor()
        cursor.execute("SELECT name, value")

        # Verify metrics before fetching
        metrics_before = cursor.metrics
        assert isinstance(metrics_before, FetchMetrics)
        assert metrics_before.total_page_fetches == 0
        assert metrics_before.total_changelog_rows_fetched == 0

        all_rows = cursor.fetchall()
        assert all_rows == [("Joe", True), ("Jane", False)]

        # Verify metrics after fetching
        metrics_after = cursor.metrics
        assert metrics_after.total_page_fetches == 1, "Should have fetched one page"
        assert metrics_after.total_changelog_rows_fetched == 2, "Should have fetched 2 rows"
        assert metrics_after.empty_page_fetches == 0, "Should not have empty page fetches"
        assert metrics_after.avg_rows_per_page == pytest.approx(2.0), (
            "Average should be 2 rows per page"
        )

    def test_fetchall_unbounded_non_append_only_raises(
        self,
        mock_connection_factory: MockConnectionFactory,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that fetchall() raises if the statement is not bounded, because
        that's a nonsensical combination."""
        # Mock the connection's _get_statement to return a non-append-only statement.
        unbounded_non_append_only_statement_dict = statement_response_factory(
            is_append_only=False, is_bounded=False
        )
        mock_connection = mock_connection_factory(
            unbounded_non_append_only_statement_dict, None
        )  # No need to mock results for this test since should raise before fetching.

        cursor = mock_connection.cursor()
        cursor.execute("SELECT name, value")

        with pytest.raises(
            NotSupportedError,
            match=re.escape("Cannot call fetchall() on an unbounded streaming statement"),
        ):
            cursor.fetchall()

    @pytest.mark.parametrize("op", [Op.UPDATE_BEFORE, Op.UPDATE_AFTER, Op.DELETE])
    def test_raises_if_append_only_statement_produces_non_insert_changelog_rows(
        self,
        mock_connection_factory: MockConnectionFactory,
        result_row_maker: ResultRowFactory,
        statement_response_factory: StatementResponseFactory,
        op: Op,
    ):
        """Test that an error is raised on fetch*() if a statement
        produces non-insert changelog rows."""

        # By default, statement_response_factory() will return an append-only
        # statement response, which is what we want for this test. The associated
        # AppendOnlyResultReader will raise if it receives non-INSERT ops.

        # Statement columns needs to match the result rows being returned.
        statement_response = statement_response_factory(
            sql_statement="SELECT 'Joe' as name, TRUE AS value",
            schema_columns=[
                {
                    "name": "name",
                    "type": {
                        "type": "STRING",
                        "nullable": False,
                    },
                },
                {
                    "name": "value",
                    "type": {
                        "type": "BOOLEAN",
                        "nullable": False,
                    },
                },
            ],
        )

        # As if statement results included a non-insert changelog row + no next page.
        get_statement_results_return_value = (
            [
                result_row_maker(["Joe", "TRUE"], op),
            ],
            None,
        )

        mock_connection = mock_connection_factory(
            statement_response, get_statement_results_return_value
        )

        cursor = mock_connection.cursor()
        cursor.execute("SELECT true as value")

        with pytest.raises(
            NotSupportedError,
            match="Non-INSERT op was received by AppendOnlyResultReader",
        ):
            cursor.fetchone()

    @pytest.mark.parametrize("ddl_mode", [ExecutionMode.SNAPSHOT_DDL, ExecutionMode.STREAMING_DDL])
    def test_fetch_raises_if_ddl_mode(
        self,
        mock_connection_cursor: Cursor,
        ddl_mode: ExecutionMode,
    ):
        """Test that fetch*() raises if the execution mode is DDL."""
        mock_connection_cursor._execution_mode = ddl_mode

        expected_match = (
            f"Cannot fetch results in {ddl_mode}.*DDL statements do not produce result sets."
        )

        with pytest.raises(
            InterfaceError,
            match=expected_match,
        ):
            mock_connection_cursor.fetchone()

        with pytest.raises(
            InterfaceError,
            match=expected_match,
        ):
            mock_connection_cursor.fetchmany(size=10)

        with pytest.raises(
            InterfaceError,
            match=expected_match,
        ):
            mock_connection_cursor.fetchall()

    def test_raw_changelog_fetch(
        self,
        mock_connection_factory: MockConnectionFactory,
        result_row_maker: ResultRowFactory,
        statement_response_factory: StatementResponseFactory,
    ):
        """Prove that a cursor using ChangelogEventReader can handle non-insert changelog rows,
        returning them as ChangeloggedRow containing the op + row tuple."""

        # Statement columns needs to match the result rows being returned.
        statement_response = statement_response_factory(
            sql_statement="SELECT 'Joe' as name, TRUE AS value",
            is_append_only=False,
            schema_columns=[
                {
                    "name": "name",
                    "type": {
                        "type": "STRING",
                        "nullable": False,
                    },
                },
                {
                    "name": "count",
                    "type": {
                        "type": "INTEGER",
                        "nullable": False,
                    },
                },
            ],
        )

        # As if statement results included some non-insert changelog rows + no next page.
        get_statement_results_return_value = (
            [
                result_row_maker(["Joe", "1"], Op.INSERT),
                result_row_maker(["Joe", "1"], Op.DELETE),
                result_row_maker(["Joe", "2"], Op.INSERT),
            ],
            None,
        )

        mock_connection = mock_connection_factory(
            statement_response, get_statement_results_return_value
        )

        cursor = mock_connection.cursor()
        cursor.execute("SELECT name, count(*) as count from mytab group by name")

        res1 = cursor.fetchone()
        assert isinstance(res1, ChangeloggedRow)
        assert res1.row == ("Joe", 1)
        assert res1.op == Op.INSERT

        rest = cursor.fetchmany(2)
        assert len(rest) == 2
        assert isinstance(rest[0], ChangeloggedRow)
        assert rest[0].row == ("Joe", 1)
        assert rest[0].op == Op.DELETE

        assert isinstance(rest[1], ChangeloggedRow)
        assert rest[1].row == ("Joe", 2)
        assert rest[1].op == Op.INSERT

    def test_raw_changelog_fetch_dict_cursor(
        self,
        mock_connection_factory: MockConnectionFactory,
        result_row_maker: ResultRowFactory,
        statement_response_factory: StatementResponseFactory,
    ):
        """Prove that a cursor using ChangelogEventReader can handle non-insert changelog rows,
        returning them as ChangeloggedRow containing the op + row-as-dict."""

        # Statement columns needs to match the result rows being returned.
        statement_response = statement_response_factory(
            sql_statement="SELECT 'Joe' as name, TRUE AS value",
            is_append_only=False,
            schema_columns=[
                {
                    "name": "name",
                    "type": {
                        "type": "STRING",
                        "nullable": False,
                    },
                },
                {
                    "name": "count",
                    "type": {
                        "type": "INTEGER",
                        "nullable": False,
                    },
                },
            ],
        )

        # As if statement results included some non-insert changelog rows + no next page.
        get_statement_results_return_value = (
            [
                result_row_maker(["Joe", "1"], Op.INSERT),
                result_row_maker(["Joe", "1"], Op.DELETE),
                result_row_maker(["Joe", "2"], Op.INSERT),
            ],
            None,
        )

        mock_connection = mock_connection_factory(
            statement_response, get_statement_results_return_value
        )

        cursor = mock_connection.cursor(as_dict=True)
        cursor.execute("SELECT name, count(*) as count from mytab group by name")

        res1 = cursor.fetchone()
        assert isinstance(res1, ChangeloggedRow)
        assert res1.row == {"name": "Joe", "count": 1}
        assert res1.op == Op.INSERT

        rest = cursor.fetchmany(2)
        assert len(rest) == 2
        assert isinstance(rest[0], ChangeloggedRow)
        assert rest[0].row == {"name": "Joe", "count": 1}
        assert rest[0].op == Op.DELETE

        assert isinstance(rest[1], ChangeloggedRow)
        assert rest[1].row == {"name": "Joe", "count": 2}
        assert rest[1].op == Op.INSERT


class TestClose:
    """Unit tests over cursor.close()."""

    def test_close_handles_statement_delete_error(self, mock_connection_cursor: Cursor, mocker):
        """Test that if deleting the statement on close raises, we log but do not raise."""

        # As if had some results fetched.
        mock_connection_cursor.rowcount = 100

        # Simulate that the prior statement was deletable.
        mock_connection_cursor._statement = mocker.Mock()
        mock_connection_cursor._statement.is_deleted = False  # type: ignore
        mock_connection_cursor._statement.phase.is_terminal = True  # type: ignore
        mock_connection_cursor._statement.is_deletable = True  # type: ignore

        # Make the deletion raise an error.
        delete: Mock = mock_connection_cursor._connection._statements.delete  # type: ignore[assignment]
        delete.side_effect = Exception("Delete failed")

        # Closing the cursor should not raise despite the deletion error.
        mock_connection_cursor.close()

        delete.assert_called_once()

        assert mock_connection_cursor.is_closed is True
        assert mock_connection_cursor.rowcount == -1

    # execute() returns a query while it is still PENDING or RUNNING (#357), so by close() the
    # cursor's copy of the statement is usually stale: close() looks again before deciding.

    def _closing(self, cursor_with_statement_factory, statement_factory, phase, *refreshed):
        """A cursor whose statement was last seen in `phase`, and whose status refresh answers
        with `refreshed`: a phase to report, or an exception to raise."""
        cursor = cursor_with_statement_factory(phase=phase)
        cursor._statement_name_is_generated = True
        statements = cursor._connection._statements  # type: ignore[attr-defined]
        statements.get.side_effect = [
            r if isinstance(r, Exception) else statement_factory(phase=r) for r in refreshed
        ]
        # As the real one does, deleting a `Statement` marks it deleted.
        statements.delete.side_effect = lambda statement, **_: statement.set_deleted()
        return cursor

    def test_close_deletes_a_statement_that_settled_since_execute(
        self, cursor_with_statement_factory, statement_factory
    ):
        """The refreshed copy only decides: the handle deleted (and marked so) is the one the
        cursor already had, which a caller may have saved from `cursor.statement`."""
        cursor = self._closing(
            cursor_with_statement_factory, statement_factory, "PENDING", "COMPLETED"
        )
        tracked = cursor.statement

        cursor.close()

        cursor._connection._statements.delete.assert_called_once()  # type: ignore[attr-defined]
        assert cursor._connection._statements.delete.call_args.args == (tracked,)  # type: ignore[attr-defined]
        assert cursor.statement is tracked
        assert tracked.is_deleted

    def test_close_never_waits_on_a_login_to_delete(
        self, cursor_with_statement_factory, statement_factory
    ):
        """Nor does the deletion that may follow the refresh open an OAuth sign-in."""
        cursor = self._closing(
            cursor_with_statement_factory, statement_factory, "PENDING", "COMPLETED"
        )

        cursor.close()

        ctx = cursor._connection._statements.delete.call_args.kwargs["ctx"]  # type: ignore[attr-defined]
        assert ctx.interactive_reauth is False

    def test_close_leaves_a_statement_that_is_still_running(
        self, cursor_with_statement_factory, statement_factory
    ):
        cursor = self._closing(
            cursor_with_statement_factory, statement_factory, "PENDING", "RUNNING"
        )

        cursor.close()

        cursor._connection._statements.delete.assert_not_called()  # type: ignore[attr-defined]
        assert cursor.is_closed

    def test_close_needs_no_refresh_for_a_statement_already_settled(
        self, cursor_with_statement_factory, statement_factory
    ):
        cursor = self._closing(cursor_with_statement_factory, statement_factory, "COMPLETED")

        cursor.close()

        cursor._connection._statements.get.assert_not_called()  # type: ignore[attr-defined]
        cursor._connection._statements.delete.assert_called_once()  # type: ignore[attr-defined]

    def test_close_bounds_its_refresh_and_never_waits_on_a_login(
        self, cursor_with_statement_factory, statement_factory
    ):
        """close() mustn't hang on a slow server through the GET's retries, nor on an OAuth
        sign-in in a browser."""
        cursor = self._closing(
            cursor_with_statement_factory, statement_factory, "RUNNING", "RUNNING"
        )

        cursor.close()

        ctx = cursor._connection._statements.get.call_args.kwargs["ctx"]  # type: ignore[attr-defined]
        remaining = ctx.remaining_secs()
        assert remaining is not None
        assert remaining <= cursor._connection.timeouts.httpx_request_timeout_secs
        # Nor block on an OAuth browser login: an expired session fails the refresh instead.
        assert ctx.interactive_reauth is False

    def test_close_leaves_a_same_named_replacement_alone(
        self, cursor_with_statement_factory, statement_factory
    ):
        """A caller can reuse a statement name: if this cursor's statement was deleted and a new
        one under its name has finished, the refresh finds the newcomer (a different server UID).
        That means this cursor's statement is gone, not that the newcomer is this cursor's."""
        replacement = statement_factory(phase="COMPLETED")
        replacement.statement_id = "a-different-uid"
        cursor = cursor_with_statement_factory(phase="RUNNING")
        cursor._statement_name_is_generated = True
        cursor._connection._statements.get.return_value = replacement  # type: ignore[attr-defined]
        tracked = cursor.statement

        cursor.close()

        cursor._connection._statements.delete.assert_not_called()  # type: ignore[attr-defined]
        assert cursor.statement is tracked
        assert tracked.is_deleted
        assert not replacement.is_deleted

    def test_close_never_refreshes_a_statement_the_caller_named(
        self, cursor_with_statement_factory, statement_factory
    ):
        """The statements API has no conditional DELETE (no `uid` or `resource_version`
        precondition), so a name could pass to another statement between the refresh and the
        DELETE. A `dbapi-{uuid4}` name the driver generated can't be reused; a caller's own name
        can, so its statement is deleted on close only if already seen settled, as before."""
        cursor = self._closing(
            cursor_with_statement_factory, statement_factory, "RUNNING", "COMPLETED"
        )
        cursor._statement_name_is_generated = False

        cursor.close()

        cursor._connection._statements.get.assert_not_called()  # type: ignore[attr-defined]
        cursor._connection._statements.delete.assert_not_called()  # type: ignore[attr-defined]
        assert not cursor.statement.is_deleted

    @pytest.mark.parametrize(
        ("statement_name", "generated"), [(None, True), ("my-statement", False)]
    )
    def test_execute_records_who_named_the_statement(
        self, mock_connection_cursor: Cursor, statement_name, generated
    ):
        mock_connection_cursor.execute("SELECT 1 AS col", statement_name=statement_name)

        assert mock_connection_cursor._statement_name_is_generated is generated

    def test_close_marks_a_statement_found_gone_deleted(
        self, cursor_with_statement_factory, statement_factory
    ):
        cursor = self._closing(
            cursor_with_statement_factory,
            statement_factory,
            "RUNNING",
            StatementNotFoundError("gone", "x"),
        )

        cursor.close()

        cursor._connection._statements.delete.assert_not_called()  # type: ignore[attr-defined]
        assert cursor.statement.is_deleted

    def test_close_survives_a_failed_refresh(
        self, cursor_with_statement_factory, statement_factory, caplog
    ):
        cursor = self._closing(
            cursor_with_statement_factory,
            statement_factory,
            "RUNNING",
            RequestTimeoutError("slow"),
        )

        cursor.close()

        assert cursor.is_closed
        cursor._connection._statements.delete.assert_not_called()  # type: ignore[attr-defined]
        assert "slow" in caplog.text

    def test_close_releases_result_reader(self, mock_connection_cursor: Cursor):
        """Test that closing the cursor releases the result reader reference."""
        # Execute a query to create a result reader
        mock_connection_cursor.execute("SELECT 1 AS col")

        # Verify that a result reader exists
        assert mock_connection_cursor._result_reader is not None

        # Close the cursor
        mock_connection_cursor.close()

        # Verify that the result reader reference is dropped for garbage collection
        # (especially ensures that the result reader's reference to the container
        #  holding any fetched pages can be garbage collected to free memory).
        assert mock_connection_cursor._result_reader is None


class TestIteration:
    def test_iteration_on_ddl_mode_raises(self, mock_connection_cursor: Cursor):
        """Test that iterating over the cursor when in DDL mode raises."""
        mock_connection_cursor._execution_mode = ExecutionMode.SNAPSHOT_DDL

        with pytest.raises(
            InterfaceError,
            match="DDL statements do not produce result sets",
        ):
            iter(mock_connection_cursor)

    def test_iteration_next_on_closed_cursor_raises(self, mock_connection_cursor: Cursor):
        """Test that calling next() on a closed cursor raises -- after getting the iterator"""
        it = iter(mock_connection_cursor)
        mock_connection_cursor.close()
        with pytest.raises(InterfaceError, match="Cursor is closed"):
            next(it)

    def test_iteration_success(
        self,
        mock_connection_factory: MockConnectionFactory,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that iterating over the cursor yields results as expected."""
        statement_response = statement_response_factory(
            sql_statement="SELECT 1 AS col",
            schema_columns=[
                {
                    "name": "col",
                    "type": {
                        "type": "INTEGER",
                        "nullable": False,
                    },
                },
            ],
        )

        # Simulate a single page of results with 3 rows.
        statement_results_return_value = (
            [
                ChangelogRow(Op.INSERT.value, ["1"]),
                ChangelogRow(Op.INSERT.value, ["2"]),
                ChangelogRow(Op.INSERT.value, ["3"]),
            ],
            None,
        )

        mock_connection = mock_connection_factory(
            statement_response, statement_results_return_value
        )

        cursor = mock_connection.cursor()
        cursor.execute("SELECT 1 AS col")

        # Drives iteration and exhausts the results.
        results = list(cursor)

        assert results == [(1,), (2,), (3,)]


class TestCursorStatementProperty:
    """Unit tests over the cursor.statement property."""

    def test_statement_property_after_execute(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that after executing a statement, the cursor.statement property
        reflects the statement used."""
        # Mock the connection's _get_statement to return a specific statement.
        expected_statement_dict = statement_response_factory(sql_statement="SELECT 1 AS col")
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            expected_statement_dict
        )

        mock_connection_cursor.execute("SELECT 1 AS col")

        statement = mock_connection_cursor.statement

        assert statement is not None
        assert statement.name == expected_statement_dict["name"]

    def test_statement_property_no_execute_returns_none(self, mock_connection_cursor: Cursor):
        """Test that if no statement has been executed, cursor.statement is None."""
        with pytest.raises(
            InterfaceError,
            match="No statement has been executed yet",
        ):
            _ = mock_connection_cursor.statement


class TestCursorWarningsProperty:
    """Unit tests over the cursor.warnings property."""

    def test_warnings_no_execute_returns_empty_list(self, mock_connection_cursor: Cursor):
        """Test that if no statement has been executed, cursor.warnings is an empty list."""
        assert mock_connection_cursor.warnings == []

    def test_warnings_delegates_to_statement(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that cursor.warnings reflects the current statement's warnings."""
        expected_statement_dict = statement_response_factory(
            warnings=[
                {
                    "severity": "MODERATE",
                    "created_at": "2025-11-10T16:20:00Z",
                    "reason": "MISSING_WINDOW_START_END",
                    "message": "The statement is missing window start and end bounds.",
                }
            ]
        )
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            expected_statement_dict
        )

        mock_connection_cursor.execute("SELECT 1 AS col")

        warnings = mock_connection_cursor.warnings
        assert len(warnings) == 1
        assert warnings[0].severity == WarningSeverity.MODERATE
        assert warnings[0].reason == "MISSING_WINDOW_START_END"

    def test_warnings_readable_after_close(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that cursor.warnings remains readable (not raising) after close()."""
        expected_statement_dict = statement_response_factory(
            warnings=[
                {
                    "severity": "LOW",
                    "created_at": "2025-11-10T16:20:00Z",
                    "reason": "SOME_REASON",
                    "message": "Some message.",
                }
            ]
        )
        mock_connection_cursor._connection._get_statement.return_value = (  # type: ignore
            expected_statement_dict
        )

        mock_connection_cursor.execute("SELECT 1 AS col")
        mock_connection_cursor.close()

        warnings = mock_connection_cursor.warnings
        assert len(warnings) == 1
        assert warnings[0].reason == "SOME_REASON"


class TestCursorResultTypeProperties:
    """Test the cursor properties for determining result types."""

    def test_as_dict_property(self, mock_connection_factory: MockConnectionFactory):
        """Test that as_dict property reflects cursor configuration."""
        mock_connection = mock_connection_factory(None, None)

        # Test with as_dict=False (default)
        cursor_tuple = mock_connection.cursor(as_dict=False)
        assert cursor_tuple.as_dict is False
        cursor_tuple.close()

        # Test with as_dict=True
        cursor_dict = mock_connection.cursor(as_dict=True)
        assert cursor_dict.as_dict is True
        cursor_dict.close()

    def test_execution_mode_property(self, mock_connection_factory: MockConnectionFactory):
        """Test that execution_mode property reflects cursor configuration."""
        mock_connection = mock_connection_factory(None, None)

        # Test snapshot mode (default)
        cursor_snapshot = mock_connection.cursor()
        assert cursor_snapshot.execution_mode == ExecutionMode.SNAPSHOT
        cursor_snapshot.close()

        # Test streaming mode
        cursor_streaming = mock_connection.cursor(mode=ExecutionMode.STREAMING_QUERY)
        assert cursor_streaming.execution_mode == ExecutionMode.STREAMING_QUERY
        cursor_streaming.close()

    def test_is_streaming_property(self, mock_connection_factory: MockConnectionFactory):
        """Test that is_streaming property correctly identifies streaming mode."""
        mock_connection = mock_connection_factory(None, None)

        # Test snapshot mode
        cursor_snapshot = mock_connection.cursor()
        assert cursor_snapshot.is_streaming is False
        assert cursor_snapshot.execution_mode == ExecutionMode.SNAPSHOT
        cursor_snapshot.close()

        # Test streaming mode
        cursor_streaming = mock_connection.cursor(mode=ExecutionMode.STREAMING_QUERY)
        assert cursor_streaming.is_streaming is True
        assert cursor_streaming.execution_mode == ExecutionMode.STREAMING_QUERY
        cursor_streaming.close()

    def test_returns_changelog_property(
        self,
        mock_connection_factory: MockConnectionFactory,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that returns_changelog property correctly identifies changelog results."""
        mock_connection = mock_connection_factory(None, None)

        # Test without statement - should be False
        cursor = mock_connection.cursor(mode=ExecutionMode.STREAMING_QUERY)
        assert cursor.returns_changelog is False

        # Execute an append-only streaming statement
        statement_dict = statement_response_factory(
            sql_statement="SELECT * FROM users", is_append_only=True, is_bounded=False
        )
        mock_connection._get_statement.return_value = statement_dict  # pyright: ignore[reportAttributeAccessIssue]
        cursor.execute("SELECT * FROM users")

        # Streaming but append-only should NOT return changelog
        assert cursor.is_streaming is True
        assert cursor.statement.is_append_only is True
        assert cursor.returns_changelog is False

        cursor.close()

        # Test non-append-only streaming statement
        cursor2 = mock_connection.cursor(mode=ExecutionMode.STREAMING_QUERY)
        statement_dict2 = statement_response_factory(
            sql_statement="SELECT user_id, COUNT(*) FROM orders GROUP BY user_id",
            is_append_only=False,  # Aggregation is not append-only
            is_bounded=False,
        )
        mock_connection._get_statement.return_value = statement_dict2  # pyright: ignore[reportAttributeAccessIssue]
        cursor2.execute("SELECT user_id, COUNT(*) FROM orders GROUP BY user_id")

        # Streaming and not append-only SHOULD return changelog
        assert cursor2.is_streaming is True
        assert cursor2.statement.is_append_only is False
        assert cursor2.returns_changelog is True

        cursor2.close()

        # Test snapshot mode never returns changelog
        cursor3 = mock_connection.cursor()  # Snapshot mode
        statement_dict3 = statement_response_factory(
            sql_statement="SELECT user_id, COUNT(*) FROM orders GROUP BY user_id",
            is_append_only=False,
            is_bounded=True,  # Snapshot query
        )
        mock_connection._get_statement.return_value = statement_dict3  # pyright: ignore[reportAttributeAccessIssue]
        cursor3.execute("SELECT user_id, COUNT(*) FROM orders GROUP BY user_id")

        # Snapshot mode should NEVER return changelog even if not append-only
        assert cursor3.is_streaming is False
        assert cursor3.statement.is_append_only is False
        assert cursor3.returns_changelog is False  # Snapshot never returns changelog

        cursor3.close()

    def test_all_four_result_type_combinations(
        self,
        mock_connection_factory: MockConnectionFactory,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test all four possible result type combinations based on properties."""
        mock_connection = mock_connection_factory(None, None)

        # 1. Snapshot + tuples (standard DB-API)
        cursor1 = mock_connection.cursor(as_dict=False)
        assert cursor1.as_dict is False
        assert cursor1.is_streaming is False
        assert cursor1.returns_changelog is False
        # Result type would be: plain tuples
        cursor1.close()

        # 2. Snapshot + dicts
        cursor2 = mock_connection.cursor(as_dict=True)
        assert cursor2.as_dict is True
        assert cursor2.is_streaming is False
        assert cursor2.returns_changelog is False
        # Result type would be: plain dicts
        cursor2.close()

        # 3. Streaming changelog + tuples
        cursor3 = mock_connection.cursor(mode=ExecutionMode.STREAMING_QUERY, as_dict=False)
        statement_dict = statement_response_factory(
            sql_statement="SELECT COUNT(*) FROM orders GROUP BY user_id",
            is_append_only=False,
            is_bounded=False,
        )
        mock_connection._get_statement.return_value = statement_dict  # type: ignore
        cursor3.execute("SELECT COUNT(*) FROM orders GROUP BY user_id")
        assert cursor3.as_dict is False
        assert cursor3.is_streaming is True
        assert cursor3.returns_changelog is True
        # Result type would be: ChangeloggedRow(op=..., row=tuple)
        cursor3.close()

        # 4. Streaming changelog + dicts
        cursor4 = mock_connection.cursor(mode=ExecutionMode.STREAMING_QUERY, as_dict=True)
        cursor4.execute("SELECT COUNT(*) FROM orders GROUP BY user_id")  # Uses same mock
        assert cursor4.as_dict is True
        assert cursor4.is_streaming is True
        assert cursor4.returns_changelog is True
        # Result type would be: ChangeloggedRow(op=..., row=dict)
        cursor4.close()


class TestArraysizeProperty:
    """Test the cursor arraysize property getter and setter with validation."""

    def test_arraysize_default_value(self, mock_connection_cursor: Cursor):
        """Test that arraysize defaults to 1."""
        assert mock_connection_cursor.arraysize == 1

    def test_arraysize_getter(self, mock_connection_cursor: Cursor):
        """Test that arraysize getter returns the current value."""
        mock_connection_cursor.arraysize = 42
        assert mock_connection_cursor.arraysize == 42

    def test_arraysize_setter_valid_positive_int(self, mock_connection_cursor: Cursor):
        """Test that arraysize setter accepts valid positive integers."""
        mock_connection_cursor.arraysize = 5
        assert mock_connection_cursor.arraysize == 5

        mock_connection_cursor.arraysize = 100
        assert mock_connection_cursor.arraysize == 100

        mock_connection_cursor.arraysize = 1
        assert mock_connection_cursor.arraysize == 1

    @pytest.mark.parametrize("non_positive_value", [0, -1, -100])
    def test_arraysize_setter_rejects_non_positive(
        self, mock_connection_cursor: Cursor, non_positive_value
    ):
        """Test that arraysize setter rejects zero and negative integers."""
        with pytest.raises(
            InterfaceError, match=f"arraysize must be a positive integer, got {non_positive_value}"
        ):
            mock_connection_cursor.arraysize = non_positive_value

    @pytest.mark.parametrize(
        "invalid_value,expected_type_name",
        [
            (3.14, "float"),
            ("5", "str"),
            ([5], "list"),
            (True, "bool"),
            (False, "bool"),
            (None, "NoneType"),
        ],
    )
    def test_arraysize_setter_rejects_invalid_types(
        self, mock_connection_cursor: Cursor, invalid_value, expected_type_name
    ):
        """Test that arraysize setter rejects non-integer types."""
        with pytest.raises(
            InterfaceError, match=f"arraysize must be a positive integer, got {expected_type_name}"
        ):
            mock_connection_cursor.arraysize = invalid_value  # type: ignore


class TestRaiseIfStatementIsBroken:
    """Unit tests for Cursor._raise_if_statement_is_broken()."""

    @pytest.mark.parametrize("phase", ["PENDING", "RUNNING", "COMPLETED", "STOPPING"])
    def test_does_nothing_for_healthy_statement(
        self, cursor_with_statement_factory: CursorWithStatementFactory, phase: str
    ):
        """Test that no exception is raised for a healthy statement, or for one still STOPPING
        (the readiness wait keeps polling until it settles)."""
        cursor = cursor_with_statement_factory(phase=phase)
        cursor._raise_if_statement_is_broken()

    def test_raises_statement_stopped_error_for_stopped_statement(
        self, cursor_with_statement_factory: CursorWithStatementFactory
    ):
        """Test that a STOPPED statement raises StatementStoppedError with the server's detail."""
        cursor = cursor_with_statement_factory(
            phase="STOPPED", status_detail="This statement was stopped manually."
        )
        assert cursor._statement is not None

        with pytest.raises(StatementStoppedError) as exc_info:
            cursor._raise_if_statement_is_broken()

        exception = exc_info.value
        assert str(exception) == (
            f"Statement '{cursor._statement.name}' stopped before it was ready: This statement was"
            " stopped manually."
        )
        assert exception.statement_name == cursor._statement.name
        assert exception.statement is cursor._statement
        assert exception.phase == Phase.STOPPED

    @pytest.mark.parametrize(
        ("phase", "status_detail", "expected_match"),
        [
            (
                "FAILED",
                "Database connection lost",
                "Statement .* failed: Database connection lost",
            ),
            (
                "DEGRADED",
                "Memory limit exceeded",
                "Statement .* is in DEGRADED state: Memory limit exceeded",
            ),
        ],
    )
    def test_raises_operational_error_for_broken_statement(
        self,
        cursor_with_statement_factory: CursorWithStatementFactory,
        phase: str,
        status_detail: str,
        expected_match: str,
    ):
        """Test that OperationalError surfaces the detail for failed and degraded statements."""
        cursor = cursor_with_statement_factory(phase=phase, status_detail=status_detail)

        with pytest.raises(OperationalError, match=expected_match):
            cursor._raise_if_statement_is_broken()

    def test_raises_compute_pool_exhausted_error_and_deletes_statement(
        self,
        cursor_with_statement_factory: CursorWithStatementFactory,
        mocker,
    ):
        """Test that ComputePoolExhaustedError is raised for pool-exhausted statement
        and that the statement is deleted."""
        cursor = cursor_with_statement_factory(phase="PENDING", scaling_state="POOL_EXHAUSTED")
        assert cursor._statement is not None

        # Spy on delete_statement to verify it's called
        delete_spy = mocker.spy(cursor, "delete_statement")

        with pytest.raises(ComputePoolExhaustedError) as exc_info:
            cursor._raise_if_statement_is_broken()

        # Verify the exception properties
        exception = exc_info.value
        assert exception.statement_name == cursor._statement.name
        assert exception.statement_deleted is True
        assert "The statement has been deleted." in str(exception)
        assert "Please retry your query." in str(exception)

        # Verify that delete_statement was called
        delete_spy.assert_called_once()

    def test_logs_error_when_delete_fails_for_pool_exhausted(
        self,
        cursor_with_statement_factory: CursorWithStatementFactory,
        mocker,
        caplog,
    ):
        """Test that an error is logged if deleting a pool-exhausted statement fails."""
        cursor = cursor_with_statement_factory(phase="PENDING", scaling_state="POOL_EXHAUSTED")
        assert cursor._statement is not None

        # Mock delete_statement to raise an exception
        mocker.patch.object(
            cursor,
            "delete_statement",
            side_effect=Exception("Network error during delete"),
        )

        # The method should still raise ComputePoolExhaustedError even if delete fails
        with pytest.raises(ComputePoolExhaustedError) as exc_info:
            cursor._raise_if_statement_is_broken()

        # Verify the exception properties when deletion failed
        exception = exc_info.value
        assert exception.statement_name == cursor._statement.name
        assert exception.statement_deleted is False
        assert "The statement could not be deleted and may need manual cleanup." in str(exception)
        assert "Please retry your query." in str(exception)

        # Check that the error was logged
        assert "Error deleting pool-exhausted statement" in caplog.text
        assert "Network error during delete" in caplog.text

    @pytest.mark.parametrize(
        ("phase", "scaling_state"),
        [
            ("RUNNING", "POOL_EXHAUSTED"),  # POOL_EXHAUSTED only counts during PENDING
            ("PENDING", "OK"),  # PENDING alone, without POOL_EXHAUSTED, is not exhaustion
        ],
    )
    def test_pool_exhausted_requires_pending_phase_and_pool_exhausted_state(
        self,
        cursor_with_statement_factory: CursorWithStatementFactory,
        phase: str,
        scaling_state: str,
    ):
        """Test that pool exhaustion only triggers when both conditions are met:
        phase=PENDING AND scaling_state=POOL_EXHAUSTED. Either condition alone must not raise."""
        cursor = cursor_with_statement_factory(phase=phase, scaling_state=scaling_state)
        cursor._raise_if_statement_is_broken()

    def test_compute_pool_exhausted_error_properties(self):
        """Test that ComputePoolExhaustedError correctly exposes statement properties."""
        # Test successful deletion
        exc1 = ComputePoolExhaustedError(
            "Test message - deleted",
            statement_name="test-stmt-123",
            statement_deleted=True,
        )
        assert exc1.statement_name == "test-stmt-123"
        assert exc1.statement_deleted is True
        assert "Test message - deleted" in str(exc1)

        # Test failed deletion
        exc2 = ComputePoolExhaustedError(
            "Test message - not deleted",
            statement_name="test-stmt-456",
            statement_deleted=False,
        )
        assert exc2.statement_name == "test-stmt-456"
        assert exc2.statement_deleted is False
        assert "Test message - not deleted" in str(exc2)


class TestMayHaveResults:
    """Tests for Cursor.may_have_results property covering all subconditions."""

    def test_may_have_results_false_when_no_statement(self, mock_connection_cursor: Cursor, mocker):
        """Test condition 1: returns False when _statement is None."""
        # Initially, no statement is executed
        assert mock_connection_cursor._statement is None

        # may_have_results should return False
        assert mock_connection_cursor.may_have_results is False

    def test_may_have_results_false_when_ddl_statement(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Test condition 2: returns False when has_schema() is False (DDL statement)."""
        # Mock a DDL statement
        mock_statement = mocker.Mock()
        mock_statement.has_schema.return_value = False  # DDL
        mock_connection_cursor._statement = mock_statement

        # may_have_results should return False even if other conditions are met
        assert mock_connection_cursor.may_have_results is False

        # Verify has_schema was checked
        mock_statement.has_schema.assert_called()

    def test_may_have_results_raises_when_has_schema_raises(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Test that may_have_results propagates InterfaceError from has_schema()."""
        # Mock a statement where has_schema() raises (e.g., FAILED statement)
        mock_statement = mocker.Mock()
        mock_statement.has_schema.side_effect = InterfaceError("Statement traits are not available")
        mock_connection_cursor._statement = mock_statement

        # may_have_results should propagate the exception
        with pytest.raises(InterfaceError, match="Statement traits are not available"):
            _ = mock_connection_cursor.may_have_results

    def test_may_have_results_false_when_schema_is_none(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Test condition 3: returns False when schema is None (defensive guard)."""
        # Mock a query statement but with None schema (server bug scenario)
        mock_statement = mocker.Mock()
        mock_statement.has_schema.return_value = True  # Query statement
        mock_statement.schema = None  # But schema is unexpectedly None
        mock_connection_cursor._statement = mock_statement

        # may_have_results should return False (defensive guard)
        assert mock_connection_cursor.may_have_results is False

    def test_may_have_results_false_when_reader_has_no_results(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Test condition 4: returns False when reader.may_have_results is False."""
        # Mock a query statement with schema
        mock_statement = mocker.Mock()
        mock_statement.has_schema.return_value = True
        mock_statement.schema = mocker.Mock()  # Non-None schema
        mock_connection_cursor._statement = mock_statement

        # Mock result reader that reports no more results
        mock_reader = mocker.Mock()
        mock_reader.may_have_results = False
        mock_connection_cursor._result_reader = mock_reader

        # may_have_results should return False
        assert mock_connection_cursor.may_have_results is False

    def test_may_have_results_true_when_all_conditions_met(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Test all conditions True: returns True when all subconditions are satisfied."""
        # Mock a query statement with schema
        mock_statement = mocker.Mock()
        mock_statement.has_schema.return_value = True
        mock_statement.schema = mocker.Mock()  # Non-None schema
        mock_connection_cursor._statement = mock_statement

        # Mock result reader that reports results available
        mock_reader = mocker.Mock()
        mock_reader.may_have_results = True
        mock_connection_cursor._result_reader = mock_reader

        # may_have_results should return True
        assert mock_connection_cursor.may_have_results is True

    def test_may_have_results_evaluates_all_conditions_in_sequence(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Test that all conditions are evaluated (short-circuit on first False)."""
        # This test verifies the property uses 'and' operators correctly

        # Setup: missing statement, has_schema False, schema None, reader False
        # Only the first False should be evaluated due to short-circuiting

        assert mock_connection_cursor._statement is None
        assert mock_connection_cursor.may_have_results is False

        # Now set statement but make has_schema False
        mock_statement = mocker.Mock()
        mock_statement.has_schema.return_value = False
        mock_connection_cursor._statement = mock_statement

        assert mock_connection_cursor.may_have_results is False

        # Now make has_schema True but schema None
        mock_statement.has_schema.return_value = True
        mock_statement.schema = None

        assert mock_connection_cursor.may_have_results is False

        # Now make schema non-None but reader says no results
        mock_statement.schema = mocker.Mock()
        mock_reader = mocker.Mock()
        mock_reader.may_have_results = False
        mock_connection_cursor._result_reader = mock_reader

        assert mock_connection_cursor.may_have_results is False

        # Finally all True
        mock_reader.may_have_results = True

        assert mock_connection_cursor.may_have_results is True


class TestComputePoolIdParameter:
    """Test the compute_pool_id parameter for Cursor.execute() and related methods."""

    def test_cursor_execute_with_compute_pool_id(self, mock_connection_cursor: Cursor, mocker):
        """Test that compute_pool_id is passed through the call chain."""
        # Store original method
        original_method = mock_connection_cursor._connection._execute_statement

        # Create a mock that wraps the original
        mock_execute = mocker.Mock(side_effect=original_method)
        mock_connection_cursor._connection._execute_statement = mock_execute

        mock_connection_cursor.execute("SELECT 1", compute_pool_id="lfcp-test-pool")

        # Verify _execute_statement was called with the compute_pool_id
        mock_execute.assert_called_once()
        call_kwargs = mock_execute.call_args.kwargs
        assert call_kwargs["compute_pool_id"] == "lfcp-test-pool"

    def test_cursor_execute_defaults_to_none_when_not_provided(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Test that omitting compute_pool_id passes None to _execute_statement."""
        # Store original method
        original_method = mock_connection_cursor._connection._execute_statement

        # Create a mock that wraps the original
        mock_execute = mocker.Mock(side_effect=original_method)
        mock_connection_cursor._connection._execute_statement = mock_execute

        mock_connection_cursor.execute("SELECT 1")

        # Should be called with None, which triggers default behavior in _execute_statement
        call_kwargs = mock_execute.call_args.kwargs
        assert call_kwargs.get("compute_pool_id") is None

    def test_cursor_submit_statement_passes_compute_pool_id(
        self, mock_connection_cursor: Cursor, mocker
    ):
        """Test that _submit_statement passes compute_pool_id to _execute_statement."""
        # Store original method
        original_method = mock_connection_cursor._connection._execute_statement

        # Create a mock that wraps the original
        mock_execute = mocker.Mock(side_effect=original_method)
        mock_connection_cursor._connection._execute_statement = mock_execute

        mock_connection_cursor._submit_statement("SELECT 1", compute_pool_id="lfcp-custom-pool")

        call_kwargs = mock_execute.call_args.kwargs
        assert call_kwargs["compute_pool_id"] == "lfcp-custom-pool"

    def test_cursor_execute_rejects_non_string_compute_pool_id(self, mock_connection_factory):
        """Test that Cursor.execute() rejects non-string compute_pool_id values."""
        # Create a mock connection but bind the REAL _execute_statement method, over a real
        # StatementsApi, so that validation logic runs
        mock_conn = mock_connection_factory(None, None)
        mock_conn._execute_statement = types.MethodType(Connection._execute_statement, mock_conn)
        mock_conn._build_statement_properties.return_value = {}
        mock_conn._statements = StatementsApi(
            Mock(),
            organization_id="org-1",
            environment_id="env-1",
            default_compute_pool_id=lambda: None,
            row_type_registry=RowTypeRegistry(),
        )

        with (
            mock_conn.closing_cursor() as cursor,
            pytest.raises(InterfaceError, match="compute_pool_id must be a string"),
        ):
            cursor.execute(
                "SELECT 1",
                compute_pool_id=12345,  # Invalid: int instead of str
            )


class TestStopStatement:
    """Tests for Cursor.stop_statement."""

    @pytest.mark.parametrize("returned_phase", ["STOPPED", "COMPLETED"])
    def test_delegates_and_updates_tracked_statement(
        self,
        mock_connection_cursor: Cursor,
        statement_response_factory: StatementResponseFactory,
        returned_phase: str,
    ):
        """stop_statement delegates to the connection (forwarding the flags) and reassigns the
        cursor's tracked statement to whatever terminal Statement the connection returns -- not
        only STOPPED, but also COMPLETED when a bounded query finished before the stop landed."""
        running = Statement.from_response(
            mock_connection_cursor._connection._row_type_registry,
            statement_response_factory(name="stmt-1", phase="RUNNING"),
        )
        terminal = Statement.from_response(
            mock_connection_cursor._connection._row_type_registry,
            statement_response_factory(name="stmt-1", phase=returned_phase, stopped=True),
        )
        mock_connection_cursor._statement = running
        mock_connection_cursor._connection.stop_statement.return_value = terminal  # type: ignore

        result = mock_connection_cursor.stop_statement(wait_for_stopped=True, timeout=99)

        mock_connection_cursor._connection.stop_statement.assert_called_once_with(  # type: ignore
            "stmt-1", wait_for_stopped=True, timeout=99
        )
        assert result is terminal
        assert mock_connection_cursor.statement is terminal

    def test_no_active_statement_raises(self, mock_connection_cursor: Cursor):
        """Stopping with no executed statement raises InterfaceError."""
        mock_connection_cursor._statement = None
        with pytest.raises(InterfaceError, match="No active statement to stop"):
            mock_connection_cursor.stop_statement()

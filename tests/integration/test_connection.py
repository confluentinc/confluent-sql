"""
Integration test for the confluent-sql DB-API v2 driver.

This test makes a real API call to Confluent Cloud Flink environment.
Credentials must be provided via environment variables.
"""

import os
import time

import httpx
import pytest

import confluent_sql
from confluent_sql.connection import Connection
from confluent_sql.exceptions import OperationalError, StatementNotFoundError
from confluent_sql.execution_mode import ExecutionMode
from confluent_sql.statement import Phase, Statement
from tests.conftest import dataplane_httpx


def _start_running_streaming_statement(connection, table_name, statement_name):
    """Launch an unbounded streaming SELECT (stays RUNNING) and return the (cursor, statement)
    once it is RUNNING. execute() returns it as soon as it has traits, often still PENDING
    (#357), so wait for RUNNING here."""
    cursor = connection.cursor(mode=ExecutionMode.STREAMING_QUERY)
    cursor.execute(f"SELECT * FROM {table_name}", statement_name=statement_name)
    return cursor, _poll_until_phase(connection, statement_name, Phase.RUNNING)


def _poll_until_phase(connection, statement_name, phase, timeout_seconds=60):
    """Poll get_statement until the named statement is in `phase`, or timeout."""
    start = time.monotonic()
    while time.monotonic() - start < timeout_seconds:
        statement = connection.get_statement(statement_name)
        if statement.phase is phase:
            return statement
        time.sleep(0.5)
    raise TimeoutError(f"Statement '{statement_name}' not {phase.value} after {timeout_seconds}s")


def _wait_for_row(cursor, timeout_seconds=5):
    """Poll fetchone() until a row arrives or timeout.

    In streaming mode, fetchone() is non-blocking and may return None even when
    more data will arrive shortly. This helper polls with a short delay until
    a row is available or the timeout is exceeded.

    Args:
        cursor: The cursor to fetch from
        timeout_seconds: Maximum time to poll (default 5 seconds)

    Returns:
        The first non-None row returned by fetchone()

    Raises:
        TimeoutError: If no row is available after timeout
    """
    start = time.monotonic()
    while time.monotonic() - start < timeout_seconds:
        row = cursor.fetchone()
        if row is not None:
            return row
        # Exit early if the cursor indicates there will be no more results.
        may_have_results = getattr(cursor, "may_have_results", None)
        if may_have_results is False:
            break
        time.sleep(0.1)
    raise TimeoutError(f"No row available after polling for {timeout_seconds} seconds")


class TestConnection:
    @pytest.mark.skipif(
        os.getenv("CONFLUENT_FLINK_API_KEY") is None
        or os.getenv("CONFLUENT_FLINK_API_SECRET") is None
        or os.getenv("CONFLUENT_ENV_ID") is None
        or os.getenv("CONFLUENT_ORG_ID") is None
        or os.getenv("CONFLUENT_CLOUD_PROVIDER") is None
        or os.getenv("CONFLUENT_CLOUD_REGION") is None,
        reason="Missing confluent environment variables",
    )
    def test_confluent_sql_connection(self):
        """Test connection to Confluent Cloud Flink SQL service."""
        flink_api_key = os.getenv("CONFLUENT_FLINK_API_KEY", "")
        flink_api_secret = os.getenv("CONFLUENT_FLINK_API_SECRET", "")
        environment_id = os.getenv("CONFLUENT_ENV_ID", "")
        organization_id = os.getenv("CONFLUENT_ORG_ID", "")
        compute_pool_id = os.getenv("CONFLUENT_COMPUTE_POOL_ID") or None
        cloud_provider = os.getenv("CONFLUENT_CLOUD_PROVIDER", "")
        cloud_region = os.getenv("CONFLUENT_CLOUD_REGION", "")
        connection = confluent_sql.connect(
            flink_api_key=flink_api_key,
            flink_api_secret=flink_api_secret,
            environment_id=environment_id,
            organization_id=organization_id,
            compute_pool_id=compute_pool_id,
            cloud_region=cloud_region,
            cloud_provider=cloud_provider,
        )
        # Test cursor creation
        cursor = connection.cursor(as_dict=True)
        assert cursor is not None

        # Check that we can list the catalogs (environments) available
        cursor.execute("SHOW CATALOGS")
        result = cursor.fetchall()
        # We should always have the catalog that corresponds to the environment
        # of the connection. SHOW CATALOGS returns a list of rows with name and id.
        # We can check that the `environment_id` passed to the `connect` function is present:
        catalog_ids = [res["Catalog ID"] for res in result]  # type: ignore
        assert environment_id in catalog_ids

        # Stop + delete the statement, CCloud-Flink side.
        cursor.close()

    @pytest.mark.slow
    def test_default_compute_pool_when_none_specified(self, poolless_connection: Connection):
        """A connection without a compute pool runs statements in the environment default.

        Proves the end-to-end #108 path: no compute_pool_id is sent, yet Flink still runs the
        statement and associates it with a (default) compute pool in the response.

        The probe deliberately selects from an inline VALUES list rather than reading
        INFORMATION_SCHEMA: a catalog/metadata read is answered without scheduling onto a compute
        pool, so it never provokes default-pool auto-provisioning. A VALUES-backed query is a real
        Flink job (hence @pytest.mark.slow), which forces the server to assign a pool.
        """
        assert poolless_connection.compute_pool_id is None

        with poolless_connection.closing_cursor() as cursor:
            cursor.execute("SELECT answer FROM (VALUES (1)) AS t(answer)")
            row = cursor.fetchone()
            assert row == (1,)

            # Flink picked a default pool for us even though we named none.
            assert cursor.statement.compute_pool_id, (
                "Expected the server to associate the statement with a default compute pool"
            )

    def test_closing_cursor_after_executing_statement(self, connection: Connection, mocker):
        """Test that auto closing a cursor used for a bounded statement works as expected."""
        with connection.closing_cursor() as cursor:
            assert cursor is not None
            assert cursor.is_closed is False
            delete_statement_spy = mocker.spy(cursor, "delete_statement")
            cursor.execute("SELECT 1 as answer FROM `INFORMATION_SCHEMA`.`TABLES`")
            row = cursor.fetchone()
            assert isinstance(row, tuple), "Expected row to be a tuple"
            assert row == (1,)

        assert cursor.is_closed is True, (
            "Expected cursor to be closed after exiting context manager."
        )
        assert delete_statement_spy.call_count == 1, (
            "Expected delete_statement to be called once on cursor close."
        )

    def test_closing_cursor_honors_as_dict(self, connection: Connection):
        """Test that auto closing a cursor works as expected and respects as_dict flag."""
        with connection.closing_cursor(as_dict=True) as cursor:
            assert cursor is not None
            assert cursor.is_closed is False
            cursor.execute("SELECT 1 AS answer from `INFORMATION_SCHEMA`.`TABLES`")
            row = cursor.fetchone()
            assert isinstance(row, dict), "Expected row to be a dict when as_dict=True"
            assert row["answer"] == 1

        assert cursor.is_closed is True, (
            "Expected cursor to be closed after exiting context manager."
        )

    def test_closing_cursor_no_statement(self, connection: Connection, mocker):
        """Test that auto closing a cursor not used for any statement works as expected."""
        with connection.closing_cursor() as cursor:
            assert cursor is not None
            assert cursor.is_closed is False

        assert cursor.is_closed is True, (
            "Expected cursor to be closed after exiting context manager."
        )

    def test_closing_streaming_cursor_after_executing_statement(self, connection: Connection):
        """Test that auto closing a streaming cursor used for a statement works as expected."""
        with connection.closing_streaming_cursor() as cursor:
            assert cursor is not None
            assert cursor.is_closed is False
            assert cursor.is_streaming is True, "Expected cursor to be in streaming mode"
            cursor.execute("SELECT 1 as answer FROM `INFORMATION_SCHEMA`.`TABLES`")
            row = _wait_for_row(cursor)
            assert isinstance(row, tuple), "Expected row to be a tuple"
            assert row == (1,)

        assert cursor.is_closed is True, (
            "Expected cursor to be closed after exiting context manager."
        )

    def test_closing_streaming_cursor_honors_as_dict(self, connection: Connection):
        """Test that auto closing a streaming cursor respects as_dict flag."""
        with connection.closing_streaming_cursor(as_dict=True) as cursor:
            assert cursor is not None
            assert cursor.is_closed is False
            assert cursor.is_streaming is True, "Expected cursor to be in streaming mode"
            cursor.execute("SELECT 1 AS answer from `INFORMATION_SCHEMA`.`TABLES`")
            row = _wait_for_row(cursor)
            assert isinstance(row, dict), "Expected row to be a dict when as_dict=True"
            assert row["answer"] == 1

        assert cursor.is_closed is True, (
            "Expected cursor to be closed after exiting context manager."
        )

    def test_closing_streaming_cursor_no_statement(self, connection: Connection):
        """Test that auto closing a streaming cursor not used for any statement works."""
        with connection.closing_streaming_cursor() as cursor:
            assert cursor is not None
            assert cursor.is_closed is False
            assert cursor.is_streaming is True, "Expected cursor to be in streaming mode"

        assert cursor.is_closed is True, (
            "Expected cursor to be closed after exiting context manager."
        )

    def test_get_statement_by_name(self, connection: Connection, cleaned_up_statement_name: str):
        """Test getting a statement by its name."""
        # Create a statement with a specific name
        cursor = connection.cursor()
        cursor.execute(
            "SELECT 1 as answer FROM `INFORMATION_SCHEMA`.`TABLES`",
            statement_name=cleaned_up_statement_name,
        )
        # Use public API to get statement
        original_statement = cursor.statement
        assert original_statement.name == cleaned_up_statement_name

        # Get the statement by name
        retrieved_statement = connection.get_statement(cleaned_up_statement_name)

        # Verify we got a Statement object with correct name
        assert isinstance(retrieved_statement, Statement)
        assert retrieved_statement.name == cleaned_up_statement_name

        # Clean up cursor (statement will be cleaned up by fixture)
        cursor.close()

    def test_get_statement_refreshes_object(
        self, connection: Connection, cleaned_up_statement_name: str
    ):
        """Test that passing a Statement object refreshes its state from server."""
        # Create a statement with a specific name
        cursor = connection.cursor()
        cursor.execute(
            "SELECT 1 as answer FROM `INFORMATION_SCHEMA`.`TABLES`",
            statement_name=cleaned_up_statement_name,
        )
        # Use public API to get statement
        original_statement = cursor.statement

        # Get refreshed state
        refreshed_statement = connection.get_statement(original_statement)

        # Verify we got a new Statement object (not the same instance)
        assert isinstance(refreshed_statement, Statement)
        assert refreshed_statement.name == original_statement.name
        # The statement should have the same name but be a different object
        assert refreshed_statement is not original_statement

        # Clean up cursor (statement will be cleaned up by fixture)
        cursor.close()

    def test_get_statement_nonexistent_raises(self, connection: Connection):
        """Test that getting a non-existent statement raises StatementNotFoundError."""
        with pytest.raises(
            StatementNotFoundError,
            match="not found",
        ) as exc_info:
            connection.get_statement("non-existent-statement-name")

        # Verify exception has statement name
        assert exc_info.value.statement_name == "non-existent-statement-name"


class TestDryRunStatement:
    """Integration tests for Connection.dry_run_statement against a real environment."""

    def test_schema_and_not_stored(self, connection: Connection):
        """sql.dry-run is answered in the POST response and never stored."""
        statement = connection.dry_run_statement(
            "SELECT CAST(1 AS BIGINT) AS id, CAST(2.5 AS DECIMAL(10, 2)) AS price"
        )

        assert statement.is_dry_run
        assert statement.statement_id == ""
        assert statement.phase == Phase.COMPLETED
        schema = statement.schema
        assert schema is not None
        id_column, price_column = schema.columns
        assert id_column.name == "id"
        assert id_column.type.type_name == "BIGINT"
        assert price_column.name == "price"
        assert price_column.type.type_name == "DECIMAL"
        assert (price_column.type.precision, price_column.type.scale) == (10, 2)
        with pytest.raises(StatementNotFoundError):
            connection.get_statement(statement.name)

    @pytest.mark.parametrize(
        ("mode", "expected_append_only"),
        [(ExecutionMode.SNAPSHOT, True), (ExecutionMode.STREAMING_QUERY, False)],
    )
    def test_mode_determines_append_only(
        self,
        table_connection: Connection,
        test_table_name: str,
        mode: ExecutionMode,
        expected_append_only: bool,
    ):
        """The schema is the same in either mode, but an unbounded aggregation is append-only
        only as a bounded snapshot: validated as a streaming query, it is a changelog."""
        statement = table_connection.dry_run_statement(
            f"SELECT c2, COUNT(*) AS total FROM {test_table_name} GROUP BY c2", mode=mode
        )

        schema = statement.schema
        assert schema is not None
        assert [column.name for column in schema] == ["c2", "total"]
        assert statement.is_append_only is expected_append_only
        assert statement.is_bounded is (mode is ExecutionMode.SNAPSHOT)

    def test_invalid_sql_raises(self, connection: Connection):
        with pytest.raises(OperationalError, match="Dry-run failed") as excinfo:
            connection.dry_run_statement("SELECT no_such_column FROM `INFORMATION_SCHEMA`.`TABLES`")
        assert "no_such_column" in str(excinfo.value)

    def test_default_compute_pool(self, poolless_connection: Connection):
        """With no compute pool on the connection, the dry-run goes to the environment's
        default pool."""
        statement = poolless_connection.dry_run_statement("SELECT CAST(1 AS BIGINT) AS id")

        assert statement.phase == Phase.COMPLETED
        schema = statement.schema
        assert schema is not None
        assert [column.name for column in schema] == ["id"]


@pytest.mark.integration_with_mocks
class TestRetryOnTransientResultFetchErrors:
    """Integration coverage for #137's retry-on-idempotent-GET behavior."""

    def test_result_fetch_retries_past_simulated_econnresets_then_hits_confluent_cloud_for_real(
        self, connection: Connection, mocker
    ):
        """Simulates two ECONNRESET-style drops on the results-fetch GET, then lets the third
        attempt travel all the way through to Confluent Cloud for real.

        NOTE: this is largely redundant with the fully-mocked coverage in
        tests/unit/test_retry_unit.py and TestConnectionRetriesIdempotentGets
        (tests/unit/test_connection_unit.py) -- those already prove call_with_retries' counting,
        backoff, and exception-filtering, and that Connection wires it into
        _get_statement_results correctly. It's written anyway, against a real environment, in
        the spirit of treating #137 as a release-branch bugfix: showing the retry survives an
        actual round trip is worth the extra network call, not just asserting it in the abstract.
        """
        with connection.closing_cursor() as cursor:
            cursor.execute("SELECT 1 as answer FROM `INFORMATION_SCHEMA`.`TABLES`")

            # Capture the real bound method before patching so the third call can still reach
            # Confluent Cloud for real.
            real_request = dataplane_httpx(connection).request
            call_count = 0

            def flaky_then_real_request(*args, **kwargs):
                nonlocal call_count
                call_count += 1
                if call_count <= 2:
                    raise httpx.ReadError("[Errno 54] Connection reset by peer")
                return real_request(*args, **kwargs)

            request_mock = mocker.patch.object(
                dataplane_httpx(connection),
                "request",
                side_effect=flaky_then_real_request,
            )

            row = cursor.fetchone()

            assert row == (1,)
            assert request_mock.call_count == 3


@pytest.mark.integration_with_mocks
class TestPollToleratesRequestTimeouts:
    """Integration coverage for #236: a slow status poll is "no news yet", not a failure."""

    def test_execute_survives_first_status_polls_timing_out_then_hits_confluent_cloud_for_real(
        self, connection: Connection, mocker
    ):
        """Simulates the first N statement-status GETs timing out (as a cold compute pool can make
        them), then lets later ones travel all the way through to Confluent Cloud for real.

        NOTE: largely redundant with the unit coverage of poll_until
        (tests/unit/test_polling_unit.py) and Cursor.execute() (tests/unit/test_cursor_unit.py).
        It's written anyway for the real round trip: a genuine httpx.ReadTimeout through
        ServiceClient GETs (which deliberately do not retry timeouts), its wrapping into
        RequestTimeoutError, and poll_until's tolerance, ending in a real statement result.
        """
        n_timeouts = 2

        # Capture the real bound method before patching so later calls still reach Confluent Cloud.
        real_request = dataplane_httpx(connection).request
        timed_out = 0

        def timeout_status_polls_then_real_request(method, url, *args, **kwargs):
            nonlocal timed_out
            # Only the readiness poll (GET /statements/{name}): not the POST that submits the
            # statement, nor the /results fetches, which are outside this PR's tolerance.
            is_status_poll = method == "GET" and "/statements/" in url and "/results" not in url
            if is_status_poll and timed_out < n_timeouts:
                timed_out += 1
                raise httpx.ReadTimeout("simulated slow status poll")
            return real_request(method, url, *args, **kwargs)

        mocker.patch.object(
            dataplane_httpx(connection),
            "request",
            side_effect=timeout_status_polls_then_real_request,
        )

        with connection.closing_cursor() as cursor:
            cursor.execute("SELECT 1 AS answer FROM `INFORMATION_SCHEMA`.`TABLES`")
            row = cursor.fetchone()

        assert row == (1,)
        # Proves the faults were actually injected and consumed, so the test can't pass vacuously.
        assert timed_out == n_timeouts


class TestStopStatement:
    """Integration tests for stop_statement against a real environment."""

    def test_blocking_stop_reaches_stopped_without_deleting(
        self,
        table_connection: Connection,
        test_table_name: str,
        cleaned_up_statement_name: str,
    ):
        """Blocking stop_statement settles the statement to STOPPED and leaves it queryable."""
        cursor, _ = _start_running_streaming_statement(
            table_connection, test_table_name, cleaned_up_statement_name
        )
        try:
            stopped = table_connection.stop_statement(
                cleaned_up_statement_name, wait_for_stopped=True
            )
            assert stopped.is_stopped

            # Proof it was stopped, not deleted: it is still retrievable and STOPPED.
            still_there = table_connection.get_statement(cleaned_up_statement_name)
            assert still_there.is_stopped
        finally:
            cursor.close()

    def test_non_blocking_stop_returns_promptly_then_settles(
        self,
        table_connection: Connection,
        test_table_name: str,
        cleaned_up_statement_name: str,
    ):
        """Non-blocking stop_statement returns promptly with the stop accepted, then settles.

        The PATCH 200 response reflects the stop request (spec.stopped becomes true) but the phase
        may still be RUNNING at that instant -- the server transitions to STOPPED asynchronously.
        """
        cursor, _ = _start_running_streaming_statement(
            table_connection, test_table_name, cleaned_up_statement_name
        )
        try:
            result = table_connection.stop_statement(
                cleaned_up_statement_name, wait_for_stopped=False
            )
            assert result.stop_requested

            settled = _poll_until_phase(table_connection, cleaned_up_statement_name, Phase.STOPPED)
            assert settled.is_stopped
        finally:
            cursor.close()

    def test_stopping_already_stopped_statement_is_noop(
        self,
        table_connection: Connection,
        test_table_name: str,
        cleaned_up_statement_name: str,
    ):
        """Re-stopping an already-STOPPED statement returns it and does not raise, whether
        re-stopped by Statement object (cached-state short-circuit, no server call) or by bare
        name. The server's stop PATCH is idempotent -- confirmed live -- so the bare-name path
        was never actually broken for this particular (already-STOPPED) case; see
        test_stopping_statement_that_already_failed_returns_without_raising below for the
        scenario #203 actually fixes."""
        cursor, _ = _start_running_streaming_statement(
            table_connection, test_table_name, cleaned_up_statement_name
        )
        try:
            stopped = table_connection.stop_statement(
                cleaned_up_statement_name, wait_for_stopped=True
            )
            assert stopped.is_stopped

            # Passing the already-terminal Statement back short-circuits with no error.
            again = table_connection.stop_statement(stopped)
            assert again.is_stopped

            # Re-stopping by bare name is likewise a no-op, not an error.
            again_by_name = table_connection.stop_statement(cleaned_up_statement_name)
            assert again_by_name.is_stopped
        finally:
            cursor.close()

    def test_stopping_statement_that_already_failed_returns_without_raising(
        self,
        connection: Connection,
        cleaned_up_statement_name: str,
    ):
        """The actual bug behind #203: a statement that reached FAILED on its own (not via
        stop_statement) previously raised OperationalError out of the blocking wait instead of
        being recognized as already terminal -- see _wait_for_statement_stopped's docstring.

        `SELECT 1/0` fails fast enough (confirmed live: well under a second) that execute() itself
        raises with "submission failed" -- Cursor.execute() sets cursor.statement before that
        raise, so the FAILED statement is still available to stop by name."""
        cursor = connection.cursor(mode=ExecutionMode.STREAMING_QUERY)
        try:
            with pytest.raises(OperationalError, match="submission failed"):
                cursor.execute("SELECT 1/0", statement_name=cleaned_up_statement_name)
            assert cursor.statement.is_failed

            stopped = connection.stop_statement(cleaned_up_statement_name, wait_for_stopped=True)
            assert stopped.is_failed
        finally:
            cursor.close()

    def test_cursor_stop_statement(
        self,
        table_connection: Connection,
        test_table_name: str,
        cleaned_up_statement_name: str,
    ):
        """cursor.stop_statement stops the cursor's statement and updates its tracked state."""
        cursor = table_connection.cursor(mode=ExecutionMode.STREAMING_QUERY)
        try:
            cursor.execute(
                f"SELECT * FROM {test_table_name}", statement_name=cleaned_up_statement_name
            )
            # execute() may return it still PENDING (#357); stop it once RUNNING.
            _poll_until_phase(table_connection, cleaned_up_statement_name, Phase.RUNNING)

            stopped = cursor.stop_statement(wait_for_stopped=True)
            assert stopped.is_stopped
            assert cursor.statement.is_stopped

            # Stopped, not deleted: still retrievable.
            assert table_connection.get_statement(cleaned_up_statement_name).is_stopped
        finally:
            cursor.close()

    def test_stop_nonexistent_statement_raises(self, connection: Connection):
        """Stopping a non-existent statement raises StatementNotFoundError."""
        with pytest.raises(StatementNotFoundError) as exc_info:
            connection.stop_statement("non-existent-statement-name", wait_for_stopped=False)
        assert exc_info.value.statement_name == "non-existent-statement-name"

import logging
import re
import time
from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from confluent_sql import (
    HIDDEN_LABEL,
    Connection,
    Cursor,
    ExecutionMode,
    InterfaceError,
    ResultsNotReadyError,
    ScanBoundedMode,
    ScanStartupMode,
    StatementDeletedError,
    StatementNotFoundError,
    StatementProperties,
)
from confluent_sql.exceptions import NotSupportedError, OperationalError, RequestTimeoutError
from confluent_sql.polling import poll_until
from confluent_sql.statement import Op, Phase, Statement, StatementWarning
from confluent_sql.types import PropertiesDict

logger = logging.getLogger(__name__)

"""A one column very fast to complete query."""
SINGLE_COLUMN_QUERY = "SELECT 42 as answer FROM `INFORMATION_SCHEMA`.`TABLES`"
# (Queries against INFORMATION_SCHEMA execute very quickly)

BOUNDED_SCAN_COMPLETION_TIMEOUT_SECS = 120
"""How long a scan_bounded_mode-bounded streaming SELECT over the fixture table gets to reach
COMPLETED after its rows are read. Generous for the cold compute-pool start (#227)."""


STREAMING = ExecutionMode.STREAMING_QUERY
SNAPSHOT = ExecutionMode.SNAPSHOT

QUERY_RETURN_PHASES = (Phase.PENDING, Phase.RUNNING)
"""The phases execute() returns a query in: as soon as its status carries traits, often still
PENDING (#357), and before any terminal phase for a query that runs for a while."""

BATCH_A_IDS = [1, 2, 3]
BATCH_B_IDS = [101, 102, 103]


@pytest.fixture(scope="module")
def two_batch_table(
    connection: Connection, filtered_username: str, worker_id: str
) -> Generator[tuple[str, datetime], None, None]:
    """A table written in two separate snapshot INSERTs, batch A then batch B, and a cut moment
    between them: halfway from A's latest record timestamp to B's earliest, both read back from
    `$rowtime`. The cut therefore comes from Kafka's own clock, never the client's. Yields
    (table name, cut)."""
    table = f"pytest_two_batch_{filtered_username}_{worker_id}_{uuid4().hex[:8]}"
    with connection.closing_cursor() as cursor:
        cursor.execute(f"CREATE TABLE {table} (id INT)")
    try:
        for ids in (BATCH_A_IDS, BATCH_B_IDS):
            with connection.closing_cursor() as cursor:
                values = ", ".join(f"({i})" for i in ids)
                cursor.execute(f"INSERT INTO {table} VALUES {values}")

        with connection.closing_cursor() as cursor:
            cursor.execute(f"SELECT id, $rowtime AS ts FROM {table}")
            stamps: dict[object, datetime] = {}
            for row in cursor.fetchall():
                row_id, stamp = row[0], row[1]  # type: ignore[index]
                # $rowtime is TIMESTAMP_LTZ, decoded as an aware UTC datetime.
                assert isinstance(stamp, datetime) and stamp.tzinfo is not None, row
                stamps[row_id] = stamp
        a_latest = max(stamps[i] for i in BATCH_A_IDS)
        b_earliest = min(stamps[i] for i in BATCH_B_IDS)
        # Two ms at least, so the cut still falls strictly between the batches once floored to ms.
        assert b_earliest - a_latest >= timedelta(milliseconds=2), stamps
        yield table, a_latest + (b_earliest - a_latest) / 2
    finally:
        with connection.closing_cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {table}")


@pytest.fixture(scope="module")
def single_partition_two_batch_table(
    connection: Connection, filtered_username: str, worker_id: str
) -> Generator[str, None, None]:
    """A one-partition table written in two separate snapshot INSERTs, batch A then batch B. Batch
    A occupies offsets 0-2 of partition 0, so a start at offset 3 reads exactly batch B, whether
    offset 3 is B's first row or A's transaction commit marker."""
    table = f"pytest_one_partition_{filtered_username}_{worker_id}_{uuid4().hex[:8]}"
    with connection.closing_cursor() as cursor:
        cursor.execute(f"CREATE TABLE {table} (id INT) DISTRIBUTED INTO 1 BUCKETS")
    try:
        for ids in (BATCH_A_IDS, BATCH_B_IDS):
            with connection.closing_cursor() as cursor:
                values = ", ".join(f"({i})" for i in ids)
                cursor.execute(f"INSERT INTO {table} VALUES {values}")
        yield table
    finally:
        with connection.closing_cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {table}")


FIXTURE_C1_VALUES = list(range(1, 11))
"""The session fixture table's c1 column (see conftest's populated_table_connection)."""


def _read_until(cursor: Cursor, expected: list[int], why_not: str) -> None:
    """Read an unbounded streaming SELECT of one int column until exactly `expected` (sorted) has
    arrived; on timeout, fail with `why_not` and what was read."""
    rows: list = []

    # Can't forward ctx: fetchmany() takes none. Its reads are non-blocking, though.
    def read_everything(_ctx) -> list | None:
        rows.extend(cursor.fetchmany(100))
        values = sorted(row[0] for row in rows)  # type: ignore[index]
        return values if values == expected else None

    poll_until(
        read_everything,
        timeout=BOUNDED_SCAN_COMPLETION_TIMEOUT_SECS,
        on_timeout=lambda: OperationalError(f"read only {rows}: {why_not}"),
    )


class _AwaitingFse2433(Exception):
    """The FSE-2433 canary's expected failure, raised only for the submission error the unfixed
    server gives. Its xfail marker names just this, so any other error, including an
    OperationalError after a successful submission, fails the test for real."""


def _execute_unless_rejected(cursor: Cursor, sql: str, properties: dict) -> bool:
    """Execute a statement with a half-pair of raw scan properties, returning whether the server
    accepted it (False: it rejected them).

    Today Confluent Cloud accepts every half-pair and silently mishandles it, which is what the
    callers then pin. FSE-2433 adds server-side validation that rejects them instead. Either
    answer justifies StatementProperties refusing the combination at construction, so either
    passes, and the server fix doesn't turn these tests red. A rejection counts only if its error
    names a property that was sent and isn't a source-creation failure. Naming the option alone
    proves nothing: Flink's "Unable to create a source for reading table ..." (and other
    planning errors) print every table option, the sent one included, so an unrelated failure
    would pass as a rejection and the behaviour under test would go unchecked. Anything else
    (an exhausted pool, say) is re-raised too."""
    try:
        cursor.execute(sql, timeout=120, properties=properties)
    except OperationalError as e:
        message = str(e)
        # The statement option is "sql.tables.scan.x"; the server names it as "scan.x".
        names_sent_option = any(key.removeprefix("sql.tables.") in message for key in properties)
        if not names_sent_option or "Unable to create a source" in message:
            raise
        return False
    return True


class TestCursor:
    def test_cursor_metadata(self, cursor: Cursor):
        # 'Cursor.execute' defaults to snapshot queries
        cursor.execute(SINGLE_COLUMN_QUERY)

        assert cursor._statement is not None
        assert cursor._statement.is_bounded is True
        # A query is ready as soon as its status carries traits (#357), so execute() may
        # return it PENDING or RUNNING; this fast one may also have COMPLETED by then.
        assert cursor._statement.phase in (*QUERY_RETURN_PHASES, Phase.COMPLETED)
        assert cursor._statement.name is not None
        assert cursor._statement.sql_kind == "SELECT"
        assert cursor._statement.is_append_only is True
        assert cursor._statement.description is not None
        assert len(cursor._statement.description) == 1
        assert cursor._statement.description[0][0] == "answer"

    def test_cursor_execute_and_find_with_label(self, cursor: Cursor, connection: Connection):
        """Test over submitting and finding statements via end-user-provided label."""
        label = f"test-label-{uuid4()}"
        name = f"test-statement-{uuid4()}".lower()
        cursor.execute(SINGLE_COLUMN_QUERY, statement_name=name, statement_labels=[label])

        statement = cursor._statement
        assert statement is not None
        assert label in statement.end_user_labels

        # Should be able to list statements by label and find it.
        statements = connection.list_statements(label=label)

        # Should find the statement with same name by its label being present.
        # Should have found exactly one.
        assert len(statements) == 1
        assert statements[0].name == statement.name

        # But not find any statements if we filter by a different label.
        statements = connection.list_statements(label="some_other_label")
        assert all(s.name != statement.name for s in statements)

        # Cleanup.
        connection.delete_statement(statement)

    def test_cursor_execute_and_find_with_name_contains(
        self, cursor: Cursor, connection: Connection
    ):
        """Prove the server-side `statement_name_search_query` substring filter works end-to-end.

        Submits a statement whose name embeds a unique token, then confirms `name_contains`:
          * finds it by a unique substring of the name,
          * is case-sensitive (an upper-cased prefix matches nothing), and
          * returns nothing for an unrelated token.
        The case-sensitivity assertion guards the discovered server semantics -- and would also
        fail loudly if list_statements ever stopped sending the required `time_ordered=true`,
        since without it the server ignores the search term and returns every statement."""
        token = uuid4().hex
        prefix = "test-name-contains"
        name = f"{prefix}-{token}".lower()
        cursor.execute(SINGLE_COLUMN_QUERY, statement_name=name)

        statement = cursor._statement
        assert statement is not None
        assert statement.name == name

        # A substring unique to this statement's name finds it server-side.
        statements = connection.list_statements(name_contains=token)
        assert [s.name for s in statements] == [name]

        # Matching is case-sensitive: the upper-cased prefix matches nothing (the real name is
        # lower-cased). If time_ordered=true were dropped, the server would ignore the search
        # term and return every statement -- this assertion would then fail.
        statements = connection.list_statements(name_contains=prefix.upper())
        assert all(s.name != name for s in statements)

        # An unrelated token matches nothing -- the server, not the client, did the filtering.
        statements = connection.list_statements(name_contains=uuid4().hex)
        assert all(s.name != name for s in statements)

        # Cleanup.
        connection.delete_statement(statement)

    def test_cursor_execute_with_multiple_labels(self, cursor: Cursor, connection: Connection):
        """Test submitting statement with multiple labels and verifying all are present."""
        label1 = f"test-label-1-{uuid4()}"
        label2 = f"test-label-2-{uuid4()}"
        label3 = f"test-label-3-{uuid4()}"
        name = f"test-statement-{uuid4()}".lower()

        cursor.execute(
            SINGLE_COLUMN_QUERY, statement_name=name, statement_labels=[label1, label2, label3]
        )

        statement = cursor._statement
        assert statement is not None

        # Verify all labels are present in the statement
        assert label1 in statement.end_user_labels
        assert label2 in statement.end_user_labels
        assert label3 in statement.end_user_labels
        assert len(statement.end_user_labels) == 3

        # Should be able to list statements by any of the labels
        for label in [label1, label2, label3]:
            statements = connection.list_statements(label=label)
            assert any(s.name == statement.name for s in statements), (
                f"Statement should be findable by label {label}"
            )

        # Cleanup
        connection.delete_statement(statement)

    def test_hidden_label_usage(self, cursor: Cursor, connection: Connection):
        """Test using the HIDDEN_LABEL constant."""
        custom_label = f"custom-{uuid4()}"
        name = f"test-statement-{uuid4()}".lower()

        cursor.execute(
            SINGLE_COLUMN_QUERY, statement_name=name, statement_labels=[HIDDEN_LABEL, custom_label]
        )

        statement = cursor._statement
        assert statement is not None

        # Verify both labels are present (HIDDEN_LABEL should have prefix stripped)
        assert "hidden" in statement.end_user_labels  # HIDDEN_LABEL has prefix stripped
        assert custom_label in statement.end_user_labels

        # Should be findable by custom label
        statements = connection.list_statements(label=custom_label)
        assert any(s.name == statement.name for s in statements)

        # Should also be findable by "hidden" label. But default
        # (Confluent Cloud UI filters out statements with "hidden" label,
        # so this is more for testing the label handling)
        statements = connection.list_statements(label="hidden")
        assert any(s.name == statement.name for s in statements)

        # Cleanup
        connection.delete_statement(statement)

    def test_cursor_execute_with_statement_properties(
        self, populated_table_connection: Connection, test_table_name: str
    ):
        """Test that a StatementProperties is accepted and persisted in the Statement.

        Verifies that:
        1. cursor.execute() accepts a StatementProperties for its properties parameter
        2. The statement executes successfully with those properties
        3. The returned Statement object contains the provided properties, with the timedelta
           rendered to the Flink duration string the server echoes back ("100 ms")
        4. Results can be fetched from the statement
        """
        cursor = populated_table_connection.cursor()
        cursor.execute(
            f"SELECT * FROM {test_table_name}",
            properties=StatementProperties(state_ttl=timedelta(milliseconds=100)),
        )

        # Verify statement was created and is ready. A query is ready as soon as its status
        # carries traits (#357), so this isn't pinned to COMPLETED.
        statement = cursor._statement
        assert statement is not None
        assert statement.phase in (*QUERY_RETURN_PHASES, Phase.COMPLETED)
        assert statement.name is not None

        # Verify the property is present in the statement properties
        assert statement.properties["sql.state-ttl"] == "100 ms"

        # Verify we can fetch results
        row = cursor.fetchone()
        assert row is not None  # Test table is populated

    @pytest.mark.slow
    @pytest.mark.parametrize(
        "make_properties",
        [
            pytest.param(
                lambda: StatementProperties(scan_bounded_mode=ScanBoundedMode.LATEST_OFFSET),
                id="latest-offset",
            ),
            # Start at epoch 0 (a raw int: every row) and end a minute from now (an aware datetime:
            # after every row, clock skew included). Both timestamp fields go over the wire.
            pytest.param(
                lambda: StatementProperties(
                    scan_startup_mode=ScanStartupMode.TIMESTAMP,
                    scan_startup_timestamp_millis=0,
                    scan_bounded_mode=ScanBoundedMode.TIMESTAMP,
                    scan_bounded_timestamp_millis=datetime.now(UTC) + timedelta(minutes=1),
                ),
                id="timestamp",
            ),
        ],
    )
    def test_scan_bounded_mode_makes_streaming_scan_finite(
        self,
        populated_table_connection: Connection,
        test_table_name: str,
        populated_table_rowcount: int,
        make_properties,
    ):
        """StatementProperties.scan_bounded_mode bounds a streaming table scan (#357).

        The same streaming SELECT without the property is unbounded: see
        test_streaming_append_only_cursor, which asserts `is_bounded is False` over this table.
        With it, the server echoes every property back as sent, reports the statement bounded, a
        streaming fetchall() (refused for an unbounded statement) returns exactly the fixture's
        rows, and the statement runs to COMPLETED on its own.
        """
        properties: StatementProperties = make_properties()
        cursor = populated_table_connection.streaming_cursor()
        try:
            cursor.execute(f"SELECT c1 FROM {test_table_name}", properties=properties)
            statement = cursor.statement
            assert statement is not None
            for key, value in properties.to_properties_dict().items():
                assert statement.properties[key] == str(value)
            assert statement.is_bounded is True
            assert statement.is_append_only is True

            rows = cursor.fetchall()
            values = sorted(row[0] for row in rows)  # type: ignore[index]
            assert values == list(range(1, populated_table_rowcount + 1))

            def completed(ctx) -> Statement | None:
                # Forward the wait's ctx so each status GET (and its retries) stays inside the
                # poll's deadline; the public get_statement() takes no ctx.
                refreshed = populated_table_connection._statements.get(statement.name, ctx=ctx)
                if refreshed.phase is Phase.FAILED:
                    raise OperationalError(f"bounded scan FAILED: {refreshed.status.get('detail')}")
                return refreshed if refreshed.phase is Phase.COMPLETED else None

            poll_until(
                completed,
                timeout=BOUNDED_SCAN_COMPLETION_TIMEOUT_SECS,
                on_timeout=lambda: OperationalError(
                    f"bounded streaming scan {statement.name} not COMPLETED within "
                    f"{BOUNDED_SCAN_COMPLETION_TIMEOUT_SECS}s"
                ),
            )
        finally:
            # Reap it either way before the session-scoped table fixture drops the table.
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    @pytest.mark.parametrize(
        ("mode", "cut_with", "expected_ids"),
        [
            pytest.param(STREAMING, "startup", BATCH_B_IDS, id="streaming-startup-after-cut"),
            pytest.param(STREAMING, "bounded", BATCH_A_IDS, id="streaming-bounded-before-cut"),
            # Snapshot queries read the whole table: the cut is silently ignored, so the typed
            # fields are refused and the options are sent as a raw dict to pin that.
            pytest.param(SNAPSHOT, "startup", BATCH_A_IDS + BATCH_B_IDS, id="snapshot-startup"),
            pytest.param(SNAPSHOT, "bounded", BATCH_A_IDS + BATCH_B_IDS, id="snapshot-bounded"),
        ],
    )
    def test_scan_timestamp_cuts_streaming_scans_only(
        self,
        connection: Connection,
        two_batch_table: tuple[str, datetime],
        mode: ExecutionMode,
        cut_with: str,
        expected_ids: list[int],
    ):
        """The `*.timestamp-millis` fields cut a streaming scan where they say, and are silently
        ignored by a snapshot one (#357). Over a table written in two batches, a streaming start at
        the cut sees only the later batch, and a streaming end at the cut only the earlier one. A
        snapshot query sees both batches either way, as it does for the same options in a table
        hint, which is why StatementProperties refuses scan fields for a snapshot statement: the
        snapshot cases check that refusal, then send the same options as a raw dict (unchecked) to
        pin the server's silent ignoring. (The startup cases are also bounded at the latest offset,
        so streaming finishes and fetchall() works.)"""
        table, cut = two_batch_table
        if cut_with == "startup":
            properties = StatementProperties(
                scan_startup_mode=ScanStartupMode.TIMESTAMP,
                scan_startup_timestamp_millis=cut,
                scan_bounded_mode=ScanBoundedMode.LATEST_OFFSET,
            )
        else:
            properties = StatementProperties(
                scan_bounded_mode=ScanBoundedMode.TIMESTAMP, scan_bounded_timestamp_millis=cut
            )

        cursor = connection.cursor(mode=mode)
        try:
            sent: StatementProperties | PropertiesDict = properties
            if mode.is_snapshot:
                with pytest.raises(InterfaceError, match="scan options are streaming-only"):
                    cursor.execute(f"SELECT id FROM {table}", timeout=120, properties=properties)
                with pytest.raises(InterfaceError, match="No statement has been executed yet"):
                    _ = cursor.statement  # refused before submission
                sent = properties.to_properties_dict()
            cursor.execute(f"SELECT id FROM {table}", timeout=120, properties=sent)
            statement = cursor.statement
            assert statement is not None
            assert statement.is_bounded is True
            ids = sorted(row[0] for row in cursor.fetchall())  # type: ignore[index]
            assert ids == sorted(expected_ids)
        finally:
            cursor.delete_statement()
            cursor.close()

    def test_scan_bounded_mode_specific_offsets_is_rejected(
        self, populated_table_connection: Connection, test_table_name: str
    ):
        """`specific-offsets` is valid in a table's own scan.bounded.mode, but the server rejects
        it as the statement option, which is why ScanBoundedMode leaves it out and
        StatementProperties refuses it as a raw str (#357). The typed refusal is checked first,
        then the same option goes as a raw dict to pin the server's rejection. It scans a real
        Confluent-native table (INFORMATION_SCHEMA reads start no Flink job, so they could skip
        the option). Submission fails, so this never waits on a compute pool."""
        with populated_table_connection.closing_streaming_cursor() as cursor:
            with pytest.raises(InterfaceError, match="isn't accepted as a statement option"):
                cursor.execute(
                    f"SELECT c1 FROM {test_table_name}",
                    properties=StatementProperties(scan_bounded_mode="specific-offsets"),
                )
            with pytest.raises(
                OperationalError,
                match=r"Invalid value for option 'sql\.tables\.scan\.bounded\.mode'",
            ):
                cursor.execute(
                    f"SELECT c1 FROM {test_table_name}",
                    properties={"sql.tables.scan.bounded.mode": "specific-offsets"},
                )

    @pytest.mark.slow
    def test_raw_scan_startup_timestamp_mode_without_timestamp_silently_reads_everything(
        self, populated_table_connection: Connection, test_table_name: str
    ):
        """Confluent Cloud accepts a `timestamp` startup mode with no startup timestamp: no error,
        no warning, nothing filled in, and the scan reads every row. That silent wrong answer is
        why StatementProperties rejects the combination at construction, and why the CHANGELOG
        counts that as breaking (#357). A raw dict bypasses the check, so the server answers for
        itself. It scans a real table: INFORMATION_SCHEMA reads start no Flink job.

        FSE-2433 makes the server reject the combination instead; that passes too (see
        _execute_unless_rejected)."""
        connection = populated_table_connection
        cursor = connection.streaming_cursor()
        try:
            if not _execute_unless_rejected(
                cursor,
                f"SELECT c1 FROM {test_table_name}",
                {"sql.tables.scan.startup.mode": "timestamp"},
            ):
                return
            statement = cursor.statement
            assert statement is not None
            assert statement.phase in QUERY_RETURN_PHASES
            assert statement.warnings == []
            # Echoed exactly as sent: the server fills in no startup timestamp of its own.
            assert "sql.tables.scan.startup.timestamp-millis" not in statement.properties

            _read_until(cursor, FIXTURE_C1_VALUES, "not every row")
        finally:
            # It runs forever: reap it before the session fixture drops the table.
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    def test_raw_scan_startup_timestamp_without_timestamp_mode_is_ignored(
        self, populated_table_connection: Connection, test_table_name: str
    ):
        """The converse of the test above: a startup timestamp with no `timestamp` startup mode.
        Starting an hour from now would read nothing; if every row arrives, the server silently
        ignored the timestamp. That is why StatementProperties requires the mode for it (#357).
        A raw dict bypasses that check. FSE-2433 makes the server reject it instead; that passes
        too."""
        an_hour_from_now = int((datetime.now(UTC) + timedelta(hours=1)).timestamp() * 1000)
        cursor = populated_table_connection.streaming_cursor()
        try:
            if not _execute_unless_rejected(
                cursor,
                f"SELECT c1 FROM {test_table_name}",
                {"sql.tables.scan.startup.timestamp-millis": str(an_hour_from_now)},
            ):
                return
            _read_until(cursor, FIXTURE_C1_VALUES, "was the future startup timestamp honoured?")
        finally:
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    def test_raw_scan_bounded_timestamp_without_timestamp_mode_is_ignored(
        self, populated_table_connection: Connection, test_table_name: str
    ):
        """The bounded converse: a bounded timestamp with no `timestamp` bounded mode leaves the
        scan unbounded, so the server silently ignored the timestamp. That is why
        StatementProperties requires the mode for it (#357). A raw dict bypasses that check.
        FSE-2433 is scoped to the startup options, but if its validation covers this one too, the
        server rejecting it passes as well."""
        cursor = populated_table_connection.streaming_cursor()
        try:
            if not _execute_unless_rejected(
                cursor,
                f"SELECT c1 FROM {test_table_name}",
                {"sql.tables.scan.bounded.timestamp-millis": "0"},
            ):
                return
            statement = cursor.statement
            assert statement is not None
            assert statement.is_bounded is False, "the bounded timestamp was honoured after all"
        finally:
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    @pytest.mark.xfail(
        strict=False,
        raises=_AwaitingFse2433,
        reason=(
            "FSE-2433: until Confluent Cloud's fix is deployed, statement-level specific-offsets "
            "never reach the source, and submission fails ('Unable to create a source'). XPASS "
            "means the fix is live where this ran: remove this xfail marker."
        ),
    )
    def test_scan_startup_specific_offsets_starts_where_it_says(
        self, connection: Connection, single_partition_two_batch_table: str
    ):
        """Canary for FSE-2433. StatementProperties.scan_startup_specific_offsets, sent in the
        topic-keyed form the fixed server reads (a Confluent-native table's topic has its name).
        From offset 3 of the one-partition table, a streaming scan reads exactly batch B.

        Before the fix, the statement fails with "Unable to create a source", which is the
        expected failure, raised as _AwaitingFse2433. execute() returns the statement still
        PENDING (#357), so that failure comes from execute() or from the first fetch. Any other
        error fails for real. After the fix, this XPASSes. If it reads the wrong rows instead,
        that's a real failure: the driver's wire form or the fix is wrong."""
        table = single_partition_two_batch_table
        cursor = connection.streaming_cursor()
        try:
            try:
                cursor.execute(
                    f"SELECT id FROM {table}",
                    timeout=120,
                    properties=StatementProperties(
                        scan_startup_mode=ScanStartupMode.SPECIFIC_OFFSETS,
                        scan_startup_specific_offsets={table: {0: 3}},
                        scan_bounded_mode=ScanBoundedMode.LATEST_OFFSET,
                    ),
                )
                ids = sorted(row[0] for row in cursor.fetchall())  # type: ignore[index]
            except OperationalError as e:
                if "Unable to create a source" not in str(e):
                    raise
                raise _AwaitingFse2433(str(e)) from e
            assert ids == BATCH_B_IDS
        finally:
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    def test_hint_scan_startup_specific_offsets_starts_where_it_says(
        self, connection: Connection, single_partition_two_batch_table: str
    ):
        """The same start as the FSE-2433 canary above, in a table hint, which works with or
        without the fix (its per-table value names no topic). From offset 3 of the one-partition
        table, a streaming scan reads exactly batch B. (Snapshot queries ignore scan positions, so
        this must stream.)"""
        hint = (
            "/*+ OPTIONS('scan.startup.mode'='specific-offsets', "
            "'scan.startup.specific-offsets'='partition:0,offset:3', "
            "'scan.bounded.mode'='latest-offset') */"
        )
        cursor = connection.streaming_cursor()
        try:
            cursor.execute(f"SELECT id FROM {single_partition_two_batch_table} {hint}", timeout=120)
            ids = sorted(row[0] for row in cursor.fetchall())  # type: ignore[index]
            assert ids == BATCH_B_IDS
        finally:
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    def test_raw_scan_startup_specific_offsets_without_mode_is_ignored(
        self, connection: Connection, single_partition_two_batch_table: str
    ):
        """Offsets with no `specific-offsets` startup mode. Honoured, a start at offset 3 of the
        one-partition table would read only batch B; if both batches arrive, the server silently
        ignored the offsets (#357), which is why StatementProperties requires the mode for them. (An
        in-range offset on purpose: an out-of-range one could be reset to earliest and read
        everything even if honoured. Topic-keyed, as the statement option is read.) FSE-2433
        makes the server reject it instead; that passes too."""
        table = single_partition_two_batch_table
        cursor = connection.streaming_cursor()
        try:
            if not _execute_unless_rejected(
                cursor,
                f"SELECT id FROM {table}",
                {"sql.tables.scan.startup.specific-offsets": f"topic:{table},partition:0,offset:3"},
            ):
                return
            _read_until(cursor, sorted(BATCH_A_IDS + BATCH_B_IDS), "were the offsets honoured?")
        finally:
            cursor.delete_statement()
            cursor.close()

    def test_local_time_zone_shifts_naive_timestamp(self, connection: Connection):
        """StatementProperties.local_time_zone changes how a naive TIMESTAMP is rendered.

        LOCALTIMESTAMP yields a plain TIMESTAMP (tz-naive) in the session's local time zone, so
        reading it under US Eastern vs US Central -- zones that always sit exactly one hour apart,
        DST transitions and all -- gives wall-clock values ~1h apart.

        The two queries run sequentially, so `eastern` is sampled before `central`: their naive
        difference is `1h - dt`, where `dt` is the real time that elapsed between the two
        server-side evaluations. We bracket both queries with a client-side clock and bound the skew
        by that measured elapsed (plus a small cushion for sub-second rounding), so a slow backend
        can stretch `dt` without failing a correct result.
        """

        def local_wall_clock(time_zone: str) -> datetime:
            cursor = connection.cursor()
            cursor.execute(
                "SELECT LOCALTIMESTAMP",
                properties=StatementProperties(local_time_zone=time_zone),
            )
            row = cursor.fetchone()
            assert row is not None
            value = row[0]  # type: ignore[index]
            # A plain TIMESTAMP, not TIMESTAMP_LTZ: naive, so the local time zone actually moves it.
            assert isinstance(value, datetime)
            assert value.tzinfo is None
            return value

        started = time.monotonic()
        eastern = local_wall_clock("America/New_York")
        central = local_wall_clock("America/Chicago")
        elapsed = timedelta(seconds=time.monotonic() - started)

        skew = abs((eastern - central) - timedelta(hours=1))
        assert skew <= elapsed + timedelta(seconds=1)

    def test_connection_local_time_zone_default_shifts_naive_timestamp(
        self, connection: Connection
    ):
        """Same round-trip as test_local_time_zone_shifts_naive_timestamp (#168), but driven by
        the connection-level `Connection.local_time_zone` default instead of a per-call
        `StatementProperties` -- exercises the connection-default layer in
        `Connection._build_statement_properties` end to end.

        `connection` is a session-scoped fixture shared with every other integration test, so the
        mutation is restored in a finally block rather than left set for later tests.
        """
        assert connection.local_time_zone is None

        def local_wall_clock(time_zone: str) -> datetime:
            connection.local_time_zone = time_zone
            cursor = connection.cursor()
            cursor.execute("SELECT LOCALTIMESTAMP")
            row = cursor.fetchone()
            assert row is not None
            value = row[0]  # type: ignore[index]
            assert isinstance(value, datetime)
            assert value.tzinfo is None
            return value

        try:
            started = time.monotonic()
            eastern = local_wall_clock("America/New_York")
            central = local_wall_clock("America/Chicago")
            elapsed = timedelta(seconds=time.monotonic() - started)

            skew = abs((eastern - central) - timedelta(hours=1))
            assert skew <= elapsed + timedelta(seconds=1)
        finally:
            connection.local_time_zone = None

    def test_cursor_description_raises_if_closed(self, cursor: Cursor):
        cursor.close()
        with pytest.raises(InterfaceError, match="Cursor is closed"):
            _ = cursor.description

    def test_cursor_description_none_if_no_statement(self, cursor: Cursor):
        assert cursor.description is None

    def test_cursor_description_after_execution(self, cursor: Cursor):
        cursor.execute(SINGLE_COLUMN_QUERY)
        description = cursor.description
        assert description is not None
        assert len(description) == 1
        assert description[0][0] == "answer"
        assert description[0][1] == "INTEGER"
        # display_size, internal_size, precision, scale are all None
        for idx in range(2, 6):
            assert description[0][idx] is None
        # null_ok is False
        assert description[0][6] is False

    def test_unbounded_query_with_finite_statement(self, cursor: Cursor):
        # Cursor fixture factory provides snapshot (bounded) cursors by default.
        assert cursor._execution_mode.is_snapshot is True

        cursor.execute(SINGLE_COLUMN_QUERY)

        assert cursor.statement.is_bounded is True

    @pytest.mark.slow
    def test_windowed_aggregation_missing_window_start_reports_warning(
        self, populated_table_connection: Connection, test_table_name: str
    ):
        """A tumbling-window aggregation that groups only by `window_end` (omitting
        `window_start`) isn't recognized by Flink as a proper windowed aggregation --
        it degrades into a continuously-updating, unbounded-state aggregation instead.
        Confluent's own docs document this exact query shape as producing a
        MISSING_WINDOW_START_END statement warning:
        https://docs.confluent.io/cloud/current/flink/how-to-guides/resolve-common-query-problems.html

        `$rowtime` is the implicit, watermarked event-time system column present on every
        Confluent Cloud Flink table backed by a Kafka topic, so no extra watermark setup is
        needed on top of the existing test table fixture.

        The advisor evaluates the statement at submission time -- Confluent's own docs show
        the warning already present in the `confluent flink statement create` output -- so
        execute()'s own internal readiness polling (which runs before it returns) is expected
        to have already picked it up. No separate re-fetch of the statement should be needed.
        """
        cursor = populated_table_connection.streaming_cursor()
        try:
            cursor.execute(
                f"""
                SELECT window_end, COUNT(*) as `cnt`
                FROM TABLE(
                    TUMBLE(TABLE {test_table_name}, DESCRIPTOR($rowtime), INTERVAL '10' MINUTES)
                )
                GROUP BY window_end
                """
            )

            warnings: list[StatementWarning] = cursor.warnings
            assert any(w.reason == "MISSING_WINDOW_START_END" for w in warnings), (
                f"Expected a MISSING_WINDOW_START_END warning, got: {warnings}"
            )
        finally:
            # Reap the unbounded statement before the session-scoped table fixture drops the
            # table out from under it.
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    def test_streaming_append_only_cursor(
        self, populated_table_connection: Connection, test_table_name: str
    ):
        # For an actual unbounded query, we need to use an actual table that comes from
        # a kafka topic.
        cursor = populated_table_connection.streaming_cursor()
        try:
            # Will be an append-only unbounded query
            cursor.execute(f"SELECT * FROM {test_table_name}")
            statement = cursor.statement
            assert statement is not None
            assert statement.is_bounded is False
            assert statement.is_append_only is True
            assert statement.phase in QUERY_RETURN_PHASES

            rows = []
            max_wait_iterations = 30  # Wait up to 30 seconds
            wait_iterations = 0
            while cursor.may_have_results and wait_iterations < max_wait_iterations:
                rows = cursor.fetchmany(10)
                if rows:
                    break
                time.sleep(1)
                wait_iterations += 1

            assert len(rows) > 0, "Expected to fetch some rows from the streaming query."
        finally:
            # Reap the unbounded statement before the session-scoped table fixture drops the
            # table out from under it. Deleting inherently stops a RUNNING statement. TODO need
            # a more explicit way to differentiate between stopping and deleting a running
            # statement, but that's for a different test.
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    def test_streaming_changelog_cursor(
        self,
        populated_table_connection: Connection,
        test_table_name: str,
        populated_table_rowcount: int,
    ):
        cursor = populated_table_connection.streaming_cursor()
        try:
            # Will be a retractable changelog unbounded query. It will emit an INSERT
            # result set changelog row when the first message is observed, initial count of 1,
            # then repeatedly revise that single row with UPDATE_BEFORE and UPDATE_AFTER pairs.

            # The final observed count will be the last UPDATE_AFTER row's count value.

            cursor.execute(f"SELECT count(*) as `count` FROM {test_table_name}")
            statement = cursor.statement
            assert statement is not None
            assert statement.is_bounded is False
            assert statement.is_append_only is False
            assert statement.phase in QUERY_RETURN_PHASES

            max_wait_iterations = 20  # Do up to this many iterations of fetchmany() loop.
            wait_iterations = 0

            the_count = 0

            had_insert = False
            had_update_before = False
            had_update_after = False

            # Keep consuming until we observe the expected final count.
            while cursor.may_have_results and wait_iterations < max_wait_iterations:
                # Will return a batch of up to 10 rows, where each row is a tuple of
                # (operation, data), where operation is one of Op.INSERT, Op.UPDATE_BEFORE,
                # Op.UPDATE_AFTER, and data is the row data for that operation.

                # If no rows are currently available, will return an empty list, but
                # may_have_results will still be True, so we can keep trying until we get rows.
                rows = cursor.fetchmany(10)

                # Process each row in the batch
                for op_and_row in rows:
                    op, row = op_and_row
                    if op == Op.INSERT:
                        had_insert = True
                        the_count = row[0]  # type: ignore[index]
                    elif op == Op.UPDATE_BEFORE:
                        had_update_before = True
                        # Will come in pairs with UPDATE_AFTER, so we don't need to do anything
                        # with the count here.
                    elif op == Op.UPDATE_AFTER:
                        had_update_after = True
                        # Update the count.
                        the_count = row[0]  # type: ignore[index]

                    # {test_table_name} is populated with a total of populated_table_rowcount
                    # rows by the test fixture.
                    if the_count == populated_table_rowcount:
                        break

                # Break outer loop if we found the expected count.
                # (A real client of a streaming query will probably want to loop forever,
                #  but we're just a test here.)
                if the_count == populated_table_rowcount:
                    break

                wait_iterations += 1

            assert had_insert, "Expected to observe an INSERT changelog operation."
            assert had_update_before, "Expected to observe an UPDATE_BEFORE changelog operation."
            assert had_update_after, "Expected to observe an UPDATE_AFTER changelog operation."
            assert the_count == populated_table_rowcount, (
                f"Expected final count to be {populated_table_rowcount}, got {the_count}."
            )
        finally:
            # Reap the unbounded statement before the session-scoped table fixture drops the
            # table out from under it. Deleting inherently stops a RUNNING statement. TODO need
            # a more explicit way to differentiate between stopping and deleting a running
            # statement, but that's for a different test.
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    def test_streaming_cursor_fetchall_raises(
        self, populated_table_connection: Connection, test_table_name: str
    ):
        """Prove that if we try to call fetchall() on an unbounded streaming statement, we get an
        error instead of hanging indefinitely."""
        cursor = populated_table_connection.streaming_cursor()
        try:
            cursor.execute(f"SELECT * FROM {test_table_name}")
            statement = cursor.statement
            assert statement is not None
            assert statement.is_bounded is False
            assert statement.phase in QUERY_RETURN_PHASES

            with pytest.raises(
                NotSupportedError,
                match=re.escape("Cannot call fetchall() on an unbounded streaming statement"),
            ):
                cursor.fetchall()
        finally:
            # Reap the unbounded statement before the session-scoped table fixture drops the
            # table out from under it.
            cursor.delete_statement()
            cursor.close()

    def test_cursor_description_connection_closed_raises(
        self,
        single_test_connection: Connection,
    ):
        # Test that asking for a description when the connection is closed raises an error
        cursor = single_test_connection.cursor()
        single_test_connection.close()
        with pytest.raises(InterfaceError, match="Connection is closed"):
            _ = cursor.description

    def test_cursor_description_cursor_closed_raises(self, connection):
        # Test that asking for a description when the cursor is closed raises an error
        cursor = connection.cursor()
        cursor.execute(SINGLE_COLUMN_QUERY)
        cursor.close()
        with pytest.raises(InterfaceError, match="Cursor is closed"):
            _ = cursor.description

    def test_cursor_no_statement_executed_returns_none_description(self, cursor):
        # Test that asking for a description when no statement has been executed returns None
        assert cursor.description is None

    def test_execute_after_close_raises(self, cursor):
        cursor.close()
        with pytest.raises(InterfaceError, match="Cursor is closed"):
            cursor.execute(SINGLE_COLUMN_QUERY)

    def test_delete_statement_succeeds(self, cursor, connection, mocker):
        cursor.execute(SINGLE_COLUMN_QUERY)
        statement_name = cursor._statement.name
        connection_delete_statement_spy = mocker.spy(connection, "delete_statement")

        # Delete the statement via the cursor
        cursor.delete_statement()

        # ... should cascade through to the connection
        connection_delete_statement_spy.assert_called_once_with(statement_name)

        # After deletion, the cursor's statement should remain, but smell deleted
        assert cursor._statement is not None
        assert cursor._statement.is_deleted

    def test_delete_statement_no_statement_happy(self, cursor):
        # No exception should be raised if no statement was executed.
        cursor.delete_statement()

    def test_delete_statement_cursor_closed_raises(self, cursor):
        cursor.close()
        with pytest.raises(InterfaceError, match="Cursor is closed"):
            cursor.delete_statement()

    def test_delete_statement_twice_is_noop(self, cursor):
        cursor.execute(SINGLE_COLUMN_QUERY)
        cursor.delete_statement()
        cursor.delete_statement()
        assert cursor._statement.is_deleted

    @pytest.mark.slow
    def test_streaming_ddl_create_table_completes(self, connection: Connection):
        """Test that executing CREATE TABLE in streaming mode waits for completion.

        This validates the fix for streaming DDL statements: pure DDL statements
        (like CREATE TABLE) in streaming mode should wait for the statement to
        reach a terminal phase (COMPLETED) before returning to the caller, not
        just return when RUNNING.

        After the CREATE TABLE completes, the table should be immediately usable.
        """
        # Create a unique table name for this test (use underscores instead of hyphens)
        table_name = f"test_streaming_ddl_{uuid4().hex[:8]}"

        # Create the table using streaming cursor mode
        # This should wait for the statement to reach COMPLETED phase
        cursor = connection.streaming_cursor()
        try:
            cursor.execute(f"CREATE TABLE {table_name} (id INT, name STRING)")
            statement = cursor.statement
            assert statement is not None

            # Verify the statement has completed (not just RUNNING)
            assert statement.phase == Phase.COMPLETED
            assert statement.is_pure_ddl is True

            # Verify the table exists and is usable by querying it
            with connection.closing_cursor() as verify_cursor:
                verify_cursor.execute(f"SELECT COUNT(*) as row_count FROM {table_name}")
                results = verify_cursor.fetchall()
                assert len(results) == 1  # Should have one row with count
        finally:
            # cursor.close() reaps the COMPLETED CREATE statement (terminal => deletable), so no
            # explicit delete_statement is needed here.
            cursor.close()
            with connection.closing_cursor() as drop_cursor:
                drop_cursor.execute(f"DROP TABLE IF EXISTS {table_name}")


class TestCursorParameterInterpolation:
    def test_interpolate_with_parameters(
        self, populated_table_connection: Connection, test_table_name: str, database: str
    ):
        with populated_table_connection.closing_cursor(as_dict=True) as cursor:
            # Query the system catalog about the test table, using parameters
            cursor.execute(
                """
                SELECT TABLE_NAME, TABLE_SCHEMA
                FROM `INFORMATION_SCHEMA`.`TABLES`
                WHERE TABLE_NAME = %s AND TABLE_SCHEMA = %s
                """,
                (test_table_name, database),
            )

            results = cursor.fetchall()
            assert len(results) == 1
            row = results[0]
            assert row["TABLE_NAME"] == test_table_name  # type: ignore[index]
            assert row["TABLE_SCHEMA"] == database  # type: ignore[index]


class _SinkAggregationTestBase:
    """Helpers shared by the sink-DDL aggregation changelog tests. Deliberately not a Test* class,
    so pytest does not collect it; each subclass is its own loadscope unit."""

    @staticmethod
    def _insert_person(connection: Connection, people_table: str, name: str, age: int) -> None:
        """Insert one (name, age) fact row as a bounded statement (completes immediately)."""
        with connection.closing_cursor() as cur:
            cur.execute(f"INSERT INTO {people_table} VALUES (%s, %s)", (name, age))

    @staticmethod
    def _insert_categorized_person(
        connection: Connection, people_table: str, name: str, category: str, age: int
    ) -> None:
        """Insert one (name, category, age) fact row as a bounded statement."""
        with connection.closing_cursor() as cur:
            cur.execute(f"INSERT INTO {people_table} VALUES (%s, %s, %s)", (name, category, age))

    @staticmethod
    def _wait_for_snapshot(cursor, compressor, predicate, *, max_iterations=60, sleep_secs=1.0):
        """Poll get_current_snapshot() until predicate(snapshot) holds, returning that snapshot.

        Fails the test if the predicate is never satisfied (or the statement stops) within
        max_iterations.
        """
        last_snapshot = None
        for _ in range(max_iterations):
            if not cursor.may_have_results:
                break
            last_snapshot = compressor.get_current_snapshot()
            if predicate(last_snapshot):
                return last_snapshot
            time.sleep(sleep_secs)
        pytest.fail(
            f"Snapshot predicate not satisfied within {max_iterations} iterations; "
            f"last snapshot was {last_snapshot!r}"
        )


class TestChangelogCompressorUpsertColumns:
    """Changelog compressor tests over a keyed (upsert_columns known) and keyless source."""

    @staticmethod
    def get_even_odd(row, as_dict: bool):
        """Common utility shared between test_changelog_compressor_with_upsert_columns and
        test_changelog_compressor_get_current_snapshot_with_upsert_columns"""
        return row["even_odd"] if as_dict else row[0]  # type: ignore[index]

    @staticmethod
    def get_count(row, as_dict: bool):
        """Common utility ..."""
        return row["cnt"] if as_dict else row[1]  # type: ignore[index]

    @staticmethod
    def make_expected(eo: int, cnt: int, as_dict: bool):
        """Common utility ..."""
        return {"even_odd": eo, "cnt": cnt} if as_dict else (eo, cnt)

    @pytest.mark.slow
    @pytest.mark.parametrize("as_dict", [False, True])
    def test_changelog_compressor_snapshots_generator_with_upsert_columns(
        self,
        populated_table_connection: Connection,
        test_table_name: str,
        as_dict: bool,
    ):
        """Test changelog compressor + snapshots() generator with a GROUP BY query that has
        upsert columns.

        The query will ultimately produce two rows:
        - (0, 5) or {"even_odd": 0, "cnt": 5} for even values (2, 4, 6, 8, 10)
        - (1, 5) or {"even_odd": 1, "cnt": 5} for odd values (1, 3, 5, 7, 9)

        The upsert column will be index 0 (even_odd), and snapshots() should
        progressively update the counts until reaching the final state of 5 and 5.

        Tests both tuple and dict result modes.
        """

        cursor = populated_table_connection.streaming_cursor(as_dict=as_dict)
        try:
            cursor.execute(
                f"SELECT c1 % 2 as even_odd, count(*) as cnt FROM {test_table_name} GROUP BY c1 % 2"
            )

            statement = cursor.statement

            assert statement is not None
            assert statement.is_bounded is False
            assert statement.is_append_only is False
            assert statement.phase in QUERY_RETURN_PHASES

            # Verify upsert columns trait
            assert statement.traits is not None
            assert statement.traits.upsert_columns == [0]

            # Create changelog compressor
            compressor = cursor.changelog_compressor()

            max_iterations = 20
            final_snapshot = None

            # Iterate over snapshots until we see the expected final state
            for iteration, snapshot in enumerate(compressor.snapshots()):
                # print(f"Iteration {iteration}: snapshot = {snapshot}")
                # Expect to have gotten between 0 and 2 rows in the snapshot, depending on how
                # far along we are in processing the changelog.
                assert len(snapshot) in (0, 1, 2), (
                    f"Expected snapshot to have 0, 1, or 2 rows, got {len(snapshot)}"
                )

                if len(snapshot) == 2:
                    # Sort by even_odd value for consistent ordering
                    snapshot_sorted = sorted(
                        snapshot, key=lambda row: self.get_even_odd(row, as_dict)
                    )

                    even_odd_0 = self.get_even_odd(snapshot_sorted[0], as_dict)
                    count_0 = self.get_count(snapshot_sorted[0], as_dict)
                    even_odd_1 = self.get_even_odd(snapshot_sorted[1], as_dict)
                    count_1 = self.get_count(snapshot_sorted[1], as_dict)

                    assert even_odd_0 == 0, "First row should be for even values (0)"
                    assert even_odd_1 == 1, "Second row should be for odd values (1)"

                    if count_0 == 5 and count_1 == 5:
                        final_snapshot = snapshot_sorted
                        break

                if iteration >= max_iterations - 1:
                    break
                time.sleep(1)

            assert final_snapshot is not None, (
                f"Expected to reach final state with counts (5, 5) within {max_iterations} "
                "iterations"
            )
            assert len(final_snapshot) == 2
            assert final_snapshot[0] == self.make_expected(0, 5, as_dict)
            assert final_snapshot[1] == self.make_expected(1, 5, as_dict)
        finally:
            # Reap the unbounded statement before the session-scoped table fixture drops the
            # table out from under it, and close the cursor to release the client-side reader.
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    @pytest.mark.parametrize("as_dict", [False, True])
    def test_changelog_compressor_get_current_snapshot_with_upsert_columns(
        self,
        populated_table_connection: Connection,
        test_table_name: str,
        as_dict: bool,
    ):
        """Test get_current_snapshot() method with a GROUP BY query that has upsert columns.

        This test demonstrates the alternative polling pattern using get_current_snapshot()
        instead of the snapshots() generator. This is useful for callers who need custom
        retry/wait logic or who want to control their own polling loop.

        The query will ultimately produce two rows:
        - (0, 5) or {"even_odd": 0, "cnt": 5} for even values (2, 4, 6, 8, 10)
        - (1, 5) or {"even_odd": 1, "cnt": 5} for odd values (1, 3, 5, 7, 9)

        Using get_current_snapshot(), we fetch snapshots in a custom loop until reaching
        the final state of counts (5, 5).

        Tests both tuple and dict result modes.
        """

        cursor = populated_table_connection.streaming_cursor(as_dict=as_dict)
        try:
            cursor.execute(
                f"SELECT c1 % 2 as even_odd, count(*) as cnt FROM {test_table_name} GROUP BY c1 % 2"
            )

            statement = cursor.statement

            assert statement is not None
            assert statement.is_bounded is False
            assert statement.is_append_only is False
            assert statement.phase in QUERY_RETURN_PHASES

            # Verify upsert columns trait
            assert statement.traits is not None
            assert statement.traits.upsert_columns == [0]

            # Create changelog compressor
            compressor = cursor.changelog_compressor()

            max_iterations = 20
            final_snapshot = None

            # Use custom polling loop with get_current_snapshot() instead of generator
            for _ in range(max_iterations):
                if not cursor.may_have_results:
                    break

                # Fetch current snapshot using get_current_snapshot() method
                snapshot = compressor.get_current_snapshot()

                # Expect to have gotten between 0 and 2 rows in the snapshot, depending on how
                # far along we are in processing the changelog.
                assert len(snapshot) in (0, 1, 2), (
                    f"Expected snapshot to have 0, 1, or 2 rows, got {len(snapshot)}"
                )

                if len(snapshot) == 2:
                    # Sort by even_odd value for consistent ordering
                    snapshot_sorted = sorted(
                        snapshot, key=lambda row: self.get_even_odd(row, as_dict)
                    )

                    even_odd_0 = self.get_even_odd(snapshot_sorted[0], as_dict)
                    count_0 = self.get_count(snapshot_sorted[0], as_dict)
                    even_odd_1 = self.get_even_odd(snapshot_sorted[1], as_dict)
                    count_1 = self.get_count(snapshot_sorted[1], as_dict)

                    assert even_odd_0 == 0, "First row should be for even values (0)"
                    assert even_odd_1 == 1, "Second row should be for odd values (1)"

                    if count_0 == 5 and count_1 == 5:
                        final_snapshot = snapshot_sorted
                        break

                # Custom wait logic - one of the main reasons to use get_current_snapshot()
                time.sleep(1)

            assert final_snapshot is not None, (
                f"Expected to reach final state with counts (5, 5) within {max_iterations} "
                "iterations"
            )
            assert len(final_snapshot) == 2
            assert final_snapshot[0] == self.make_expected(0, 5, as_dict)
            assert final_snapshot[1] == self.make_expected(1, 5, as_dict)
        finally:
            # Reap the unbounded statement before the session-scoped table fixture drops the
            # table out from under it, and close the cursor to release the client-side reader.
            cursor.delete_statement()
            cursor.close()

    @pytest.mark.slow
    @pytest.mark.parametrize("as_dict", [False, True])
    def test_changelog_compressor_without_upsert_columns(
        self,
        populated_table_connection: Connection,
        test_table_name: str,
        as_dict: bool,
    ):
        """Test changelog compressor + snapshots() generator with global aggregation query
        without upsert columns.

        The query will ultimately produce a single row:
        - (1, 10, 10) or {"min_val": 1, "max_val": 10, "cnt": 10}

        This tests NoUpsertColumnsCompressor which uses linear scan to find rows
        for UPDATE_BEFORE operations since there are no upsert columns to use as keys.

        Tests both tuple and dict result modes.
        """

        # Define accessors based on result mode
        def get_min(row):
            return row["min_val"] if as_dict else row[0]  # type: ignore[index]

        def get_max(row):
            return row["max_val"] if as_dict else row[1]  # type: ignore[index]

        def get_count(row):
            return row["cnt"] if as_dict else row[2]  # type: ignore[index]

        def make_expected(min_val, max_val, cnt):
            if as_dict:
                return {"min_val": min_val, "max_val": max_val, "cnt": cnt}
            else:
                return (min_val, max_val, cnt)

        cursor = populated_table_connection.streaming_cursor(as_dict=as_dict)
        try:
            cursor.execute(
                f"SELECT min(c1) as min_val, max(c1) as max_val, count(*) as cnt "
                f"FROM {test_table_name}"
            )

            statement = cursor.statement
            assert statement is not None
            assert statement.is_bounded is False
            assert statement.is_append_only is False
            assert statement.phase in QUERY_RETURN_PHASES

            # Verify NO upsert columns (global aggregation): the server reports these as None
            # or as an empty list, both of which select NoUpsertColumnsCompressor.
            assert statement.traits is not None
            assert not statement.traits.upsert_columns

            # Create changelog compressor
            compressor = cursor.changelog_compressor()

            max_iterations = 20
            final_snapshot = None

            # Iterate over snapshots until we see the expected final state
            for iteration, snapshot in enumerate(compressor.snapshots()):
                # A global aggregation converges to a single row, but under cross-partition
                # delivery skew an intermediate snapshot may transiently show 2 rows (issue
                # #184), so allow 0, 1, or 2 until it settles.
                assert len(snapshot) in (0, 1, 2), (
                    f"Expected snapshot to have 0, 1, or 2 rows, got {len(snapshot)}"
                )

                if len(snapshot) == 1:
                    row = snapshot[0]
                    min_val = get_min(row)
                    max_val = get_max(row)
                    cnt = get_count(row)

                    # Check if we've reached final state
                    if min_val == 1 and max_val == 10 and cnt == 10:
                        final_snapshot = snapshot
                        break

                if iteration >= max_iterations - 1:
                    break
                time.sleep(1)

            assert final_snapshot is not None, (
                f"Expected to reach final state (1, 10, 10) within {max_iterations} iterations"
            )
            assert len(final_snapshot) == 1
            assert final_snapshot[0] == make_expected(1, 10, 10)
        finally:
            # Reap the unbounded statement before the session-scoped table fixture drops the
            # table out from under it, and close the cursor to release the client-side reader.
            cursor.delete_statement()
            cursor.close()


class TestChangelogCompressorKeylessSinkGlobalAggregation(_SinkAggregationTestBase):
    """Global (ungrouped) aggregation sunk into a keyless retract table, read via the compressor."""

    @pytest.mark.slow
    def test_changelog_compressor_keyless_sink_global_aggregation(
        self,
        connection: Connection,
        filtered_username: str,
    ):
        """Issue #184: read a non-append-only global aggregation back out of a *keyless* sink.

        This is the real-world shape behind #184 (unlike the other compressor tests, which run
        the aggregation in the foreground SELECT itself). A background INSERT INTO job publishes
        a global SUM to a keyless (no PRIMARY KEY), multi-partition sink table; reading that sink
        back yields a changelog whose +I / -U / +U events can be delivered out of order across
        Kafka partitions. NoUpsertColumnsCompressor must still converge to the single correct row.

        Shape::

            people(name PK-not-enforced, age)   -- facts
            sum_ages_table(sum_ages)            -- keyless sink
            INSERT INTO sum_ages_table SELECT sum(age) FROM people   -- background streaming job

        Inserting two people drives the sink changelog +I(30) -> (-U(30), +U(42)), which the
        compressor must compress back down to a single row holding the total.
        """
        run_id = uuid4().hex[:8]
        people_table = f"pytest_people_{filtered_username}_{run_id}"
        sink_table = f"pytest_sum_ages_{filtered_username}_{run_id}"
        # Label every statement this test starts, so a hard crash still leaves them findable.
        label = f"pytest-issue184-{run_id}"

        read_cursor: Cursor | None = None
        insert_job: Statement | None = None
        try:
            # --- setup: two tables + the background aggregation pipeline ---
            connection.execute_snapshot_ddl(
                f"CREATE TABLE {people_table} "
                f"(name STRING NOT NULL PRIMARY KEY NOT ENFORCED, age INT NOT NULL)"
            )
            # A keyless sink can only accept the aggregation's update/delete changelog if it is
            # declared retract mode; DISTRIBUTED INTO N BUCKETS makes it the genuinely
            # multi-partition keyless topic whose cross-partition delivery skew #184 is about.
            connection.execute_snapshot_ddl(
                f"CREATE TABLE {sink_table} (sum_ages BIGINT NOT NULL) "
                f"DISTRIBUTED INTO 4 BUCKETS WITH ('changelog.mode' = 'retract')"
            )
            # execute_streaming_ddl blocks until the job is RUNNING, so the people rows inserted
            # below are guaranteed to be consumed regardless of the source's scan.startup.mode.
            insert_job = connection.execute_streaming_ddl(
                f"INSERT INTO {sink_table} (sum_ages) SELECT sum(age) FROM {people_table}",
                statement_labels=[label],
            )

            # --- read the keyless sink back as a changelog ---
            read_cursor = connection.streaming_cursor()
            read_cursor.execute(f"SELECT * FROM {sink_table}", statement_labels=[label])

            statement = read_cursor.statement
            assert statement is not None
            assert statement.is_bounded is False
            assert statement.is_append_only is False
            # A keyless sink has no upsert columns (reported as None or []) ->
            # NoUpsertColumnsCompressor, matching create_changelog_compressor()'s own check.
            assert statement.traits is not None
            assert not statement.traits.upsert_columns

            compressor = read_cursor.changelog_compressor()

            # 1) people is empty, so the sink starts empty: the compressor reports 0 rows.
            assert (
                self._wait_for_snapshot(read_cursor, compressor, lambda snap: len(snap) == 0) == []
            )

            # 2) Insert two people. The global SUM emits +I(30) then a retraction/update
            #    (-U(30), +U(42)) to the keyless sink as the aggregate changes.
            self._insert_person(connection, people_table, "alice", 30)
            self._insert_person(connection, people_table, "bob", 12)

            # 3) The compressor must converge to a single row holding the total (30 + 12).
            final = self._wait_for_snapshot(
                read_cursor, compressor, lambda snap: len(snap) == 1 and snap[0] == (42,)
            )
            assert final == [(42,)]
        finally:
            # Stop both streaming statements this test started (the reader and the pipeline)
            # before dropping the tables they touch -- a table can't be dropped while a job is
            # still writing to it. Each step is best-effort so one failure can't mask the rest.
            if read_cursor is not None:
                try:
                    read_cursor.delete_statement()
                except Exception as e:
                    logger.warning(f"Failed to delete read statement: {e}")
                read_cursor.close()
            if insert_job is not None:
                try:
                    connection.delete_statement(insert_job)
                except Exception as e:
                    logger.warning(f"Failed to delete pipeline statement {insert_job.name}: {e}")
            connection.execute_snapshot_ddl(f"DROP TABLE IF EXISTS {sink_table}")
            connection.execute_snapshot_ddl(f"DROP TABLE IF EXISTS {people_table}")


class TestChangelogCompressorKeylessSinkGroupedAggregation(_SinkAggregationTestBase):
    """Grouped aggregation sunk into a keyless retract table, read via the compressor."""

    @pytest.mark.slow
    def test_changelog_compressor_keyless_sink_grouped_aggregation(
        self,
        connection: Connection,
        filtered_username: str,
    ):
        """Issue #184, multi-row variant: a keyless GROUP BY sink with several live rows at once.

        This is the `customer_category_counts` shape from the original bug report: a per-group
        aggregation (still with NO PRIMARY KEY on the sink) published to a keyless, multi-partition
        retract topic. Different groups' rows -- and one group's own +I / -U / +U update cycle --
        can be delivered out of order across partitions, but NoUpsertColumnsCompressor must still
        converge to exactly one row per group holding that group's current sum.

        Shape::

            people(name PK-not-enforced, category, age)   -- facts
            category_sums(category, sum_ages)             -- keyless sink
            INSERT INTO category_sums SELECT category, sum(age) FROM people GROUP BY category

        Inserting into two categories -- with a second insert into one of them -- drives that
        group's +I -> (-U, +U) update while the other group stays put, converging to two rows.
        """
        run_id = uuid4().hex[:8]
        people_table = f"pytest_people_cat_{filtered_username}_{run_id}"
        sink_table = f"pytest_cat_sums_{filtered_username}_{run_id}"
        # Label every statement this test starts, so a hard crash still leaves them findable.
        label = f"pytest-issue184-grouped-{run_id}"

        read_cursor: Cursor | None = None
        insert_job: Statement | None = None
        try:
            # --- setup: two tables + the background per-group aggregation pipeline ---
            connection.execute_snapshot_ddl(
                f"CREATE TABLE {people_table} "
                f"(name STRING NOT NULL PRIMARY KEY NOT ENFORCED, "
                f"category STRING NOT NULL, age INT NOT NULL)"
            )
            # Keyless retract sink (no PRIMARY KEY even though the query groups by category);
            # DISTRIBUTED INTO N BUCKETS makes it the multi-partition topic #184 is about.
            connection.execute_snapshot_ddl(
                f"CREATE TABLE {sink_table} (category STRING NOT NULL, sum_ages BIGINT NOT NULL) "
                f"DISTRIBUTED INTO 4 BUCKETS WITH ('changelog.mode' = 'retract')"
            )
            # Blocks until RUNNING, so the people rows inserted below are guaranteed to be consumed.
            insert_job = connection.execute_streaming_ddl(
                f"INSERT INTO {sink_table} (category, sum_ages) "
                f"SELECT category, sum(age) FROM {people_table} GROUP BY category",
                statement_labels=[label],
            )

            # --- read the keyless sink back as a changelog ---
            read_cursor = connection.streaming_cursor()
            read_cursor.execute(f"SELECT * FROM {sink_table}", statement_labels=[label])

            statement = read_cursor.statement
            assert statement is not None
            assert statement.is_bounded is False
            assert statement.is_append_only is False
            # A keyless sink has no upsert columns (reported as None or []) even with a GROUP BY,
            # so this still exercises NoUpsertColumnsCompressor.
            assert statement.traits is not None
            assert not statement.traits.upsert_columns

            compressor = read_cursor.changelog_compressor()

            # 1) people is empty, so the sink starts empty: the compressor reports 0 rows.
            assert (
                self._wait_for_snapshot(read_cursor, compressor, lambda snap: len(snap) == 0) == []
            )

            # 2) Insert into two categories, then a second row into 'a'. Group 'a' emits
            #    +I('a', 30) then (-U('a', 30), +U('a', 42)); group 'b' stays a lone +I('b', 10).
            self._insert_categorized_person(connection, people_table, "alice", "a", 30)
            self._insert_categorized_person(connection, people_table, "bob", "b", 10)
            self._insert_categorized_person(connection, people_table, "carol", "a", 12)

            # 3) The compressor must converge to exactly one row per group: ('a', 42), ('b', 10).
            #    Keyless snapshot order is not meaningful, so assert by membership.
            final = self._wait_for_snapshot(
                read_cursor,
                compressor,
                lambda snap: len(snap) == 2 and ("a", 42) in snap and ("b", 10) in snap,
            )
            assert len(final) == 2
            assert ("a", 42) in final
            assert ("b", 10) in final
        finally:
            # Stop both streaming statements before dropping the tables they touch; best-effort.
            if read_cursor is not None:
                try:
                    read_cursor.delete_statement()
                except Exception as e:
                    logger.warning(f"Failed to delete read statement: {e}")
                read_cursor.close()
            if insert_job is not None:
                try:
                    connection.delete_statement(insert_job)
                except Exception as e:
                    logger.warning(f"Failed to delete pipeline statement {insert_job.name}: {e}")
            connection.execute_snapshot_ddl(f"DROP TABLE IF EXISTS {sink_table}")
            connection.execute_snapshot_ddl(f"DROP TABLE IF EXISTS {people_table}")


class TestChangelogCompressorKeyedSinkAggregation(_SinkAggregationTestBase):
    """Grouped aggregation sunk into a keyed upsert table, read via the changelog compressor."""

    @pytest.mark.slow
    def test_changelog_compressor_keyed_sink_grouped_aggregation(
        self,
        connection: Connection,
        filtered_username: str,
    ):
        """Issue #185: read a non-append-only grouped aggregation back out of a *keyed* sink.

        The keyed sibling of test_changelog_compressor_keyless_sink_grouped_aggregation (#184): a
        background INSERT INTO job publishes a per-category SUM to a sink table WITH a PRIMARY
        KEY, so the read-back changelog has upsert columns and is compressed by
        UpsertColumnsCompressor rather than NoUpsertColumnsCompressor.

        Unlike the keyless case, a key's own events stay ordered here (a key always hashes to the
        same partition), so this test can only *invite*, not force, the failure #185 fixes: two
        different categories' events (e.g. 'a's UPDATE_BEFORE and 'b's INSERT) landing in the same
        poll batch depends on real Kafka consumer/partition timing this test doesn't control, so
        it may or may not actually occur on any given run. This is a real-infrastructure sanity
        check that the ordinary keyed-aggregation path still works end to end, not a repro for the
        interleaving itself -- that's deterministically covered by
        TestUpsertColumnsCompressorIssue185 in the unit tests, which controls the exact event
        sequence.

        Shape::

            people(name PK-not-enforced, category, age)                    -- facts
            category_sums(category PRIMARY KEY NOT ENFORCED, sum_ages)      -- keyed sink
            INSERT INTO category_sums SELECT category, sum(age) FROM people GROUP BY category
        """
        run_id = uuid4().hex[:8]
        people_table = f"pytest_people_keyed_{filtered_username}_{run_id}"
        sink_table = f"pytest_cat_sums_keyed_{filtered_username}_{run_id}"
        # Label every statement this test starts, so a hard crash still leaves them findable.
        label = f"pytest-issue185-{run_id}"

        read_cursor: Cursor | None = None
        insert_job: Statement | None = None
        try:
            # --- setup: two tables + the background per-group aggregation pipeline ---
            connection.execute_snapshot_ddl(
                f"CREATE TABLE {people_table} "
                f"(name STRING NOT NULL PRIMARY KEY NOT ENFORCED, "
                f"category STRING NOT NULL, age INT NOT NULL)"
            )
            # A PRIMARY KEY on category makes this a keyed (upsert) sink -- unlike #184's keyless
            # sink -- while DISTRIBUTED INTO N BUCKETS still makes it genuinely multi-partition,
            # so different categories' changelog events *may* land in the same poll batch
            # (though, unlike the keyless case, this can't be forced -- see the docstring above).
            connection.execute_snapshot_ddl(
                f"CREATE TABLE {sink_table} "
                f"(category STRING NOT NULL PRIMARY KEY NOT ENFORCED, sum_ages BIGINT NOT NULL) "
                f"DISTRIBUTED INTO 4 BUCKETS"
            )
            # Blocks until RUNNING, so the people rows inserted below are guaranteed to be consumed.
            insert_job = connection.execute_streaming_ddl(
                f"INSERT INTO {sink_table} (category, sum_ages) "
                f"SELECT category, sum(age) FROM {people_table} GROUP BY category",
                statement_labels=[label],
            )

            # --- read the keyed sink back as a changelog ---
            read_cursor = connection.streaming_cursor()
            read_cursor.execute(f"SELECT * FROM {sink_table}", statement_labels=[label])

            statement = read_cursor.statement
            assert statement is not None
            assert statement.is_bounded is False
            assert statement.is_append_only is False
            # A keyed sink reports its PRIMARY KEY as upsert columns -> UpsertColumnsCompressor,
            # matching create_changelog_compressor()'s own check.
            assert statement.traits is not None
            assert statement.traits.upsert_columns == [0]

            compressor = read_cursor.changelog_compressor()

            # 1) people is empty, so the sink starts empty: the compressor reports 0 rows.
            assert (
                self._wait_for_snapshot(read_cursor, compressor, lambda snap: len(snap) == 0) == []
            )

            # 2) Insert into two categories, then a second row into 'a'. Category 'a' emits
            #    +I('a', 30) then (-U('a', 30), +U('a', 42)); category 'b' stays a lone +I('b', 10).
            self._insert_categorized_person(connection, people_table, "alice", "a", 30)
            self._insert_categorized_person(connection, people_table, "bob", "b", 10)
            self._insert_categorized_person(connection, people_table, "carol", "a", 12)

            # 3) The compressor must converge to exactly one row per category: ('a', 42), ('b', 10).
            #    Keyed snapshot order is not meaningful here, so assert by membership. A larger
            #    iteration budget gives the third insert's aggregate update room to propagate
            #    through a cold-started Cloud Flink job without flaking.
            final = self._wait_for_snapshot(
                read_cursor,
                compressor,
                lambda snap: len(snap) == 2 and ("a", 42) in snap and ("b", 10) in snap,
                max_iterations=60,
            )
            assert len(final) == 2
            assert ("a", 42) in final
            assert ("b", 10) in final
        finally:
            # Stop both streaming statements before dropping the tables they touch; best-effort.
            if read_cursor is not None:
                try:
                    read_cursor.delete_statement()
                except Exception as e:
                    logger.warning(f"Failed to delete read statement: {e}")
                read_cursor.close()
            if insert_job is not None:
                try:
                    connection.delete_statement(insert_job)
                except Exception as e:
                    logger.warning(f"Failed to delete pipeline statement {insert_job.name}: {e}")
            connection.execute_snapshot_ddl(f"DROP TABLE IF EXISTS {sink_table}")
            connection.execute_snapshot_ddl(f"DROP TABLE IF EXISTS {people_table}")


DELETION_VISIBLE_TIMEOUT_SECS = 30
"""Budget for a deleted statement (phase DELETING) to start answering /results with a 404."""


class TestStreamingQueries:
    """Streaming cursor behavior: bounded/append-only queries, iteration, and external deletion."""

    @pytest.mark.slow
    def test_changelog_compressor_raises_on_external_deletion(
        self,
        populated_table_connection: Connection,
        test_table_name: str,
    ):
        """Test that snapshots() raises StatementDeletedError when statement is externally deleted.

        This test verifies that if a streaming statement is deleted while iterating over
        snapshots, the generator raises StatementDeletedError (a subclass of OperationalError)
        on the next fetch attempt.
        """
        cursor = populated_table_connection.streaming_cursor()
        cursor.execute(
            f"SELECT c1 % 2 as even_odd, count(*) as cnt FROM {test_table_name} GROUP BY c1 % 2"
        )

        statement = cursor.statement
        assert statement is not None
        assert statement.name is not None
        statement_name = statement.name

        # Create changelog compressor
        compressor = cursor.changelog_compressor()

        # Get first snapshot successfully
        snapshot_iter = compressor.snapshots()
        first_snapshot = next(snapshot_iter)

        # Verify we got a valid snapshot (may be empty or have data depending on timing)
        assert isinstance(first_snapshot, list)

        # Now explicitly delete the statement using the connection API
        populated_table_connection.delete_statement(statement_name)

        # delete_statement() returns once the DELETE is accepted, but the statement then sits in
        # phase DELETING for a variable time (0.3s to 1.6s observed, see #288), during which
        # /results still answers 200 with an empty page. So the deletion becomes visible to the
        # snapshot generator only eventually: poll for it under a wall-clock budget rather than
        # assuming the next fetch or two will see it.
        def next_snapshot_or_deleted(_ctx):
            nonlocal snapshot_iter
            try:
                next(snapshot_iter)
            except StatementDeletedError as e:
                return e
            except RequestTimeoutError:
                # An exception escaping a generator finishes it, and poll_until retries timeouts,
                # so hand the retry a fresh generator (all state lives in the compressor).
                snapshot_iter = compressor.snapshots()
                raise
            return None  # still readable; the deletion has not landed yet

        deleted_error = poll_until(
            next_snapshot_or_deleted,
            timeout=DELETION_VISIBLE_TIMEOUT_SECS,
            on_timeout=lambda: OperationalError(
                f"Statement {statement_name} still readable "
                f"{DELETION_VISIBLE_TIMEOUT_SECS}s after delete_statement()"
            ),
        )

        # Verify the exception details
        assert deleted_error.statement_name == statement_name
        assert statement_name in str(deleted_error)

        # The statement is gone for direct reads too: /results serves no page (a 404, or a 200
        # without data, which only the status tells apart from a failing statement, #357), and the
        # status itself is a 404. (Already true once the generator saw it, but poll anyway rather
        # than assume the views agree to the millisecond.)
        def direct_reads_see_deletion(ctx):
            try:
                populated_table_connection._get_statement_results(statement_name, None, ctx=ctx)
            except (StatementDeletedError, ResultsNotReadyError):
                pass
            else:
                return None
            try:
                populated_table_connection.get_statement(statement_name)
            except StatementNotFoundError:
                return True
            return None

        assert poll_until(
            direct_reads_see_deletion,
            timeout=DELETION_VISIBLE_TIMEOUT_SECS,
            on_timeout=lambda: OperationalError(
                f"Statement {statement_name} still readable after deletion"
            ),
        )

    # NOTE: We will add a test for StatementStoppedError (the base exception) in the future
    # when we implement an explicit stop_statement() operation. That test will verify that
    # stopping a statement (without deleting it) raises StatementStoppedError with the
    # appropriate phase information, allowing users to inspect why the statement stopped.

    @pytest.mark.slow
    def test_streaming_bounded_changelog_query(
        self,
        connection: Connection,
    ):
        """Test submitting a bounded non-append-only query in streaming mode.

        This test verifies that bounded queries submitted in streaming mode with changelog
        semantics (non-append-only) are properly handled. The query uses aggregation on
        static data (not from streaming sources), resulting in a bounded statement.

        Like any query with a result schema, it is ready at RUNNING (#357), so execute() may
        return before it completes; the changelog compressor follows it to its final answer.
        (The fetch-readiness matrix's row 5a is the same shape.)
        """
        cursor: Cursor | None = None
        try:
            cursor = connection.streaming_cursor(as_dict=True)

            query = """
                select
                    coalesce(sum(failures), 0) as failures,
                    coalesce(sum(failures), 0) <> 0 as should_warn,
                    coalesce(sum(failures), 0) <> 0 as should_error
                from (
                    select count(*) as failures from (
                        select * from ( select 1 as id ) as my_subquery where id = 2
                    ) dbt_internal_test
                    union all
                    select cast(0 as bigint) as failures
                ) dbt_internal_test_with_fallback
            """

            cursor.execute(query)

            statement = cursor.statement
            assert statement is not None
            # Despite being submitted as streaming, this particular query will
            # complete as a bounded since it doesn't read from any streaming sources.
            assert statement.is_bounded
            assert (
                not statement.is_append_only
            )  # Will be a retractable changelog due to the count(*) aggregation.
            assert statement.phase in (*QUERY_RETURN_PHASES, Phase.COMPLETED)

            # Use changelog compressor to get the final result snapshot
            compressor = cursor.changelog_compressor()
            max_iterations = 30
            final_snapshot = None

            for iteration, snapshot in enumerate(compressor.snapshots()):
                # The query returns a single row with the aggregation result
                if len(snapshot) == 1:
                    final_snapshot = snapshot
                    break

                if iteration >= max_iterations - 1:
                    break
                time.sleep(1)

            assert final_snapshot is not None, (
                "Expected to get a final snapshot from the changelog compressor."
            )
            assert len(final_snapshot) == 1, (
                f"Expected 1 row in snapshot, got {len(final_snapshot)}"
            )
            result_row = final_snapshot[0]
            assert isinstance(result_row, dict)
            assert result_row["failures"] == 0, (
                f"Expected failures == 0, got {result_row['failures']}"
            )

        finally:
            if cursor is not None:
                # Cleanup
                cursor.delete_statement()
                cursor.close()

    @pytest.mark.slow
    @pytest.mark.fetch_readiness
    def test_snapshot_bounded_append_only_query_ready_at_running(
        self,
        connection: Connection,
        database: str,
    ):
        """Snapshot-mode counterpart to test_streaming_bounded_changelog_query above: a
        bounded, append-only query (a plain projection, no aggregation) becomes fetchable as
        soon as the statement reaches RUNNING, not once it reaches a terminal phase (#205).

        This is the core behavior the whole ticket is about, so -- unlike an earlier version
        of this test that accepted "RUNNING or COMPLETED" and would have passed unchanged
        against the pre-#205 driver -- this asserts RUNNING specifically. The pre-fix driver
        waited unconditionally for a terminal phase in snapshot mode, so it could never have
        returned control from execute() while the statement was RUNNING; asserting RUNNING
        here is what actually distinguishes the fixed behavior from the old one.

        Queries `sample_data_stock_trades`, an externally-provisioned demo source that the
        suite does not create. Unlike the DDL/CTAS tests in test_fetch.py (which migrated to the
        suite's own fixture table in #227), this one genuinely needs a large, continuously
        generated source: a bounded snapshot over a tiny table completes before the driver's
        first successful poll and would never be observed RUNNING. So it stays on the demo
        source but probes for it first (INFORMATION_SCHEMA below) and skips -- rather than
        failing with a cryptic `SQL validation failed` -- on any environment that lacks it.

        Filtered down to `quantity > 5000`,
        keeping the client-side transfer light while the job itself still realistically
        spends multiple seconds RUNNING before COMPLETED -- long enough for the driver's
        polling to reliably observe it; confirmed live against a real server (2026-09-01)
        with `phase == RUNNING` at the point execute() returned.

        Deliberately doesn't cross-check the fetched data against any later, independent
        read of the source: `sample_data_stock_trades` turns out to be continuously
        generated, not a static table, so both "a second COUNT(*) submitted moments later"
        and "re-polling this same statement right after fetchall() expecting COMPLETED"
        were tried and produced false failures -- the former because the source had
        legitimately grown in the interim, the latter because there's no guaranteed
        ordering between "all pages drained" and "job reaches COMPLETED" (the whole point
        of #205 is that the latter can lag well behind the former). So this test sticks to
        the one thing that's actually deterministic here: the RUNNING assertion below. If
        it becomes flaky because the query completes before the driver's first successful
        poll, size the workload up (a lower `quantity` threshold) rather than loosening it.
        """
        # This test can't fall back to the suite's fixture table (see docstring), so guard its
        # dependency explicitly: probe INFORMATION_SCHEMA for the demo source in the connection's
        # database and skip legibly if it's absent, rather than letting the SELECT below fail with
        # a cryptic `SQL validation failed`.
        with connection.closing_cursor() as probe:
            probe.execute(
                "SELECT 1 FROM `INFORMATION_SCHEMA`.`TABLES` "
                "WHERE TABLE_NAME = %s AND TABLE_SCHEMA = %s",
                ("sample_data_stock_trades", database),
            )
            if probe.fetchone() is None:
                pytest.skip(
                    "sample_data_stock_trades is not present in this environment's database "
                    f"({database}); this test needs a large, continuously-generated source to "
                    "observe RUNNING before COMPLETED (see #227)."
                )

        cursor: Cursor | None = None
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT * FROM `sample_data_stock_trades` WHERE quantity > 1000")

            statement = cursor.statement
            assert statement is not None
            assert statement.sql_kind == "SELECT"
            assert statement.is_bounded
            assert statement.is_append_only
            assert statement.phase in QUERY_RETURN_PHASES, (
                "execute() should have returned while the statement was still PENDING or "
                f"RUNNING, before reaching a terminal phase; observed phase={statement.phase}. "
                "This is the #205 behavior under test -- if the query completes too fast to "
                "observe this, size the workload up rather than relaxing this assertion."
            )

            rows = cursor.fetchall()
            assert len(rows) > 0
        finally:
            if cursor is not None:
                cursor.close()

    @pytest.mark.slow
    def test_streaming_append_only_iteration_collects_all_rows(self, connection: Connection):
        """Integration test verifying that streaming append-only iteration doesn't short-circuit
        when encountering empty pages.

        This test replicates the example in examples/simple_append_only_streaming_query_example.py
        and demonstrates the fix for the bug where iteration would raise StopIteration after
        fetching an empty page, even if more data was available.

        The test:
        1. Creates a table with sample data
        2. Executes a streaming append-only SELECT query
        3. Iterates using 'for row in cursor' syntax
        4. Verifies all rows are observed via iteration
        5. Cleans up the table

        This proves that iteration correctly handles streaming mode where servers may return
        empty pages while data is still arriving.
        """

        # Create a unique table name for this test
        table_name = f"test_streaming_iteration_{uuid4().hex[:8]}"
        streaming_statement: Statement | None = None

        try:
            # Step 1: Create table with sample data
            with connection.closing_cursor() as cursor:
                cursor.execute(
                    f"""
                    CREATE TABLE {table_name} (
                        id INT,
                        name STRING
                    )
                    """
                )
                cursor.execute(
                    f"""
                    INSERT INTO {table_name} (id, name) VALUES
                    (1, 'Alice'),
                    (2, 'Bob'),
                    (3, 'Charlie')
                    """
                )

            # Step 2: Execute streaming query and iterate
            with connection.closing_streaming_cursor(as_dict=True) as cursor:
                cursor.execute(f"SELECT id, name FROM {table_name}")
                streaming_statement = cursor.statement

                # Verify this is an append-only streaming query
                assert cursor.statement.is_append_only is True, (
                    "Expected statement to be append-only"
                )
                assert cursor.is_streaming is True, "Expected cursor to be in streaming mode"

                # Step 3: Iterate and collect all rows
                # This is the critical part - in the buggy version, iteration would stop
                # prematurely after empty pages, collecting 0 rows instead of 3.
                names_observed: set[str] = set()
                for row in cursor:
                    assert isinstance(row, dict), f"Expected dict row, got {type(row)}: {row}"
                    names_observed.add(row["name"])

                    # Break after observing all names (as in the example)
                    if names_observed == {"Alice", "Bob", "Charlie"}:
                        break

            # Step 4: Verify all expected rows were observed
            assert names_observed == {"Alice", "Bob", "Charlie"}, (
                f"Expected to observe all three names via iteration, but got: {names_observed}"
            )

        finally:
            # Step 5: Stop the streaming query *before* dropping its table. The append-only
            # SELECT never ends on its own; dropping the table (and its backing Kafka topic) out
            # from under a still-RUNNING statement transitions it to FAILED and emits noisy
            # notifications. delete_statement stops-then-destroys and is a no-op if already gone.
            if streaming_statement is not None:
                connection.delete_statement(streaming_statement)
            with connection.closing_cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS {table_name}")

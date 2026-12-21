"""The fetch-readiness matrix (#357): one statement for each clause of
`Statement.can_fetch_results()`, each run through to correct results or a visible side effect.

Every case first asserts the traits that put it in its clause (`sql_kind`, schema present or
not, `is_bounded`, `is_append_only`, execution mode). Those describe the server, not the driver,
so they stay valid after the readiness code is simplified away; if the server changes a
statement's traits, the case fails loudly instead of silently testing a different clause.

Row numbers follow the matrix in #357. Rows already covered elsewhere carry the same marker
there instead of being duplicated here:

- 1c (ends STOPPED), in test_fetch.py:
  `test_execute_snapshot_ddl_ctas_raises_when_it_fails_at_run_time`.
- 3 (materialized tables), in test_fetch.py: `TestExecuteMaterializedTableDDL`.
- 4a (snapshot CTAS), in test_fetch.py: `test_execute_snapshot_ddl_ctas_submits_finite_statement`.
- 6c (observed before terminal), in test_cursor.py:
  `test_snapshot_bounded_append_only_query_ready_at_running`. It needs the large, continuously
  generated demo source to catch it before COMPLETED; 6c here checks the exact rows over a static
  table.

A query is ready as soon as its status carries traits, so execute() returns it PENDING or RUNNING
(#357): status responses carry traits from the first poll after submission.

Run the whole matrix, before and after each readiness change:
`uv run pytest -m fetch_readiness -n 6 --dist=load` (the default `loadscope` runs this module's
tests on one worker).
"""

import copy
from collections import Counter
from collections.abc import Callable, Generator
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

import pytest

from confluent_sql import (
    Connection,
    Cursor,
    ExecutionMode,
    OperationalError,
    RequestTimeoutError,
    ScanBoundedMode,
    StatementDeletedError,
    StatementProperties,
)
from confluent_sql.polling import poll_until
from confluent_sql.statement import Phase, Statement

pytestmark = [pytest.mark.fetch_readiness, pytest.mark.slow]

BEFORE_TERMINAL = (Phase.PENDING, Phase.RUNNING)
"""The phases a query is readable in before it ends."""

EXECUTE_TIMEOUT_SECS = 120
"""Every execute() here: generous for a cold compute-pool start over a suite-created table
(#227, #231), yet short enough that a readiness regression costs minutes, not a hang."""

READ_TIMEOUT_SECS = 180
"""How long a case gets, after execute() returns, to read its full answer or see its side effect.
Streaming sinks commit on checkpoints, so a filled sink can lag by a minute or more."""

BIG_TABLE_ROWS = 10_000
"""Rows in the static table behind rows 5b, 6c and 6d: n = 0..9999. Big enough that a bounded
streaming scan of it should not yet have ended when its first results are readable; if 6d starts
observing a terminal phase at return, size this up rather than loosening the assertions."""

BOUNDED_BY_LATEST_OFFSET = StatementProperties(scan_bounded_mode=ScanBoundedMode.LATEST_OFFSET)
"""The reporter's setting: bounds every table scan of a streaming statement at the latest offset."""

SOURCELESS_AGGREGATION_QUERY = """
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
"""A dbt-test-shaped aggregation reading no tables: bounded and non-append-only as a streaming
query, finishing in moments."""

STREAMING = ExecutionMode.STREAMING_QUERY
SNAPSHOT = ExecutionMode.SNAPSHOT


def _scratch_name(filtered_username: str, worker_id: str, what: str) -> str:
    return f"pytest_readiness_{what}_{filtered_username}_{worker_id}_{uuid4().hex[:8]}"


def _select_rows(connection: Connection, sql: str) -> list[Any]:
    """Run a snapshot SELECT and return all its rows."""
    with connection.closing_cursor() as cursor:
        cursor.execute(sql, timeout=EXECUTE_TIMEOUT_SECS)
        return cursor.fetchall()


@pytest.fixture(scope="module")
def big_table(
    connection: Connection, filtered_username: str, worker_id: str
) -> Generator[str, None, None]:
    """A static table of BIG_TABLE_ROWS rows, n = 0..BIG_TABLE_ROWS-1, written once per module by a
    single snapshot INSERT over a cross join of digit lists."""
    digits = ", ".join(f"({d})" for d in range(10))
    places = len(str(BIG_TABLE_ROWS - 1))
    assert 10**places == BIG_TABLE_ROWS, "BIG_TABLE_ROWS must be a power of ten"
    terms = " + ".join(f"d{p}.x * {10**p}" for p in range(places))
    sources = ", ".join(f"(VALUES {digits}) AS d{p}(x)" for p in range(places))

    table = _scratch_name(filtered_username, worker_id, "big")
    try:
        with connection.closing_cursor() as cursor:
            cursor.execute(f"CREATE TABLE {table} (n BIGINT)", timeout=EXECUTE_TIMEOUT_SECS)
            try:
                cursor.execute(
                    f"INSERT INTO {table} SELECT CAST({terms} AS BIGINT) FROM {sources}",
                    timeout=EXECUTE_TIMEOUT_SECS,
                )
            except BaseException:
                # A failed or timed-out INSERT may still be running, and close() deletes only a
                # settled statement: delete it before the table is dropped.
                with suppress(Exception):
                    cursor.delete_statement()
                raise
        yield table
    finally:
        with connection.closing_cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {table}")


def _record_phase_at_first_rows(connection: Connection, mocker) -> dict[str, Phase]:
    """Wrap the real results route so the first page carrying rows also fetches a fresh status,
    recording the statement's phase at that moment under key "phase". (The reader's own copy of
    the statement is never refreshed, so it can't say.) The real route still runs and parses."""
    real_get_results = connection._get_statement_results
    seen: dict[str, Phase] = {}

    def get_results_noting_phase(statement_name: str, next_url: str | None, **kwargs):
        rows, next_link = real_get_results(statement_name, next_url, **kwargs)
        if rows and "phase" not in seen:
            seen["phase"] = connection.get_statement(statement_name).phase
        return rows, next_link

    mocker.patch.object(connection, "_get_statement_results", side_effect=get_results_noting_phase)
    return seen


def _read_bounded_to_end(cursor: Cursor) -> list[Any]:
    """Every row of a bounded statement: fetchall() for append-only results; for a changelog, the
    compressor's state once the statement has finished and every result has been consumed."""
    assert cursor.statement is not None
    if cursor.statement.is_append_only:
        return cursor.fetchall()

    compressor = cursor.changelog_compressor()

    # Can't forward ctx: get_current_snapshot()/fetchmany() take none. Their reads are
    # non-blocking, though, so an attempt never sits waiting for data past the deadline.
    def drained(_ctx) -> list[Any] | None:
        snapshot = compressor.get_current_snapshot()
        return None if cursor.may_have_results else snapshot

    return poll_until(
        drained,
        timeout=READ_TIMEOUT_SECS,
        on_timeout=lambda: OperationalError(
            f"bounded changelog not drained to its end within {READ_TIMEOUT_SECS}s"
        ),
    )


def _read_unbounded_until(cursor: Cursor, expected: Counter) -> list[Any]:
    """Read an unbounded statement until its rows (or, for a changelog, its folded state) equal
    `expected`."""
    assert cursor.statement is not None
    append_only = cursor.statement.is_append_only
    compressor = None if append_only else cursor.changelog_compressor()
    rows: list[Any] = []

    # Can't forward ctx: get_current_snapshot()/fetchmany() take none. Their reads are
    # non-blocking, though, so an attempt never sits waiting for data past the deadline.
    def reached_expected(_ctx) -> list[Any] | None:
        nonlocal rows
        if compressor is None:
            rows.extend(cursor.fetchmany(100))
        else:
            rows = compressor.get_current_snapshot()
        return rows if Counter(rows) == expected else None

    return poll_until(
        reached_expected,
        timeout=READ_TIMEOUT_SECS,
        on_timeout=lambda: OperationalError(
            f"expected {expected} within {READ_TIMEOUT_SECS}s, last read {rows}"
        ),
    )


@dataclass(frozen=True)
class QueryCase:
    """One SELECT-shaped row of the matrix. `sql` may name `{table}` (the session's 10-row
    fixture table, c1 = 1..10) and `{big}` (the module's BIG_TABLE_ROWS-row table)."""

    mode: ExecutionMode
    sql: str
    is_bounded: bool
    is_append_only: bool
    expected_rows: list[tuple]
    phases_at_return: tuple[Phase, ...] | None = None
    """The phases execute() must return in, or None where timing makes it unpredictable."""
    properties: StatementProperties | None = None
    record_first_rows_phase: bool = False
    """Also require the first page carrying rows to have been served before the statement
    ended (while PENDING or RUNNING)."""
    expected_counter: Counter = field(init=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "expected_counter", Counter(self.expected_rows))


BIG_ROWS_PER_KEY = [(k, BIG_TABLE_ROWS // 4) for k in range(4)]
BIG_SAMPLED_ROWS = [(n,) for n in range(0, BIG_TABLE_ROWS, 1000)]


class _ReadableTooLate(AssertionError):
    """A query became readable later than its case requires: execute() returned past the expected
    phases, or its first rows were served only once the statement had ended. Raised only once the
    traits, schema and results have all checked out, so a readiness regression is told apart from
    a wrong answer."""


QUERY_CASES = [
    # 1: terminal -> ready. A fast snapshot SELECT, often COMPLETED by the first poll.
    pytest.param(
        QueryCase(
            SNAPSHOT,
            "SELECT id, name FROM (VALUES (1, 'a'), (2, 'b')) AS t(id, name)",
            is_bounded=True,
            is_append_only=True,
            expected_rows=[(1, "a"), (2, "b")],
        ),
        id="1a-fast-snapshot-select",
    ),
    # 5a: bounded + non-append-only, finishing in moments: any of PENDING, RUNNING or COMPLETED
    # at return.
    pytest.param(
        QueryCase(
            STREAMING,
            SOURCELESS_AGGREGATION_QUERY,
            is_bounded=True,
            is_append_only=False,
            expected_rows=[(0, False, False)],
        ),
        id="5a-streaming-sourceless-aggregation",
    ),
    # 5b: the #357 bug. A streaming changelog over a table, bounded by statement property: it must
    # be readable before it ends. (It was held back until terminal by the removed clause.)
    pytest.param(
        QueryCase(
            STREAMING,
            "SELECT COUNT(*) AS cnt FROM {big}",
            is_bounded=True,
            is_append_only=False,
            expected_rows=[(BIG_TABLE_ROWS,)],
            phases_at_return=BEFORE_TERMINAL,
            properties=BOUNDED_BY_LATEST_OFFSET,
            record_first_rows_phase=True,
        ),
        id="5b-streaming-bounded-count",
    ),
    pytest.param(
        QueryCase(
            STREAMING,
            "SELECT n % 4 AS k, COUNT(*) AS cnt FROM {big} GROUP BY n % 4",
            is_bounded=True,
            is_append_only=False,
            expected_rows=BIG_ROWS_PER_KEY,
            phases_at_return=BEFORE_TERMINAL,
            properties=BOUNDED_BY_LATEST_OFFSET,
            record_first_rows_phase=True,
        ),
        id="5b-streaming-bounded-group-by",
    ),
    # 6a-6d: the fallthrough, ready before terminal.
    pytest.param(
        QueryCase(
            STREAMING,
            "SELECT c1 FROM {table}",
            is_bounded=False,
            is_append_only=True,
            expected_rows=[(n,) for n in range(1, 11)],
            phases_at_return=BEFORE_TERMINAL,
        ),
        id="6a-streaming-unbounded-append-only",
    ),
    pytest.param(
        QueryCase(
            STREAMING,
            "SELECT c1 % 2 AS parity, COUNT(*) AS cnt FROM {table} GROUP BY c1 % 2",
            is_bounded=False,
            is_append_only=False,
            expected_rows=[(0, 5), (1, 5)],
            phases_at_return=BEFORE_TERMINAL,
        ),
        id="6b-streaming-unbounded-changelog",
    ),
    pytest.param(
        QueryCase(
            SNAPSHOT,
            "SELECT n FROM {big} WHERE n % 1000 = 0",
            is_bounded=True,
            is_append_only=True,
            expected_rows=BIG_SAMPLED_ROWS,
        ),
        id="6c-snapshot-bounded-append-only",
    ),
    # 6d: 5b's control. The same table and property, but append-only: readable before terminal.
    pytest.param(
        QueryCase(
            STREAMING,
            "SELECT n FROM {big} WHERE n % 1000 = 0",
            is_bounded=True,
            is_append_only=True,
            expected_rows=BIG_SAMPLED_ROWS,
            phases_at_return=BEFORE_TERMINAL,
            properties=BOUNDED_BY_LATEST_OFFSET,
            record_first_rows_phase=True,
        ),
        id="6d-streaming-bounded-append-only",
    ),
    # 6e: shapes that are changelogs when streaming come back folded and append-only as snapshots.
    # (Deeper probing of this, including an upsert table, is architecture review section 3.1.)
    pytest.param(
        QueryCase(
            SNAPSHOT,
            "SELECT COUNT(*) AS cnt FROM {table}",
            is_bounded=True,
            is_append_only=True,
            expected_rows=[(10,)],
        ),
        id="6e-snapshot-global-count",
    ),
    pytest.param(
        QueryCase(
            SNAPSHOT,
            "SELECT c1 % 2 AS parity, COUNT(*) AS cnt FROM {table} GROUP BY c1 % 2",
            is_bounded=True,
            is_append_only=True,
            expected_rows=[(0, 5), (1, 5)],
        ),
        id="6e-snapshot-group-by",
    ),
    pytest.param(
        QueryCase(
            SNAPSHOT,
            "SELECT c1 FROM ("
            "  SELECT c1, ROW_NUMBER() OVER (ORDER BY c1 DESC) AS rn FROM {table}"
            ") WHERE rn <= 3",
            is_bounded=True,
            is_append_only=True,
            expected_rows=[(10,), (9,), (8,)],
        ),
        id="6e-snapshot-top-n",
    ),
    pytest.param(
        QueryCase(
            SNAPSHOT,
            "SELECT a.c1 AS left_c1, b.c1 AS right_c1 "
            "FROM {table} AS a LEFT JOIN {table} AS b ON a.c1 = b.c1 + 100",
            is_bounded=True,
            is_append_only=True,
            expected_rows=[(n, None) for n in range(1, 11)],
        ),
        id="6e-snapshot-left-join",
    ),
]


@pytest.mark.parametrize("case", QUERY_CASES)
def test_query_reads_correct_results(
    populated_table_connection: Connection,
    test_table_name: str,
    big_table: str,
    mocker,
    case: QueryCase,
):
    """Rows 1a, 5a, 5b, 6a-6e: the statement lands in its clause, execute() returns at the expected
    phase (where predictable), and reading it gives exactly the known answer. Readable-too-late
    findings are held until everything else has been checked, then raised as _ReadableTooLate."""
    connection = populated_table_connection
    sql = case.sql.format(table=test_table_name, big=big_table)
    first_rows = (
        _record_phase_at_first_rows(connection, mocker) if case.record_first_rows_phase else None
    )

    cursor = connection.cursor(mode=case.mode)
    try:
        cursor.execute(sql, timeout=EXECUTE_TIMEOUT_SECS, properties=case.properties)
        statement = cursor.statement
        assert statement is not None
        traits = (statement.sql_kind, statement.is_bounded, statement.is_append_only)
        assert traits == ("SELECT", case.is_bounded, case.is_append_only)
        assert statement.schema is not None
        too_late = []
        if case.phases_at_return is not None and statement.phase not in case.phases_at_return:
            too_late.append(
                f"execute() returned at {statement.phase}, not one of {case.phases_at_return}"
            )

        if case.is_bounded:
            rows = _read_bounded_to_end(cursor)
        else:
            rows = _read_unbounded_until(cursor, case.expected_counter)
        assert Counter(rows) == case.expected_counter

        if first_rows is not None and first_rows.get("phase") not in BEFORE_TERMINAL:
            too_late.append(f"first rows were served at {first_rows.get('phase')}, after it ended")
        if too_late:
            raise _ReadableTooLate("; ".join(too_late))
    finally:
        cursor.delete_statement()
        cursor.close()


def _read_until_raises(cursor: Cursor) -> OperationalError:
    """Fetch until the read raises, and return what it raised. Rows arriving, or no error within
    READ_TIMEOUT_SECS, fail the test. A request timeout is no news, not the error looked for."""

    def attempt(_ctx) -> OperationalError | None:
        try:
            rows = cursor.fetchmany(10)
        except RequestTimeoutError:
            return None
        except OperationalError as e:
            return e
        if rows:
            pytest.fail(f"run-time failure read as success: rows={rows}")
        return None

    return poll_until(
        attempt,
        timeout=READ_TIMEOUT_SECS,
        on_timeout=lambda: OperationalError("the run-time failure never surfaced"),
    )


@pytest.mark.parametrize("mode", [SNAPSHOT, STREAMING], ids=["snapshot", "streaming"])
def test_run_time_failure_raises(
    populated_table_connection: Connection, test_table_name: str, mode: ExecutionMode
):
    """Row 1b: a SELECT that fails at run time raises, in execute() or on a later fetch; it never
    reads as an empty success. c2 holds 'name1'..'name10', so the CAST passes planning and fails on
    the first row.

    The error must also say what happened. A statement failing at run time answers /results with
    no data, in streaming mode seconds before its status says FAILED, which the driver used to
    report as a deleted statement (#357). So: no StatementDeletedError, the cause from the
    statement's /exceptions in the message, and the statement really FAILED on the server (any
    OperationalError, a readiness timeout included, would satisfy the raising alone)."""
    connection = populated_table_connection
    cursor = connection.cursor(mode=mode)
    try:
        try:
            cursor.execute(
                f"SELECT CAST(c2 AS INT) AS n FROM {test_table_name}", timeout=EXECUTE_TIMEOUT_SECS
            )
        except OperationalError as e:
            raised_in, error = "execute", e
        else:
            raised_in, error = "fetch", _read_until_raises(cursor)

        assert not isinstance(error, StatementDeletedError), error
        assert "Cause: " in str(error), error
        assert cursor.statement is not None
        phase = connection.get_statement(cursor.statement.name).phase
        assert phase is Phase.FAILED, f"raised in {raised_in}, but the statement is {phase}"
    finally:
        cursor.close()
    print(f"run-time failure surfaced in {raised_in}: {error}")


@pytest.mark.integration_with_mocks
def test_statement_without_traits_waits_then_reads(
    populated_table_connection: Connection, test_table_name: str, mocker
):
    """Row 2: a PENDING status without traits (#194) isn't ready. Live, only the submit response
    lacks them (status polls carry traits from the first), so the real status route's first answer
    is rewritten into a traits-free PENDING one, and later answers pass through untouched. The
    wait must poll past it, then read correctly."""
    connection = populated_table_connection
    real_get_statement = connection._get_statement
    polls = 0

    def get_statement_first_without_traits(statement_name: str, **kwargs):
        nonlocal polls
        response = real_get_statement(statement_name, **kwargs)
        polls += 1
        if polls == 1:
            response = copy.deepcopy(response)
            response["status"]["phase"] = "PENDING"
            response["status"].pop("traits", None)
        return response

    mocker.patch.object(
        connection, "_get_statement", side_effect=get_statement_first_without_traits
    )

    with connection.closing_cursor() as cursor:
        cursor.execute(f"SELECT c1 FROM {test_table_name}", timeout=EXECUTE_TIMEOUT_SECS)
        rows = cursor.fetchall()

    assert polls >= 2, "the readiness wait returned on a traits-free PENDING status"
    assert sorted(row[0] for row in rows) == list(range(1, 11))  # type: ignore[index]


def _assert_pure_ddl_settled(statement: Statement, sql_kind: str) -> None:
    """execute_*_ddl() returned a pure DDL statement it had seen settle: deleted on the way out,
    which follows only from a terminal phase, and FAILED/STOPPED would have raised instead."""
    assert statement.sql_kind == sql_kind
    assert statement.is_pure_ddl
    assert statement.is_deleted


@pytest.mark.parametrize(
    "mode",
    [ExecutionMode.SNAPSHOT_DDL, ExecutionMode.STREAMING_DDL],
    ids=["snapshot-ddl", "streaming-ddl"],
)
def test_pure_ddl_object_usable_on_return(
    connection: Connection, filtered_username: str, worker_id: str, mode: ExecutionMode
):
    """Row 3: each pure DDL statement waits for terminal, so the object it creates or changes is
    usable at once, and the one it drops is gone at once. (Materialized tables: see the module
    docstring.)"""
    run_ddl: Callable[[str], Statement] = (
        connection.execute_snapshot_ddl
        if mode is ExecutionMode.SNAPSHOT_DDL
        else connection.execute_streaming_ddl
    )
    table = _scratch_name(filtered_username, worker_id, "ddl")
    view = _scratch_name(filtered_username, worker_id, "view")
    try:
        _assert_pure_ddl_settled(
            run_ddl(f"CREATE TABLE {table} (id INT, name STRING)"), "CREATE_TABLE"
        )
        with connection.closing_cursor() as cursor:
            cursor.execute(
                f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')",
                timeout=EXECUTE_TIMEOUT_SECS,
            )

        _assert_pure_ddl_settled(
            run_ddl(f"ALTER TABLE {table} ADD doubled AS id * 2"), "ALTER_TABLE"
        )
        assert Counter(_select_rows(connection, f"SELECT id, doubled FROM {table}")) == Counter(
            [(1, 2), (2, 4), (3, 6)]
        )

        _assert_pure_ddl_settled(
            run_ddl(f"CREATE VIEW {view} AS SELECT id FROM {table} WHERE id > 1"), "CREATE_VIEW"
        )
        assert Counter(_select_rows(connection, f"SELECT id FROM {view}")) == Counter([(2,), (3,)])

        for kind, name in (("VIEW", view), ("TABLE", table)):
            _assert_pure_ddl_settled(run_ddl(f"DROP {kind} {name}"), f"DROP_{kind}")
            with pytest.raises(OperationalError, match="does not exist"):
                _select_rows(connection, f"SELECT * FROM {name}")
    finally:
        with connection.closing_cursor() as cursor:
            for kind, name in (("VIEW", view), ("TABLE", table)):
                with suppress(Exception):
                    cursor.execute(f"DROP {kind} IF EXISTS {name}")


def test_snapshot_insert_lands_before_return(
    connection: Connection, filtered_username: str, worker_id: str
):
    """Row 4a: a snapshot INSERT has no schema, so it waits for terminal: a SELECT straight
    afterwards sees every row. (Snapshot CTAS: see the module docstring.)"""
    table = _scratch_name(filtered_username, worker_id, "insert")
    try:
        connection.execute_snapshot_ddl(f"CREATE TABLE {table} (id INT)")
        with connection.closing_cursor() as cursor:
            cursor.execute(
                f"INSERT INTO {table} VALUES (1), (2), (3)", timeout=EXECUTE_TIMEOUT_SECS
            )
            statement = cursor.statement
            assert statement is not None
            assert (statement.sql_kind, statement.schema) == ("INSERT_INTO", None)
            assert statement.phase is Phase.COMPLETED

        assert Counter(_select_rows(connection, f"SELECT id FROM {table}")) == Counter(
            [(1,), (2,), (3,)]
        )
    finally:
        with connection.closing_cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    ("sql_kind", "sink_ddl", "write_sql"),
    [
        pytest.param(
            "CREATE_TABLE_AS",
            None,
            "CREATE TABLE {sink} AS SELECT c1 FROM {table} WHERE c1 > 5",
            id="ctas",
        ),
        pytest.param(
            "INSERT_INTO",
            "CREATE TABLE {sink} (c1 BIGINT)",
            "INSERT INTO {sink} SELECT c1 FROM {table} WHERE c1 > 5",
            id="insert-select",
        ),
    ],
)
def test_streaming_write_returns_at_running_and_fills_sink(
    populated_table_connection: Connection,
    test_table_name: str,
    filtered_username: str,
    worker_id: str,
    sql_kind: str,
    sink_ddl: str | None,
    write_sql: str,
):
    """Row 4b: a streaming write has no schema and runs forever, so execute() returns at RUNNING
    (is_bounded can't be trusted here, FSE-1021, so it isn't asserted), and the sink fills."""
    connection = populated_table_connection
    sink = _scratch_name(filtered_username, worker_id, "sink")
    cursor = connection.cursor(mode=STREAMING)
    try:
        if sink_ddl is not None:
            connection.execute_snapshot_ddl(sink_ddl.format(sink=sink))
        cursor.execute(
            write_sql.format(sink=sink, table=test_table_name), timeout=EXECUTE_TIMEOUT_SECS
        )
        statement = cursor.statement
        assert statement is not None
        assert (statement.sql_kind, statement.schema) == (sql_kind, None)
        assert statement.phase is Phase.RUNNING

        expected = [6, 7, 8, 9, 10]

        # Can't forward ctx: a snapshot execute() takes none, only its own timeout.
        def sink_filled(_ctx) -> list[int] | None:
            values = sorted(row[0] for row in _select_rows(connection, f"SELECT c1 FROM {sink}"))
            return values if values == expected else None

        poll_until(
            sink_filled,
            timeout=READ_TIMEOUT_SECS,
            on_timeout=lambda: OperationalError(f"{sink} not filled within {READ_TIMEOUT_SECS}s"),
        )
    finally:
        # Stop the writer before dropping its sink out from under it.
        cursor.delete_statement()
        cursor.close()
        with connection.closing_cursor() as drop_cursor:
            drop_cursor.execute(f"DROP TABLE IF EXISTS {sink}")

"""The static typing contract of the Connection cursor factories.

The `assert_type(...)` calls are verified by pyright, which checks `tests/` (`uv run pyright`); at
runtime they are no-ops. Anything that would need an executed statement (the fetch methods) lives in
`_fetch_typing`, which is type-checked but never called. The runtime assertions guard against an
overload drifting from what the implementation really builds.
"""

from typing import Any, Never, assert_type

import pytest

from confluent_sql import ChangeloggedRow, Cursor, ExecutionMode, Op
from confluent_sql.connection import Connection
from confluent_sql.cursor import ResultRow, is_append_only
from confluent_sql.exceptions import InterfaceError
from confluent_sql.result_readers import StatementResultTuple
from confluent_sql.types import StrAnyDict

TupleChangelog = StatementResultTuple | ChangeloggedRow[StatementResultTuple]
DictChangelog = StrAnyDict | ChangeloggedRow[StrAnyDict]
AnyRowTuple = tuple[Any, ...]


def test_default_and_snapshot_cursors(mock_connection: Connection) -> None:
    c = mock_connection
    assert_type(c.cursor(), Cursor[TupleChangelog])
    assert_type(c.cursor(as_dict=False), Cursor[TupleChangelog])
    assert_type(c.cursor(mode=ExecutionMode.SNAPSHOT), Cursor[TupleChangelog])
    assert_type(c.cursor(as_dict=True), Cursor[DictChangelog])
    assert_type(c.cursor(as_dict=True, mode=ExecutionMode.SNAPSHOT), Cursor[DictChangelog])
    assert not c.cursor().as_dict
    assert c.cursor(as_dict=True).as_dict
    assert not c.cursor().is_streaming


def test_streaming_cursors(mock_connection: Connection) -> None:
    c = mock_connection
    assert_type(c.cursor(mode=ExecutionMode.STREAMING_QUERY), Cursor[TupleChangelog])
    assert_type(c.cursor(as_dict=True, mode=ExecutionMode.STREAMING_QUERY), Cursor[DictChangelog])
    assert_type(c.streaming_cursor(), Cursor[TupleChangelog])
    assert_type(c.streaming_cursor(as_dict=True), Cursor[DictChangelog])
    assert c.streaming_cursor().is_streaming
    assert c.streaming_cursor(as_dict=True).as_dict


def test_ddl_cursors_yield_no_rows(mock_connection: Connection) -> None:
    c = mock_connection
    assert_type(c.cursor(mode=ExecutionMode.SNAPSHOT_DDL), Cursor[Never])
    assert_type(c.cursor(as_dict=True, mode=ExecutionMode.STREAMING_DDL), Cursor[Never])
    assert c.cursor(mode=ExecutionMode.SNAPSHOT_DDL).execution_mode.is_ddl


def test_closing_cursors(mock_connection: Connection) -> None:
    c = mock_connection
    with c.closing_cursor() as cur:
        assert_type(cur, Cursor[TupleChangelog])
    with c.closing_cursor(as_dict=True) as cur_d:
        assert_type(cur_d, Cursor[DictChangelog])
    with c.closing_cursor(mode=ExecutionMode.STREAMING_QUERY) as cur_s:
        assert_type(cur_s, Cursor[TupleChangelog])
    with c.closing_cursor(as_dict=True, mode=ExecutionMode.STREAMING_QUERY) as cur_sd:
        assert_type(cur_sd, Cursor[DictChangelog])
    with c.closing_cursor(mode=ExecutionMode.STREAMING_DDL) as cur_ddl:
        assert_type(cur_ddl, Cursor[Never])
    with c.closing_streaming_cursor() as cur_t:
        assert_type(cur_t, Cursor[TupleChangelog])
    with c.closing_streaming_cursor(as_dict=True) as cur_td:
        assert_type(cur_td, Cursor[DictChangelog])


def test_non_literal_arguments_fall_back_to_the_wide_union(mock_connection: Connection) -> None:
    def build(c: Connection, as_dict: bool, mode: ExecutionMode) -> None:
        assert_type(c.cursor(as_dict=as_dict), Cursor[ResultRow])
        assert_type(c.cursor(mode=mode), Cursor[ResultRow])
        assert_type(c.cursor(as_dict=as_dict, mode=mode), Cursor[ResultRow])
        assert_type(c.streaming_cursor(as_dict=as_dict), Cursor[ResultRow])
        with c.closing_cursor(as_dict=as_dict, mode=mode) as cur:
            assert_type(cur, Cursor[ResultRow])
        with c.closing_streaming_cursor(as_dict=as_dict) as cur_s:
            assert_type(cur_s, Cursor[ResultRow])

    build(mock_connection, as_dict=True, mode=ExecutionMode.SNAPSHOT)


def _fetch_typing(c: Connection) -> None:
    """Type-checked only, never called: fetching needs an executed statement."""
    cur = c.cursor()
    assert_type(cur.fetchone(), TupleChangelog | None)
    assert_type(cur.fetchmany(), list[TupleChangelog])
    assert_type(cur.fetchall(), list[TupleChangelog])
    for row in cur:
        assert_type(row, TupleChangelog)
        # A non-append-only snapshot yields changelog rows too, so narrow before unpacking.
        if not isinstance(row, ChangeloggedRow):
            assert_type(row, StatementResultTuple)

    assert_type(c.cursor(as_dict=True).fetchone(), DictChangelog | None)
    assert_type(c.cursor(mode=ExecutionMode.SNAPSHOT_DDL).fetchone(), None)
    assert_type(c.cursor(mode=ExecutionMode.SNAPSHOT_DDL).fetchall(), list[Never])

    # Covariance: every specific cursor is accepted where the wide one is expected.
    def wants_wide(cursor: Cursor[ResultRow]) -> None: ...

    wants_wide(c.cursor())
    wants_wide(c.cursor(as_dict=True))
    wants_wide(c.streaming_cursor(as_dict=True))
    wants_wide(c.cursor(mode=ExecutionMode.SNAPSHOT_DDL))

    # isinstance() narrows a row to a changelog row, and out of it (snapshot or streaming alike).
    for fetched in (c.cursor().fetchone(), c.streaming_cursor().fetchone()):
        if isinstance(fetched, ChangeloggedRow):
            assert_type(fetched.row, StatementResultTuple)
        elif fetched is not None:
            assert_type(fetched, StatementResultTuple)


def _is_append_only_typing(c: Connection) -> None:
    """Type-checked only: inside the guard the changelog arm is gone and the elements are `Any`."""
    cur = c.cursor()
    if is_append_only(cur):
        assert_type(cur, Cursor[AnyRowTuple])
        assert_type(cur.fetchall(), list[AnyRowTuple])
        for row in cur:
            assert_type(row, AnyRowTuple)
            first, second = row
            assert_type(first, Any)
            assert_type(second, Any)
    else:
        # A TypeGuard does not narrow the negative branch.
        assert_type(cur, Cursor[TupleChangelog])

    cur_d = c.cursor(as_dict=True)
    if is_append_only(cur_d):
        assert_type(cur_d, Cursor[StrAnyDict])
        assert_type(cur_d.fetchone(), StrAnyDict | None)

    cur_s = c.streaming_cursor()
    if is_append_only(cur_s):
        assert_type(cur_s, Cursor[AnyRowTuple])

    # Early-exit form: the narrowing persists after the guard.
    cur_e = c.cursor()
    if not is_append_only(cur_e):
        return
    assert_type(cur_e.fetchall(), list[AnyRowTuple])


def _is_append_only_wide_typing(c: Connection, as_dict: bool, wide: Cursor[ResultRow]) -> None:
    """Type-checked only: the wide cursor (non-literal args, or a bare `Cursor`) is accepted too."""
    cur = c.cursor(as_dict=as_dict)
    if is_append_only(cur):
        assert_type(cur, Cursor[AnyRowTuple | StrAnyDict])
        assert_type(cur.fetchall(), list[AnyRowTuple | StrAnyDict])
    if is_append_only(wide):
        assert_type(wide, Cursor[AnyRowTuple | StrAnyDict])


def test_is_append_only_wide_typing_helper_is_only_type_checked() -> None:
    assert callable(_is_append_only_wide_typing)


def test_is_append_only_typing_helper_is_only_type_checked() -> None:
    assert callable(_is_append_only_typing)


def test_bare_cursor_annotation_means_the_wide_row_union() -> None:
    """The TypeVar default: a bare `Cursor` is `Cursor[ResultRow]`, not `Cursor[Any]`."""

    def takes_bare(cursor: Cursor) -> None:
        assert_type(cursor, Cursor[ResultRow])
        assert_type(cursor.fetchone(), ResultRow | None)

    assert callable(takes_bare)


def test_is_append_only_true_for_append_only_statement(cursor_with_statement_factory) -> None:
    assert is_append_only(cursor_with_statement_factory(is_append_only=True))


def test_is_append_only_false_for_changelog_statement(cursor_with_statement_factory) -> None:
    assert not is_append_only(cursor_with_statement_factory(is_append_only=False))


def test_is_append_only_before_execute_raises(mock_connection: Connection) -> None:
    with pytest.raises(InterfaceError, match="No statement has been executed"):
        is_append_only(mock_connection.cursor())


def _row_alias_typing() -> None:
    """Type-checked only: every ChangeloggedRow specialization the driver makes is a ResultRow."""
    narrow = ChangeloggedRow(Op.INSERT, (1, "a"))  # a narrower payload than StatementResultTuple
    wide: ChangeloggedRow[StatementResultTuple | StrAnyDict] = ChangeloggedRow(Op.INSERT, (1,))
    rows: list[ResultRow] = [narrow, wide]
    assert rows


def test_row_alias_typing_helper_is_only_type_checked() -> None:
    assert callable(_row_alias_typing)


def test_fetch_typing_helper_is_only_type_checked() -> None:
    # Keeps _fetch_typing referenced so ruff doesn't flag it as unused.
    assert callable(_fetch_typing)


@pytest.mark.parametrize("as_dict", [False, True])
def test_changelogged_row_is_still_a_plain_namedtuple(as_dict: bool) -> None:
    """Making ChangeloggedRow generic changes nothing at runtime."""
    payload: StrAnyDict | StatementResultTuple = {"a": 1} if as_dict else (1,)
    row = ChangeloggedRow(op=None, row=payload)  # type: ignore[arg-type]
    op, data = row
    assert (op, data) == (None, payload)
    assert isinstance(row, ChangeloggedRow)

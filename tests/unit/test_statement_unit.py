from collections.abc import Callable
from typing import Any, TypeAlias

import pytest

from confluent_sql import OperationalError
from confluent_sql.exceptions import InterfaceError
from confluent_sql.execution_mode import ExecutionMode
from confluent_sql.statement import Op, Phase, Schema, Statement, StatementWarning, WarningSeverity
from confluent_sql.types import RowTypeRegistry, StatementTypeConverter
from tests.unit.conftest import StatementFactory, StatementResponseFactory, as_dry_run

"""Unit tests over Statement class."""


class TestOp:
    @pytest.mark.parametrize(
        "op,expected_str",
        [(Op.INSERT, "+I"), (Op.UPDATE_BEFORE, "-U"), (Op.UPDATE_AFTER, "+U"), (Op.DELETE, "-D")],
    )
    def test_str(self, op: Op, expected_str: str):
        assert str(op) == expected_str

    @pytest.mark.parametrize(
        "op,is_insert,is_delete",
        [
            (Op.INSERT, True, False),
            (Op.UPDATE_AFTER, True, False),
            (Op.UPDATE_BEFORE, False, True),
            (Op.DELETE, False, True),
        ],
    )
    def test_treat_as_insert_delete(self, op: Op, is_insert: bool, is_delete: bool):
        """The two '+' ops (+I, +U) are additive; the two '-' ops (-U, -D) are retracting."""
        assert op.treat_as_insert is is_insert
        assert op.treat_as_delete is is_delete


class TestPhaseIsTerminal:
    """Tests for Phase.is_terminal property."""

    @pytest.mark.parametrize(
        "phase,expected",
        [
            (Phase.COMPLETED, True),
            (Phase.STOPPED, True),
            (Phase.FAILED, True),
            (Phase.DELETED, True),
            (Phase.RUNNING, False),
            (Phase.PENDING, False),
            (Phase.DEGRADED, False),
            (Phase.STOPPING, False),
        ],
    )
    def test_is_terminal(self, phase: Phase, expected: bool):
        """Test that is_terminal property returns correct boolean for each phase."""
        assert phase.is_terminal == expected


class TestStatementDescriptionProperty:
    """Tests for Statement.description property."""

    def test_description_present(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that description property returns correct value when present."""
        statement_json = statement_response_factory(
            schema_columns=[
                {"name": "str_col", "type": {"type": "VARCHAR", "nullable": False}},
                {
                    "name": "dec_col",
                    "type": {"type": "DEC", "nullable": True, "precision": 10, "scale": 2},
                },
            ]
        )
        statement = Statement.from_response(row_type_registry, statement_json)

        # (name, type_code, display_size, internal_size, precision, scale, null_ok)
        assert statement.description == [
            ("str_col", "VARCHAR", None, None, None, None, False),
            ("dec_col", "DEC", None, None, 10, 2, True),
        ]

    def test_description_absent(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that description property returns None when no schema(yet)."""
        statement_json = statement_response_factory(null_schema=True)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.description is None


class TestStatementProperties:
    """Tests for various Statement properties."""

    def test_compute_pool_id(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that compute_pool_id property returns correct value."""
        statement_json = statement_response_factory(compute_pool_id="test-pool-id")
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.compute_pool_id == "test-pool-id"

    def test_principal(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that principal property returns correct value."""
        statement_json = statement_response_factory(principal="test-principal")
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.principal == "test-principal"

    def test_phase_property(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that phase property returns correct Phase enum."""
        statement_json = statement_response_factory(phase="RUNNING")
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.phase == Phase.RUNNING

    def test_phase_when_deleted(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that phase property returns DELETED when statement is deleted."""
        statement_json = statement_response_factory()
        statement = Statement.from_response(row_type_registry, statement_json)
        # Simulate client-side deletion
        statement.set_deleted()
        assert statement.phase == Phase.DELETED
        assert statement.is_deleted

    @pytest.mark.parametrize(
        "phase,expected",
        [
            ("RUNNING", True),
            ("COMPLETED", False),
            ("STOPPED", False),
        ],
    )
    def test_is_running(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
        expected: bool,
    ):
        """Test that is_running property returns correct boolean."""
        statement_json = statement_response_factory(phase=phase)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.is_running == expected

    @pytest.mark.parametrize(
        "phase,expected_stopped,expected_stopping",
        [
            ("STOPPED", True, False),
            ("STOPPING", False, True),
            ("RUNNING", False, False),
            ("COMPLETED", False, False),
            ("FAILED", False, False),
        ],
    )
    def test_is_stopped_and_is_stopping(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
        expected_stopped: bool,
        expected_stopping: bool,
    ):
        """is_stopped is true only for STOPPED; is_stopping only for STOPPING."""
        statement_json = statement_response_factory(phase=phase)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.is_stopped == expected_stopped
        assert statement.is_stopping == expected_stopping

    def test_stop_requested_reflects_spec_stopped(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """stop_requested mirrors spec.stopped -- true once a stop has been requested, even while
        the phase still reports RUNNING (the server transitions phase asynchronously)."""
        not_yet = statement_response_factory(name="s", phase="RUNNING")
        assert not_yet["spec"]["stopped"] is False
        assert Statement.from_response(row_type_registry, not_yet).stop_requested is False

        requested = statement_response_factory(name="s", phase="RUNNING")
        requested["spec"]["stopped"] = True
        assert Statement.from_response(row_type_registry, requested).stop_requested is True

    def test_statement_holds_a_registry_not_a_connection(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """A parsed Statement is a value object plus the one thing it needs to convert ROWs; it
        no longer carries a live Connection."""
        statement = Statement.from_response(row_type_registry, statement_response_factory())

        assert statement.row_type_registry is row_type_registry
        assert not hasattr(statement, "connection")

    def test_type_converter_raises_if_no_schema(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that type_converter property raises if statement has no schema."""
        # Create a statement response with no schema.
        statement_json = statement_response_factory(null_schema=True)
        statement = Statement.from_response(row_type_registry, statement_json)

        with pytest.raises(
            InterfaceError,
            match="Cannot get type converter for statement with no schema.",
        ):
            _ = statement.type_converter

    def test_type_converter_returns_converter(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that type_converter property returns a StatementTypeConverter
        when schema is present."""
        statement_json = statement_response_factory()
        statement = Statement.from_response(row_type_registry, statement_json)

        type_converter = statement.type_converter
        assert isinstance(type_converter, StatementTypeConverter)

    def test_has_schema_for_query_statement(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that has_schema() returns True for query statements (SELECT, etc.)."""
        # SELECT is the default sql_kind in the factory
        statement_json = statement_response_factory(sql_kind="SELECT")
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.has_schema() is True
        assert statement.schema is not None

    def test_has_schema_for_ddl_statement(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that has_schema() returns False for DDL statements (CREATE TABLE, etc.)."""
        # DDL statements have null_schema=True (no result set)
        statement_json = statement_response_factory(sql_kind="CREATE_TABLE", null_schema=True)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.has_schema() is False
        assert statement.schema is None  # Legitimate None for DDL

    def test_has_schema_raises_when_traits_unavailable(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that has_schema() raises InterfaceError when traits are unavailable."""
        # FAILED statements have no traits
        statement_json = statement_response_factory(phase="FAILED")
        statement = Statement.from_response(row_type_registry, statement_json)

        # has_schema() should raise InterfaceError because it needs to check sql_kind
        # which requires traits to be available
        with pytest.raises(InterfaceError, match="Statement traits are not available"):
            statement.has_schema()

    def test_is_ddl_for_pure_ddl_statement(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_ddl() returns True for pure DDL statements."""
        statement_json = statement_response_factory(sql_kind="CREATE_TABLE", null_schema=True)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.is_ddl is True

    def test_is_ddl_for_impure_ddl_statement(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_ddl() returns True for impure DDL (CTAS)."""
        statement_json = statement_response_factory(sql_kind="CREATE_TABLE_AS", null_schema=True)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.is_ddl is True
        assert statement.has_schema() is False  # CTAS has no schema

    def test_is_ddl_for_query_statement(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_ddl() returns False for query statements."""
        statement_json = statement_response_factory(sql_kind="SELECT")
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.is_ddl is False

    def test_has_schema_for_ctas_statement(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that has_schema() returns False for CTAS statements."""
        statement_json = statement_response_factory(sql_kind="CREATE_TABLE_AS", null_schema=True)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.has_schema() is False
        assert statement.schema is None

    def test_ctas_is_impure_ddl(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that CTAS is DDL but not pure DDL (impure DDL that can stream)."""
        statement_json = statement_response_factory(sql_kind="CREATE_TABLE_AS", null_schema=True)
        statement = Statement.from_response(row_type_registry, statement_json)

        # CTAS is impure DDL: is_ddl=True, is_pure_ddl=False
        assert statement.is_ddl is True, "CTAS should be detected as DDL"
        assert statement.is_pure_ddl is False, "CTAS is impure DDL, not pure DDL"
        assert statement.has_schema() is False, "CTAS produces no result schema"

    @pytest.mark.parametrize(
        "phase,expected",
        [
            (Phase.COMPLETED, True),
            (Phase.FAILED, True),
            (Phase.STOPPED, True),
            (Phase.RUNNING, False),
            (Phase.PENDING, False),
            (Phase.DEGRADED, False),
            (Phase.DELETED, False),
        ],
    )
    def test_statement_is_deletable(
        self,
        phase: Phase,
        expected: bool,
        row_type_registry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test Statement.is_deletable property."""
        statement = Statement.from_response(
            row_type_registry,
            statement_response_factory(phase=phase.name),
        )
        assert statement.is_deletable == expected

    @pytest.mark.parametrize(
        "phase,expected",
        [
            (Phase.COMPLETED, False),
            (Phase.FAILED, False),
            (Phase.STOPPED, False),
            (Phase.RUNNING, False),
            (Phase.PENDING, False),
            (Phase.DEGRADED, True),
            (Phase.DELETED, False),
        ],
    )
    def test_statement_is_degraded(
        self,
        phase: Phase,
        expected: bool,
        row_type_registry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test Statement.is_degraded property."""
        statement = Statement.from_response(
            row_type_registry,
            statement_response_factory(phase=phase.name),
        )
        assert statement.is_degraded == expected

    @pytest.mark.parametrize(
        "is_append_only",
        [True, False],
    )
    def test_is_append_only_property(
        self,
        is_append_only: bool,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_append_only property returns correct value."""
        statement_json = statement_response_factory(is_append_only=is_append_only)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.is_append_only is is_append_only

    def test_is_append_only_raises_when_no_traits(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_append_only property raises InterfaceError when
        failed statement traits are missing."""

        statement_json = statement_response_factory(phase="FAILED")
        statement = Statement.from_response(row_type_registry, statement_json)

        with pytest.raises(
            InterfaceError,
            match="Statement traits are not available.",
        ):
            _ = statement.is_append_only

    def test_is_deleted_property(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_deleted property returns correct value."""
        statement_json = statement_response_factory()
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.is_deleted is False

        # Simulate deletion
        statement.set_deleted()
        assert statement.is_deleted is True

    @pytest.mark.parametrize(
        "sql_kind",
        [
            "SELECT",
            "INSERT",
        ],
    )
    def test_sql_kind_property(
        self,
        sql_kind: str,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that sql_kind property returns correct value."""
        statement_json = statement_response_factory(sql_kind=sql_kind)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.sql_kind == sql_kind

    def test_sql_kind_raises_when_no_traits(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that sql_kind property raises InterfaceError when
        failed statement traits are missing."""

        statement_json = statement_response_factory(phase="FAILED")
        statement = Statement.from_response(row_type_registry, statement_json)

        with pytest.raises(
            InterfaceError,
            match="Statement traits are not available.",
        ):
            _ = statement.sql_kind

    @pytest.mark.parametrize(
        "sql_kind,expected",
        [
            ("CREATE_TABLE", True),
            ("DROP_TABLE", True),
            ("CREATE_VIEW", True),
            ("DROP_VIEW", True),
            ("ALTER_TABLE", True),
            ("CREATE_MATERIALIZED_TABLE", True),
            ("CREATE_OR_ALTER_MATERIALIZED_TABLE", True),
            ("ALTER_MATERIALIZED_TABLE", True),
            ("DROP_MATERIALIZED_TABLE", True),
            ("SELECT", False),
            ("INSERT", False),
            ("UPDATE", False),
            ("DELETE", False),
        ],
    )
    def test_is_pure_ddl(
        self,
        sql_kind: str,
        expected: bool,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_pure_ddl property correctly identifies pure DDL statements."""
        statement_json = statement_response_factory(sql_kind=sql_kind)
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.is_pure_ddl == expected

    def test_is_pure_ddl_raises_when_no_traits(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_pure_ddl property raises InterfaceError when
        failed statement traits are missing."""

        statement_json = statement_response_factory(phase="FAILED")
        statement = Statement.from_response(row_type_registry, statement_json)

        with pytest.raises(
            InterfaceError,
            match="Statement traits are not available.",
        ):
            _ = statement.is_pure_ddl

    def test_scaling_status_present(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that scaling_status property returns the scaling status when present."""
        statement_json = statement_response_factory()
        # The default factory includes a scaling_status
        statement = Statement.from_response(row_type_registry, statement_json)

        scaling_status = statement.scaling_status
        assert isinstance(scaling_status, dict)
        assert "scaling_state" in scaling_status
        assert scaling_status["scaling_state"] == "OK"
        assert "last_updated" in scaling_status

    def test_scaling_status_absent(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that scaling_status property returns empty dict when absent."""
        statement_json = statement_response_factory()
        # Remove scaling_status from the response
        del statement_json["status"]["scaling_status"]
        statement = Statement.from_response(row_type_registry, statement_json)

        scaling_status = statement.scaling_status
        assert scaling_status == {}

    def test_scaling_status_with_pool_exhausted(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that scaling_status property correctly returns POOL_EXHAUSTED state."""
        statement_json = statement_response_factory(phase="PENDING")
        # Modify the scaling_status to indicate pool exhaustion
        statement_json["status"]["scaling_status"]["scaling_state"] = "POOL_EXHAUSTED"
        statement = Statement.from_response(row_type_registry, statement_json)

        scaling_status = statement.scaling_status
        assert scaling_status["scaling_state"] == "POOL_EXHAUSTED"

    @pytest.mark.parametrize(
        "phase,scaling_state,expected",
        [
            ("PENDING", "POOL_EXHAUSTED", True),
            ("PENDING", "OK", False),
            ("PENDING", "SCALING", False),
            ("RUNNING", "OK", False),
        ],
    )
    def test_is_pool_exhausted(
        self,
        phase: str,
        scaling_state: str,
        expected: bool,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_pool_exhausted property correctly identifies pool exhaustion state."""
        statement_json = statement_response_factory(phase=phase)
        statement_json["status"]["scaling_status"]["scaling_state"] = scaling_state
        statement = Statement.from_response(row_type_registry, statement_json)

        assert statement.is_pool_exhausted == expected

    def test_is_pool_exhausted_no_scaling_status(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_pool_exhausted returns False when scaling_status is absent."""
        statement_json = statement_response_factory(phase="PENDING")
        # Remove scaling_status entirely
        del statement_json["status"]["scaling_status"]
        statement = Statement.from_response(row_type_registry, statement_json)

        # Should return False when no scaling_status is present
        assert statement.is_pool_exhausted is False

    def test_is_pool_exhausted_no_scaling_state(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that is_pool_exhausted returns False when scaling_state is absent."""
        statement_json = statement_response_factory(phase="PENDING")
        # Remove just the scaling_state key
        del statement_json["status"]["scaling_status"]["scaling_state"]
        statement = Statement.from_response(row_type_registry, statement_json)

        # Should return False when scaling_state is not present
        assert statement.is_pool_exhausted is False


class TestWarnings:
    """Tests for Statement.warnings property."""

    def test_warnings_absent(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that warnings property returns an empty list when the key is absent."""
        statement_json = statement_response_factory()
        del statement_json["status"]["warnings"]
        statement = Statement.from_response(row_type_registry, statement_json)

        assert statement.warnings == []

    def test_warnings_empty(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that warnings property returns an empty list when the key is present but empty."""
        statement_json = statement_response_factory()

        statement = Statement.from_response(row_type_registry, statement_json)

        assert statement.warnings == []

    def test_warnings_present(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that warnings property parses a single warning into a StatementWarning."""
        statement_json = statement_response_factory(
            warnings=[
                {
                    "severity": "MODERATE",
                    "created_at": "2025-11-10T16:20:00Z",
                    "reason": "MISSING_WINDOW_START_END",
                    "message": (
                        "The statement is missing window start and end bounds which may "
                        "lead to unbounded state growth."
                    ),
                }
            ]
        )
        statement = Statement.from_response(row_type_registry, statement_json)

        assert statement.warnings == [
            StatementWarning(
                severity=WarningSeverity.MODERATE,
                severity_raw="MODERATE",
                created_at="2025-11-10T16:20:00Z",
                reason="MISSING_WINDOW_START_END",
                message=(
                    "The statement is missing window start and end bounds which may "
                    "lead to unbounded state growth."
                ),
            )
        ]

    def test_warnings_multiple_preserve_order(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that multiple warnings are all parsed and returned in response order."""
        statement_json = statement_response_factory(
            warnings=[
                {
                    "severity": "LOW",
                    "created_at": "2025-11-10T16:20:00Z",
                    "reason": "FIRST_REASON",
                    "message": "First message.",
                },
                {
                    "severity": "CRITICAL",
                    "created_at": "2025-11-10T16:21:00Z",
                    "reason": "SECOND_REASON",
                    "message": "Second message.",
                },
            ]
        )
        statement = Statement.from_response(row_type_registry, statement_json)

        warnings = statement.warnings
        assert len(warnings) == 2
        assert warnings == [
            StatementWarning(
                severity=WarningSeverity.LOW,
                severity_raw="LOW",
                created_at="2025-11-10T16:20:00Z",
                reason="FIRST_REASON",
                message="First message.",
            ),
            StatementWarning(
                severity=WarningSeverity.CRITICAL,
                severity_raw="CRITICAL",
                created_at="2025-11-10T16:21:00Z",
                reason="SECOND_REASON",
                message="Second message.",
            ),
        ]

    def test_warnings_unrecognized_severity_maps_to_unknown(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that a severity value not yet known to this driver parses to UNKNOWN
        instead of raising -- severity is documented as an extensible enum, so a future
        server-side severity shouldn't break response parsing."""
        statement_json = statement_response_factory(
            warnings=[
                {
                    "severity": "SOME_FUTURE_SEVERITY",
                    "created_at": "2025-11-10T16:20:00Z",
                    "reason": "SOME_REASON",
                    "message": "Some message.",
                }
            ]
        )
        statement = Statement.from_response(row_type_registry, statement_json)

        warnings = statement.warnings
        assert len(warnings) == 1
        assert warnings[0].severity is WarningSeverity.UNKNOWN
        assert warnings[0].severity_raw == "SOME_FUTURE_SEVERITY"

    def test_str_known_severity(self):
        """Test that str() of a warning with a known severity shows the enum value."""
        warning = StatementWarning(
            severity=WarningSeverity.CRITICAL,
            severity_raw="CRITICAL",
            created_at="2025-11-10T16:20:00Z",
            reason="MISSING_WINDOW_START_END",
            message="The statement is missing window start and end bounds.",
        )

        assert str(warning) == (
            "[CRITICAL] MISSING_WINDOW_START_END: "
            "The statement is missing window start and end bounds."
        )

    def test_str_unrecognized_severity_includes_raw_value(self):
        """Test that str() of a warning with an unrecognized severity surfaces the
        server's original severity string instead of just 'UNKNOWN', so callers that
        re-emit warnings (e.g. dbt-adapter logging) don't lose the server's value."""
        warning = StatementWarning(
            severity=WarningSeverity.UNKNOWN,
            severity_raw="SOME_FUTURE_SEVERITY",
            created_at="2025-11-10T16:20:00Z",
            reason="SOME_REASON",
            message="Some message.",
        )

        assert str(warning) == (
            "[UNKNOWN severity: SOME_FUTURE_SEVERITY] SOME_REASON: Some message."
        )


class TestStatementFromResponse:
    """Tests for Statement.from_response class method error paths."""

    def test_hates_unknown_status_phase(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that from_response raises on unknown status.phase."""
        with pytest.raises(OperationalError, match="Received an unknown phase for statement"):
            Statement.from_response(row_type_registry, statement_response_factory(phase="UNKNOWN"))

    def test_hates_missing_keys(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that from_response raises if required keys are missing."""
        incomplete_json = statement_response_factory()
        del incomplete_json["spec"]

        with pytest.raises(
            OperationalError, match="Error parsing statement response, missing 'spec'"
        ):
            Statement.from_response(row_type_registry, incomplete_json)

    def test_hates_non_failed_statement_without_traits(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that from_response raises defensively if a non-FAILED statement lacks traits.

        This is a defensive check that catches unexpected server API changes or bugs.
        FAILED statements should not have traits, but other phases should.
        """
        # Create a RUNNING statement without traits (this shouldn't happen)
        response = statement_response_factory(phase="RUNNING")
        response["status"]["traits"] = None

        with pytest.raises(
            OperationalError,
            match="Received statement .* in phase .* without traits.*unexpected",
        ):
            Statement.from_response(row_type_registry, response)

    @pytest.mark.parametrize(
        "make_traits_absent",
        [
            pytest.param(lambda status: status.update(traits=None), id="traits_null"),
            pytest.param(lambda status: status.pop("traits"), id="traits_key_missing"),
            pytest.param(lambda status: status.update(traits={}), id="traits_empty_dict"),
        ],
    )
    def test_allows_pending_statement_without_traits(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        make_traits_absent: Callable[[dict[str, Any]], None],
    ):
        """Test that from_response accepts a PENDING statement without traits.

        Confluent Cloud's documented initial response to a statement submission is a PENDING
        phase with no status.traits at all -- see #194. Traits only become available once the
        statement has been polled at least once. Cover the shapes the server might use to
        signal "no traits yet": an explicit `null`, the key being absent entirely, and an
        empty object (no fields parseable as traits).
        """
        response = statement_response_factory(phase="PENDING")
        make_traits_absent(response["status"])

        statement = Statement.from_response(row_type_registry, response)
        assert statement.traits is None
        assert statement.phase == Phase.PENDING

    def test_parses_row_result_schema(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that from_response correctly parses a statement response with
        a schema that includes a two-member ROW type column."""
        statement_json = statement_response_factory(
            schema_columns=[
                {
                    "name": "simple_row",
                    "type": {
                        "fields": [
                            {
                                "field_type": {"length": 5, "nullable": False, "type": "CHAR"},
                                "name": "EXPR$0",
                            },
                            {
                                "field_type": {"nullable": False, "type": "INTEGER"},
                                "name": "EXPR$1",
                            },
                        ],
                        "nullable": False,
                        "type": "ROW",
                    },
                }
            ]
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.schema is not None
        assert len(statement.schema.columns) == 1
        row_column = statement.schema.columns[0]
        assert row_column.name == "simple_row"
        assert row_column.type.type == "ROW"
        assert row_column.type.fields is not None
        assert len(row_column.type.fields) == 2
        field0 = row_column.type.fields[0]
        assert field0.name == "EXPR$0"
        assert field0.field_type.type == "CHAR"
        assert field0.field_type.length == 5
        assert field0.field_type.nullable is False
        field1 = row_column.type.fields[1]
        assert field1.name == "EXPR$1"
        assert field1.field_type.type == "INTEGER"
        assert field1.field_type.nullable is False


class TestSchemaParsing:
    """Tests for parsing Schema from Statement responses with realistic column type descriptions."""

    nullable_field_values = [True, False]

    SchemaFactory: TypeAlias = Callable[[list[dict[str, Any]]], Schema]

    @pytest.fixture()
    def schema_factory(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ) -> SchemaFactory:
        def _schema_maker(
            schema_columns: list[dict[str, Any]],
        ) -> Schema:
            statement_dict = statement_response_factory(
                schema_columns=schema_columns,
            )
            statement = Statement.from_response(row_type_registry, statement_dict)
            assert statement.schema is not None
            return statement.schema

        return _schema_maker

    @pytest.mark.parametrize("nullable", nullable_field_values)
    def test_int(self, schema_factory: SchemaFactory, nullable: bool):
        schema = schema_factory(
            [{"name": "id", "type": {"type": "INT", "nullable": nullable}}],
        )
        assert len(schema.columns) == 1
        id_column = schema.columns[0]
        assert id_column.name == "id"
        assert id_column.type.type == "INT"
        assert id_column.type.nullable == nullable

    @pytest.mark.parametrize("nullable", nullable_field_values)
    def test_string(self, schema_factory: SchemaFactory, nullable: bool):
        schema = schema_factory(
            [{"name": "name", "type": {"type": "STRING", "length": 100, "nullable": nullable}}],
        )
        assert len(schema.columns) == 1
        name_column = schema.columns[0]
        assert name_column.name == "name"
        assert name_column.type.type == "STRING"
        assert name_column.type.length == 100
        assert name_column.type.nullable == nullable

    @pytest.mark.parametrize("nullable", nullable_field_values)
    def test_decimal(self, schema_factory: SchemaFactory, nullable: bool):
        schema = schema_factory(
            [
                {
                    "name": "price",
                    "type": {"type": "DECIMAL", "precision": 10, "scale": 2, "nullable": nullable},
                }
            ],
        )
        assert len(schema.columns) == 1
        price_column = schema.columns[0]
        assert price_column.name == "price"
        assert price_column.type.type == "DECIMAL"
        assert price_column.type.precision == 10
        assert price_column.type.scale == 2
        assert price_column.type.nullable == nullable

    @pytest.mark.parametrize("nullable", nullable_field_values)
    def test_interval_day_to_second(self, schema_factory: SchemaFactory, nullable: bool):
        schema = schema_factory(
            [
                {
                    "name": "duration",
                    "type": {
                        "type": "INTERVAL_DAY_TO_SECOND",
                        "fractional_precision": 3,
                        "resolution": "DAY_TO_SECOND",
                        "nullable": nullable,
                    },
                }
            ],
        )
        assert len(schema.columns) == 1
        duration_column = schema.columns[0]
        assert duration_column.name == "duration"
        assert duration_column.type.type == "INTERVAL_DAY_TO_SECOND"
        assert duration_column.type.fractional_precision == 3
        assert duration_column.type.resolution == "DAY_TO_SECOND"
        assert duration_column.type.nullable == nullable

    @pytest.mark.parametrize("nullable", nullable_field_values)
    def test_row_type(self, schema_factory: SchemaFactory, nullable: bool):
        schema = schema_factory(
            [
                {
                    "name": "details",
                    "type": {
                        "type": "ROW",
                        "fields": [
                            {
                                "name": "age",
                                "field_type": {"type": "INT", "nullable": True},
                                "description": "Age in years",
                            },
                            {
                                "name": "address",
                                "field_type": {"type": "STRING", "length": 100, "nullable": True},
                                "description": "Residential address",
                            },
                        ],
                        "nullable": nullable,
                    },
                }
            ],
        )
        assert len(schema.columns) == 1
        details_column = schema.columns[0]
        assert details_column.name == "details"
        assert details_column.type.type == "ROW"
        assert details_column.type.nullable == nullable
        assert details_column.type.fields is not None
        assert len(details_column.type.fields) == 2

        age_field = details_column.type.fields[0]
        assert age_field.name == "age"
        assert age_field.field_type.type == age_field.type.type == "INT"
        assert age_field.type.nullable is True
        assert age_field.description == "Age in years"

        address_field = details_column.type.fields[1]
        assert address_field.name == "address"
        assert address_field.field_type.type == address_field.type.type == "STRING"
        assert address_field.type.length == 100
        assert address_field.type.nullable is True
        assert address_field.description == "Residential address"

    def test_multiple_columns(self, schema_factory: SchemaFactory):
        schema = schema_factory(
            [
                {"name": "id", "type": {"type": "INT", "nullable": False}},
                {"name": "name", "type": {"type": "STRING", "length": 50, "nullable": True}},
            ],
        )
        assert len(schema.columns) == 2
        assert [col.name for col in schema.columns] == ["id", "name"]

        # Don't bother about the rest, let the individual column tests handle that.


class TestStatementEndUserLabels:
    """Tests for Statement.end_user_labels property."""

    def test_labels_present(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that end_user_labels property returns correct prefix-stripped labels
        when present."""
        statement_json = statement_response_factory(
            labels={"user.confluent.io/foo": "true", "user.confluent.io/bar": "true"},
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.end_user_labels == ["foo", "bar"]

    def test_empty_labels(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that end_user_labels property returns empty list when labels are empty."""
        statement_json = statement_response_factory()
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.end_user_labels == []

    def test_missing_metadata_labels_dict_raises(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """Test that end_user_labels property raises when metadata has no labels member."""
        statement_json = statement_response_factory()
        # Remove end_user_labels from the response
        del statement_json["metadata"]["labels"]
        statement = Statement.from_response(row_type_registry, statement_json)
        with pytest.raises(InterfaceError):
            _ = statement.end_user_labels


class TestStatementCanFetchResults:
    """Comprehensive tests for Statement.can_fetch_results() method.

    Tests combinations of:
    - Execution modes: SNAPSHOT, SNAPSHOT_DDL, STREAMING_QUERY, STREAMING_DDL
    - Statement types: Pure DDL, CTAS, Bounded append-only, Bounded non-append-only, Unbounded
    - Phases: PENDING, RUNNING, COMPLETED, FAILED, STOPPED
    """

    @pytest.mark.parametrize("phase", ["PENDING"])
    def test_snapshot_mode_bounded_non_append_only_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In snapshot mode, a bounded non-append-only statement (e.g. an aggregation) isn't
        ready while PENDING."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=False,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.SNAPSHOT)

    @pytest.mark.parametrize("phase", ["RUNNING", "COMPLETED", "STOPPED", "FAILED"])
    def test_snapshot_mode_bounded_non_append_only_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In snapshot mode, a bounded non-append-only statement is ready from RUNNING on, like
        an append-only one: the server decides what /results serves, and early pages are
        correct (#357)."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=False,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.SNAPSHOT)

    @pytest.mark.parametrize("phase", ["PENDING"])
    def test_snapshot_mode_bounded_append_only_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In snapshot mode, bounded append-only queries are not ready until RUNNING."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.SNAPSHOT)

    @pytest.mark.parametrize("phase", ["RUNNING", "COMPLETED", "STOPPED", "FAILED"])
    def test_snapshot_mode_bounded_append_only_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In snapshot mode, a bounded+append-only query (e.g. a plain projection) is ready
        as soon as RUNNING rather than blocking until COMPLETED -- this is the #205 fix: the
        server has stable results available well before terminal, and this readiness now
        follows kind/trait logic identical to the streaming case."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.SNAPSHOT)

    @pytest.mark.parametrize("phase", ["PENDING", "RUNNING"])
    def test_snapshot_ddl_ctas_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """A snapshot-mode CTAS is a genuinely bounded, one-shot population job and must wait
        for terminal. CTAS reports no schema (like pure DDL), so it's gated by
        execution_mode rather than the is_bounded/is_append_only traits, which can't be
        trusted to tell a finite job from a perpetual one here (FSE-1021)."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
            sql_kind="CREATE_TABLE_AS",
            null_schema=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.SNAPSHOT_DDL)

    @pytest.mark.parametrize("phase", ["COMPLETED", "STOPPED", "FAILED"])
    def test_snapshot_ddl_ctas_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """A snapshot-mode CTAS is ready once it reaches a terminal state."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
            sql_kind="CREATE_TABLE_AS",
            null_schema=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.SNAPSHOT_DDL)

    @pytest.mark.parametrize("phase", ["PENDING", "RUNNING"])
    def test_snapshot_insert_into_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """A snapshot-mode INSERT INTO is a finite write that must wait for terminal before
        the write is guaranteed to have landed -- it reports the same bounded/append-only
        traits a ready-at-RUNNING SELECT would, but has no result schema (nothing to fetch),
        so it must not take the schema-having fast path (confirmed against a real server:
        RUNNING at t=7.34s, COMPLETED only at t=17.63s, see #205)."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
            sql_kind="INSERT_INTO",
            null_schema=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.SNAPSHOT)

    @pytest.mark.parametrize("phase", ["COMPLETED", "STOPPED", "FAILED"])
    def test_snapshot_insert_into_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """A snapshot-mode INSERT INTO is ready once it reaches a terminal state."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
            sql_kind="INSERT_INTO",
            null_schema=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.SNAPSHOT)

    @pytest.mark.parametrize("phase", ["RUNNING", "COMPLETED", "STOPPED", "FAILED"])
    def test_streaming_ddl_insert_into_pipeline_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """A streaming INSERT INTO ... SELECT (a background sink pipeline job, e.g. via
        execute_streaming_ddl) may run forever, so it's ready once RUNNING rather than
        waiting for a terminal phase that may never come -- same as streaming CTAS."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
            sql_kind="INSERT_INTO",
            null_schema=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.STREAMING_DDL)

    @pytest.mark.parametrize("phase", ["PENDING"])
    def test_streaming_ddl_insert_into_pipeline_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """A streaming INSERT INTO pipeline is not ready until RUNNING."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
            sql_kind="INSERT_INTO",
            null_schema=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.STREAMING_DDL)

    @pytest.mark.parametrize("phase", ["PENDING"])
    def test_streaming_query_bounded_non_append_only_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming mode, a bounded non-append-only query isn't ready while PENDING."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=False,
            sql_kind="SELECT",
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.STREAMING_QUERY)

    @pytest.mark.parametrize("phase", ["RUNNING", "COMPLETED", "STOPPED", "FAILED"])
    def test_streaming_query_bounded_non_append_only_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming mode, a bounded non-append-only query is ready from RUNNING on, so a
        bounded aggregation can be followed with changelog_compressor() while it runs (#357)."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=False,
            sql_kind="SELECT",
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.STREAMING_QUERY)

    @pytest.mark.parametrize("phase", ["PENDING"])
    def test_streaming_query_bounded_append_only_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming mode, bounded append-only queries are not ready until RUNNING."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.STREAMING_QUERY)

    @pytest.mark.parametrize("phase", ["RUNNING", "COMPLETED", "STOPPED", "FAILED"])
    def test_streaming_query_bounded_append_only_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming mode, bounded append-only queries are ready when RUNNING or terminal."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.STREAMING_QUERY)

    @pytest.mark.parametrize("phase", ["PENDING"])
    def test_streaming_query_unbounded_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming mode, unbounded queries are not ready until RUNNING."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=False,
            is_append_only=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.STREAMING_QUERY)

    @pytest.mark.parametrize("phase", ["RUNNING", "COMPLETED", "STOPPED", "FAILED"])
    def test_streaming_query_unbounded_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming mode, unbounded queries are ready when RUNNING or terminal."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=False,
            is_append_only=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.STREAMING_QUERY)

    @pytest.mark.parametrize(
        "sql_kind",
        [
            "CREATE_TABLE",
            "CREATE_MATERIALIZED_TABLE",
            "CREATE_OR_ALTER_MATERIALIZED_TABLE",
            "ALTER_MATERIALIZED_TABLE",
            "DROP_MATERIALIZED_TABLE",
        ],
    )
    @pytest.mark.parametrize("phase", ["PENDING", "RUNNING"])
    def test_streaming_ddl_pure_ddl_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
        sql_kind: str,
    ):
        """In streaming DDL mode, pure DDL must wait for terminal state.

        The four MATERIALIZED_TABLE kinds are included alongside CREATE_TABLE here. Three of
        them -- CREATE_MATERIALIZED_TABLE, CREATE_OR_ALTER_MATERIALIZED_TABLE, and
        ALTER_MATERIALIZED_TABLE -- kick off (or redeploy) a persistent background refresh job
        on completion, yet each statement's own phase still reliably reaches a terminal phase
        once that job is started (confirmed against a real environment -- unlike CTAS, which the
        Flink API traits currently mis-report as perpetually RUNNING, see is_bounded's Jan 2026
        bug note). DROP_MATERIALIZED_TABLE has no such background job to begin with -- it's a
        one-shot action like the other DROP_* kinds. All four belong in the same "must wait for
        terminal" bucket as the other pure DDL kinds.
        """
        statement_json = statement_response_factory(
            phase=phase,
            sql_kind=sql_kind,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.STREAMING_DDL)

    @pytest.mark.parametrize(
        "sql_kind",
        [
            "CREATE_TABLE",
            "CREATE_MATERIALIZED_TABLE",
            "CREATE_OR_ALTER_MATERIALIZED_TABLE",
            "ALTER_MATERIALIZED_TABLE",
            "DROP_MATERIALIZED_TABLE",
        ],
    )
    @pytest.mark.parametrize("phase", ["COMPLETED", "STOPPED", "FAILED"])
    def test_streaming_ddl_pure_ddl_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
        sql_kind: str,
    ):
        """In streaming DDL mode, pure DDL is ready in terminal states."""
        statement_json = statement_response_factory(
            phase=phase,
            sql_kind=sql_kind,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.STREAMING_DDL)

    @pytest.mark.parametrize("phase", ["PENDING"])
    def test_streaming_ddl_bounded_non_append_only_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming DDL mode, a bounded non-append-only query isn't ready while PENDING."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=False,
            sql_kind="SELECT",
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.STREAMING_DDL)

    @pytest.mark.parametrize("phase", ["RUNNING", "COMPLETED", "STOPPED", "FAILED"])
    def test_streaming_ddl_bounded_non_append_only_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming DDL mode, a bounded non-append-only query is ready from RUNNING (#357)."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=True,
            is_append_only=False,
            sql_kind="SELECT",
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.STREAMING_DDL)

    @pytest.mark.parametrize("phase", ["PENDING"])
    def test_streaming_ddl_unbounded_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming DDL mode, unbounded queries are not ready until RUNNING."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=False,
            is_append_only=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert not statement.can_fetch_results(ExecutionMode.STREAMING_DDL)

    @pytest.mark.parametrize("phase", ["RUNNING", "COMPLETED", "STOPPED", "FAILED"])
    def test_streaming_ddl_unbounded_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        phase: str,
    ):
        """In streaming DDL mode, unbounded queries are ready when RUNNING or terminal."""
        statement_json = statement_response_factory(
            phase=phase,
            is_bounded=False,
            is_append_only=True,
        )
        statement = Statement.from_response(row_type_registry, statement_json)
        assert statement.can_fetch_results(ExecutionMode.STREAMING_DDL)

    @pytest.mark.parametrize(
        "execution_mode",
        [ExecutionMode.SNAPSHOT, ExecutionMode.STREAMING_QUERY, ExecutionMode.STREAMING_DDL],
    )
    def test_pending_without_traits_not_ready(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        execution_mode: ExecutionMode,
    ):
        """A freshly-submitted PENDING statement has no traits yet (see #194) -- it must be
        reported as not-yet-ready rather than raising while probing trait-dependent properties
        like is_pure_ddl."""
        response = statement_response_factory(phase="PENDING")
        response["status"]["traits"] = None

        statement = Statement.from_response(row_type_registry, response)
        assert not statement.can_fetch_results(execution_mode)


class TestStatementDryRun:
    """A dry-run statement is validated and answered in the POST response, never stored."""

    @pytest.mark.parametrize(
        "value,expected",
        [("true", True), ("TRUE", True), (True, True), ("false", False), (False, False)],
    )
    def test_is_dry_run_reads_echoed_property(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
        value: Any,
        expected: bool,
    ):
        response = as_dry_run(statement_response_factory(), value)
        assert Statement.from_response(row_type_registry, response).is_dry_run is expected

    def test_is_dry_run_false_without_property(self, statement_factory: StatementFactory):
        assert statement_factory().is_dry_run is False

    def test_is_dry_run_false_when_properties_is_null(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        """`spec.properties` may come back as JSON null; is_dry_run must not raise."""
        response = statement_response_factory()
        response["spec"]["properties"] = None
        assert Statement.from_response(row_type_registry, response).is_dry_run is False

    def test_from_response_accepts_empty_uid(
        self,
        row_type_registry: RowTypeRegistry,
        statement_response_factory: StatementResponseFactory,
    ):
        response = as_dry_run(statement_response_factory(name="dry-1"))
        statement = Statement.from_response(row_type_registry, response)
        assert statement.statement_id == ""
        assert statement.name == "dry-1"

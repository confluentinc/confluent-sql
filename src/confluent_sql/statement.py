from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import Enum

from .exceptions import (
    ComputePoolExhaustedError,
    InterfaceError,
    OperationalError,
    StatementStoppedError,
)
from .execution_mode import ExecutionMode
from .statement_properties import Property
from .types import (
    ColumnTypeDefinition,
    FromResponseTypes,
    PropertiesDict,
    RowTypeRegistry,
    StatementTypeConverter,
    StrAnyDict,
)
from .utils import ExtensibleEnum

logger = logging.getLogger(__name__)


LABEL_PREFIX = "user.confluent.io/"
"""Required prefix for all end-user labels in statement metadata. When filtering statements by
label, users can provide just the end-user portion of the label (without the prefix) and this driver
will add the prefix before making API calls."""

HIDDEN_LABEL = "user.confluent.io/hidden"
"""Special label to mark a statement as hidden. Statements with this label are typically excluded
from default views in UIs and monitoring tools."""


class Op(Enum):
    """Row operation types for Flink SQL changelog streams.

    These operation types correspond to Apache Flink's RowKind enum and indicate
    the type of change for each row in a changelog stream. They are used when
    processing non-append-only streaming queries that can produce updates and deletions.

    For more information, see:
    https://nightlies.apache.org/flink/flink-docs-stable/api/java/org/apache/flink/types/RowKind.html
    """

    INSERT = 0
    """Insertion operation.

    Represents a new row being added to the result set.
    String representation: +I
    """

    UPDATE_BEFORE = 1
    """Update operation with the previous content of the updated row.

    This operation SHOULD occur together with UPDATE_AFTER for modelling
    an update that needs to retract the previous row first. Represents
    the "before" state of a row that is being updated.
    String representation: -U
    """

    UPDATE_AFTER = 2
    """Update operation with new content of the updated row.

    This operation CAN occur together with UPDATE_BEFORE for modelling
    an update that needs to retract the previous row first. Represents
    the "after" state of a row that has been updated.
    String representation: +U
    """

    DELETE = 3
    """Deletion operation.

    Represents a row being removed from the result set.
    String representation: -D
    """

    @property
    def treat_as_insert(self) -> bool:
        """True for the two additive changelog ops: INSERT (+I) and UPDATE_AFTER (+U).

        Both add a row spelling to the result set. Consumers that only care whether an event
        grows or shrinks the result set (e.g. a keyless compressor that cannot pair
        UPDATE_BEFORE with UPDATE_AFTER) can collapse the four ops to this insert/delete
        dichotomy. Every Op is exactly one of treat_as_insert or treat_as_delete.
        """
        return self in (Op.INSERT, Op.UPDATE_AFTER)

    @property
    def treat_as_delete(self) -> bool:
        """True for the two retracting changelog ops: UPDATE_BEFORE (-U) and DELETE (-D).

        Both remove a row spelling from the result set. See treat_as_insert for the rationale.
        """
        return self in (Op.UPDATE_BEFORE, Op.DELETE)

    def __str__(self):
        if self is self.INSERT:
            return "+I"
        elif self is self.UPDATE_BEFORE:
            return "-U"
        elif self is self.UPDATE_AFTER:
            return "+U"
        elif self is self.DELETE:
            return "-D"
        else:
            raise ValueError(
                f"Unknown value for Op: '{self.value}'. This is probably a bug"
            )  # pragma: no cover


class ChangelogRow:
    """A single row in a changelog stream, including changelog operation type
    and from-json row data."""

    __slots__ = ("op", "row")

    op: Op
    """The changelog operation type."""
    row: list[FromResponseTypes]
    """The row data as a list of from-response-api-json values."""

    def __init__(self, op: int, row: list[FromResponseTypes]):
        self.op = Op(op)
        self.row = row


class Phase(Enum):
    """Statement execution phases with terminal state detection."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    DELETING = "DELETING"
    FAILED = "FAILED"
    # This is not documented in the rest api docs, but mentioned here:
    # https://docs.confluent.io/cloud/current/flink/concepts/statements.html#flink-sql-statements
    DEGRADED = "DEGRADED"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"

    # This is only used internally,
    # never returned by the api.
    DELETED = "DELETED"

    def __init__(self, value: str) -> None:
        """Initialize Phase enum member."""
        self._value_ = value

    @property
    def is_terminal(self) -> bool:
        """Check if this phase is a terminal state (statement execution has ended).

        Terminal states are those where the statement is no longer executing and will
        not transition to any other state.

        Returns:
            True if the phase is COMPLETED, STOPPED, FAILED, or DELETED. False otherwise.
        """
        # Terminal phase values defined at class level
        return self.value in Phase._TERMINAL_PHASES  # type: ignore[attr-defined]


# Class-level constant defining terminal phases
Phase._TERMINAL_PHASES = frozenset({"COMPLETED", "STOPPED", "FAILED", "DELETED"})  # type: ignore[attr-defined]


class WarningSeverity(ExtensibleEnum):
    """Severity of a non-fatal warning reported for a statement.

    LOW: Informational only.
    MODERATE: May require user action; could cause a degraded statement if
        certain conditions apply.
    CRITICAL: Requires user action; will cause a degraded statement eventually.

    The API marks this an extensible enum, so an unrecognized value parses to `UNKNOWN`
    rather than raising -- a future server-side severity shouldn't break response parsing
    (see `ExtensibleEnum` in `utils.py`).
    """

    LOW = "LOW"
    MODERATE = "MODERATE"
    CRITICAL = "CRITICAL"
    UNKNOWN = "UNKNOWN"


@dataclass(kw_only=True)
class StatementWarning:
    """A non-fatal issue encountered during statement processing.

    Surfaced by the server under Statement.status.warnings; see
    Statement.warnings and Cursor.warnings.
    """

    severity: WarningSeverity
    """How severe the warning is."""
    severity_raw: str
    """The severity exactly as reported by the server, even when `severity` falls back to
    WarningSeverity.UNKNOWN for a value this driver doesn't recognize -- so callers that
    re-emit warnings (e.g. dbt-adapter logging) don't lose the server's actual value."""
    created_at: str
    """RFC3339 UTC timestamp string of when the warning was created, as returned by the
    server (left unparsed, consistent with other server-provided timestamps such as
    Statement.metadata's created_at/updated_at)."""
    reason: str
    """Machine-readable short, upper case summary delimited by underscore (e.g.
    MISSING_WINDOW_START_END)."""
    message: str
    """Human-readable description of the warning."""

    @classmethod
    def from_response(cls, data: StrAnyDict) -> StatementWarning:
        return cls(
            severity=WarningSeverity(data["severity"]),
            severity_raw=data["severity"],
            created_at=data["created_at"],
            reason=data["reason"],
            message=data["message"],
        )

    def __str__(self) -> str:
        severity_display = (
            f"UNKNOWN severity: {self.severity_raw}"
            if self.severity is WarningSeverity.UNKNOWN
            else self.severity.value
        )
        return f"[{severity_display}] {self.reason}: {self.message}"


@dataclass
class Statement:
    """Represents a Confluent SQL statement, including its metadata, spec, status,
    and parsed traits such as schema, sql kind, etc."""

    # SQL kinds that represent pure DDL statements (create/modify schema objects) which should
    # be waiting for a terminal state before the created/modified objects are usable.
    _PURE_DDL_KINDS = frozenset(
        {
            "CREATE_TABLE",
            "DROP_TABLE",
            "CREATE_VIEW",
            "DROP_VIEW",
            "ALTER_TABLE",
            # Three of the four MATERIALIZED_TABLE kinds below stretch "pure" a little: unlike
            # the other members, CREATE_MATERIALIZED_TABLE, CREATE_OR_ALTER_MATERIALIZED_TABLE,
            # and ALTER_MATERIALIZED_TABLE (a query-evolving ALTER, not just a metadata-only one)
            # also kick off (or redeploy) a persistent background refresh job that keeps running
            # long after this statement settles. But they still will reliably reach terminal
            # COMPLETED (or FAILED) phase independent of the background job, which is the one
            # thing this property actually gates. DROP_MATERIALIZED_TABLE needs no such stretch
            # -- like the other DROP_* kinds, it's a one-shot action with no background job.
            "CREATE_MATERIALIZED_TABLE",
            "CREATE_OR_ALTER_MATERIALIZED_TABLE",
            "ALTER_MATERIALIZED_TABLE",
            "DROP_MATERIALIZED_TABLE",
        }
    )

    # SQL kinds that represent impure DDL (produce no result set but will remain in RUNNING phase)
    _IMPURE_DDL_KINDS = frozenset({"CREATE_TABLE_AS"})

    # From the connection that produced this statement ...
    row_type_registry: RowTypeRegistry
    """Where ROW-typed result columns find (or create) their Python row classes."""

    # From the API response fields ...
    statement_id: str
    name: str
    spec: StrAnyDict
    status: StrAnyDict
    metadata: StrAnyDict
    # Parsed fields ...
    traits: Traits | None

    # Internal state
    _phase: Phase
    _deleted: bool = False

    @property
    def is_bounded(self) -> bool | None:
        """A bounded statement has a finite result set. It may either come from a snapshot query
        (those submitted in snapshot execution mode -- all such statements are bounded) or a
        streaming query with a defined end (need to find a good example here, but perhaps
        one selecting from a VALUES clause or whatnot).

        As of Jan 2026, streaming mode CREATE TABLE AS SELECT (CTAS) statements are being
        reported back wrongly as bounded, so this property should be used with caution unless
        considering other factors such as the current phase (such statements should never reach
        a terminal state on their own). This is captured as Jira FSE-1021.
        """
        return self._possible_traits().is_bounded

    def can_fetch_results(self, execution_mode: ExecutionMode) -> bool:
        """Check if results can be fetched from this statement based on execution mode.

        This method encapsulates all the complex readiness logic that depends on both
        the statement's characteristics and the execution mode in which it was submitted.

        Readiness is kind/trait-based (is_pure_ddl, schema) and applies identically to snapshot
        and streaming statements. A query with a result schema is ready as soon as it has traits,
        while still PENDING or RUNNING, whether or not it is bounded or append-only: the server
        decides what /results serves, its early pages are correct, and the result readers wait
        out a "not ready" answer and keep checking the statement's status while it is PENDING
        (#357). Status responses carry traits from the first poll after submission, so
        `Cursor.execute()` returns about as soon as the statement is accepted. A bounded
        changelog used to be held back until terminal, on a guess from #205 that live probes
        didn't bear out; follow one to its final state with changelog_compressor().

        The one exception is any statement with no result schema at all -- CTAS, INSERT INTO,
        and any other kind that produces no rows: is_bounded can't be trusted to tell a finite
        job from a perpetual one here (FSE-1021 -- streaming CTAS is reported bounded even
        though it's a perpetual background job; a plain INSERT is bounded and finite but reports
        the same append-only/bounded traits a ready-at-RUNNING SELECT would), so execution_mode
        remains the tiebreaker for schema-less statements specifically -- a snapshot CTAS/INSERT
        is a genuinely bounded, one-shot job that must reach terminal before its
        write/population is guaranteed to have landed, while its streaming counterpart runs
        forever and must be reported ready once RUNNING or callers would hang.

        Args:
            execution_mode: The execution mode (snapshot or streaming) the statement was
                submitted in.

        Returns:
            True if results can be fetched, False otherwise.
        """
        # Terminal states are always ready (COMPLETED, FAILED, STOPPED, DELETED)
        if self.phase.is_terminal:
            return True

        # Traits aren't sent on the initial PENDING response (see #194) -- without them, the
        # trait-dependent checks below (is_pure_ddl, schema) can't run yet, and a non-terminal
        # statement with no traits can't be ready to fetch results anyway.
        if self.traits is None:
            return False

        if self.is_pure_ddl:
            # Pure DDL must complete fully before the created/modified objects
            # are ready for use. Since we already checked is_terminal above, return False.
            return False

        if self.schema is None:
            # No result set to fetch (CTAS, INSERT INTO, or any other kind with no rows):
            # is_bounded/is_append_only can't be trusted to distinguish a finite job from a
            # perpetual one for these, so execution_mode is the tiebreaker instead.
            return not execution_mode.is_snapshot and self.phase == Phase.RUNNING

        # Any query with a result schema is ready while PENDING or RUNNING, bounded or not,
        # append-only or not: the server decides what /results serves, and its early pages are
        # correct (#357). The reader waits out "not ready" answers and watches a PENDING
        # statement's status. A changelog is followed to its final state with
        # changelog_compressor().
        return self.phase in (Phase.PENDING, Phase.RUNNING)

    @property
    def is_failed(self) -> bool:
        """Did the statement fail?"""
        return self.phase == Phase.FAILED

    @property
    def is_running(self) -> bool:
        return self.phase == Phase.RUNNING

    @property
    def is_stopping(self) -> bool:
        """Is the statement in the process of stopping (transient, settles to STOPPED)?"""
        return self.phase == Phase.STOPPING

    @property
    def is_stopped(self) -> bool:
        """Has the statement been stopped (terminal)?"""
        return self.phase == Phase.STOPPED

    @property
    def stop_requested(self) -> bool:
        """Has a stop been requested for this statement (spec.stopped is true)?

        This flips true as soon as the server accepts a stop request, which can be *before* the
        phase transitions away from RUNNING -- the phase change to STOPPING/STOPPED happens
        asynchronously. Useful for confirming a non-blocking stop_statement() call was accepted.
        """
        return bool(self.spec.get("stopped", False))

    @property
    def is_deletable(self) -> bool:
        """Check if the statement can be deleted safely."""
        return self.phase in {Phase.COMPLETED, Phase.FAILED, Phase.STOPPED}

    @property
    def is_dry_run(self) -> bool:
        """Was this statement submitted with `sql.dry-run` enabled?

        See `Connection.dry_run_statement` for details.
        """
        value = (self.spec.get("properties") or {}).get(Property.DRY_RUN)
        return str(value).lower() == "true"

    @property
    def is_degraded(self) -> bool:
        return self.phase is Phase.DEGRADED

    @property
    def scaling_status(self) -> StrAnyDict:
        """Get the scaling status from the statement status, if available."""
        scaling_status_dict: StrAnyDict | None = self.status.get("scaling_status")
        if scaling_status_dict is None:
            return {}
        else:
            return scaling_status_dict

    @property
    def warnings(self) -> list[StatementWarning]:
        """Get non-fatal warnings reported by the server for this statement, if any."""
        return [StatementWarning.from_response(w) for w in self.status.get("warnings", [])]

    @property
    def is_pool_exhausted(self) -> bool:
        """Is the statement currently pending and waiting for compute resources due to
        compute pool exhaustion?"""
        return (
            self.phase is Phase.PENDING
            and self.scaling_status.get("scaling_state") == "POOL_EXHAUSTED"
        )

    @property
    def phase(self) -> Phase:
        if self._deleted:
            return Phase.DELETED
        return self._phase

    @property
    def compute_pool_id(self) -> str:
        return self.spec["compute_pool_id"]

    @property
    def principal(self) -> str:
        return self.spec["principal"]

    @property
    def properties(self) -> PropertiesDict:
        """Get the statement properties (sql.state-ttl, sql.snapshot.mode, etc).

        Returns:
            Dictionary of statement properties. Keys are property names (e.g., "sql.snapshot.mode"),
            values are strings, integers, or booleans as defined by PropertiesDict.
        """
        return self.spec["properties"]

    @property
    def sql_kind(self) -> str:
        return self._possible_traits().sql_kind

    @property
    def is_pure_ddl(self) -> bool:
        """Check if this statement is a pure DDL statement that creates or modifies schema objects.

        Pure DDL statements need to complete fully before the created/modified objects
        are ready for use, unlike streaming queries or CTAS which are ready when RUNNING.

        "Pure" is stretched a little to also cover CREATE_MATERIALIZED_TABLE,
        CREATE_OR_ALTER_MATERIALIZED_TABLE, and ALTER_MATERIALIZED_TABLE (the query-evolving
        form -- see CREATE_OR_ALTER_MATERIALIZED_TABLE): their completion additionally kicks off
        (or redeploys) a persistent background refresh job that keeps running long after the
        statement settles, which isn't true of the other members. They earn the label anyway
        because they satisfy the one thing this property actually gates: the statement's own
        phase reliably reaches a terminal phase before the created/altered object is usable,
        rather than lingering in RUNNING the way CTAS does (see _PURE_DDL_KINDS for the
        confirming detail). DROP_MATERIALIZED_TABLE needs no such stretch -- like the other
        DROP_* kinds, it's a one-shot action with no background job of its own.

        Returns:
            True if the statement is one of: CREATE_TABLE, DROP_TABLE, CREATE_VIEW,
            DROP_VIEW, ALTER_TABLE, CREATE_MATERIALIZED_TABLE,
            CREATE_OR_ALTER_MATERIALIZED_TABLE, ALTER_MATERIALIZED_TABLE,
            DROP_MATERIALIZED_TABLE. False otherwise.
        """
        return self.sql_kind in self._PURE_DDL_KINDS

    @property
    def is_ddl(self) -> bool:
        """Check if this statement is any form of DDL (pure or impure).

        This includes pure DDL statements (must complete fully) and impure DDL like CTAS
        (can stream but produce no result set). Use is_pure_ddl to check completion requirements.

        Returns:
            True if the statement is pure DDL or impure DDL, False otherwise.

        Raises:
            InterfaceError: If traits are unavailable (statement not yet polled or failed).
        """
        kind = self.sql_kind  # derefence once to avoid multiple trait lookups in the sets below.
        return kind in self._PURE_DDL_KINDS or kind in self._IMPURE_DDL_KINDS

    @property
    def is_append_only(self) -> bool:
        """Will this statement's results changelog only have insert/append rows?"""

        return self._possible_traits().is_append_only

    @property
    def schema(self) -> Schema | None:
        """Get the result schema of this statement, if available.

        The schema describes the columns and their types in the statement's result set.
        Use has_schema() to check if this statement can produce a result set.

        **Availability:**
        - Query statements: Schema available after first server poll (None before)
        - DDL statements: Always None (no result set)
        - FAILED statements: None (traits not sent)

        Returns:
            Schema object, or None if this statement cannot produce a result set.

        Raises:
            InterfaceError: If traits are unavailable (statement not yet polled or failed).
        """
        return self._possible_traits().schema

    def has_schema(self) -> bool:
        """Check if this statement can have a result schema.

        A statement can have a schema if it's not a DDL statement. Query statements
        (SELECT, INSERT, etc.) produce result sets with schemas, while DDL statements
        (including CTAS) do not.

        This is different from checking if schema is currently populated. Use this to
        distinguish between:
        - **Legitimate None schema**: DDL statements (will never have schema)
        - **Unexpected None schema**: Query statements (should have schema after first poll)

        Returns:
            True if this statement can produce a schema (non-DDL query), False if it's DDL.

        Raises:
            InterfaceError: If traits are unavailable (statement not yet polled or failed).
        """
        return not self.is_ddl

    @property
    def description(self) -> list[tuple] | None:
        # This is required by the cursor object, see https://peps.python.org/pep-0249/#description
        # It's a list of 7-item tuples, the items represent:
        # (name, type_code, display_size, internal_size, precision, scale, null_ok)
        if self.schema is not None:
            return [
                (
                    col.name,
                    col.type.type,
                    None,  # display_size ???
                    None,  # internal_size ???
                    col.type.precision,
                    col.type.scale,
                    col.type.nullable,
                )
                for col in self.schema
            ]
        return None

    @property
    def is_deleted(self) -> bool:
        """Has this statement been explicitly deleted?"""
        return self._deleted

    def set_deleted(self):
        """Mark this statement as deleted."""
        self._deleted = True

    _type_converter: StatementTypeConverter | None = None
    """Cached SchemaTypeConverter for this statement's schema."""

    @property
    def type_converter(self) -> StatementTypeConverter:
        """Get or create the SchemaTypeConverter for this statement's schema.

        The converter handles conversion from JSON-from-API row values to Python values
        based on the statement's schema, for all columns in the result set.

        Should only be called after statement submission for statements that produce a result set,
        otherwise will raise InterfaceError.
        """
        if self.schema is None:
            raise InterfaceError("Cannot get type converter for statement with no schema.")

        if self._type_converter is None:
            self._type_converter = StatementTypeConverter(self.row_type_registry, self.schema)

        return self._type_converter

    @classmethod
    def from_response(cls, row_type_registry: RowTypeRegistry, response: StrAnyDict) -> Statement:
        """Create a Statement object from the JSON response returned by the statements API."""
        try:
            # Mandatory fields
            statement_id = response["metadata"]["uid"]
            name = response["name"]
            spec = response["spec"]
            status = response["status"]
            metadata = response["metadata"]

            # Check the phase first.
            try:
                phase = Phase(status["phase"])
            except ValueError as err:
                raise OperationalError(
                    f"Received an unknown phase for statement from the server: {status['phase']}. "
                    "This is probably a bug"
                ) from err

            # Parse traits, which includes the statement schema. Won't be present
            # if the statement failed, and may be `null`, absent, or `{}` while PENDING.
            traits = (
                Traits.from_response(status["traits"])
                if "traits" in status and status["traits"]
                else None
            )

            # Defensive check: non-failed, non-pending statements should have traits. FAILED
            # statements never get traits, and PENDING may or may not have traits. (see #194).
            if traits is None and phase not in (Phase.FAILED, Phase.PENDING):
                raise OperationalError(
                    f"Received statement '{name}' in phase {phase} without traits. "
                    "This is unexpected and likely indicates a server API change or bug."
                )
        except KeyError as e:
            raise OperationalError(f"Error parsing statement response, missing {e}.") from e

        return cls(row_type_registry, statement_id, name, spec, status, metadata, traits, phase)

    def _possible_traits(self) -> Traits:
        """Raise InterfaceError if traits are not available, else return them."""
        traits = self.traits
        if traits is None:
            raise InterfaceError("Statement traits are not available -- failed statement?")
        return traits

    @property
    def end_user_labels(self) -> list[str]:
        """Returns list of end-user labels for this statement, if available.
        End-user labels are labels that were provided by the user at statement
        submission time. They are included in the statement metadata with a
        "user.confluent.io/" prefix, which is stripped off in the returned list.

        If no end-user labels are available, empty list is returned. If metadata is
        not available, raises InterfaceError.
        """

        labels = self.metadata.get("labels")
        if labels is None:
            raise InterfaceError("Statement metadata labels are not available.")

        # strip the "user.confluent.io/" prefix from label keys to get the original end-user labels
        end_user_labels = []
        prefix_length = len(LABEL_PREFIX)

        # For reasons unknown to me, statement labels is modeled as a dict/object
        # in the API, even though currently only used as a set of strings
        # (the values are always "true").
        for key in labels:
            if key.startswith(LABEL_PREFIX):
                end_user_labels.append(key[prefix_length:])

        return end_user_labels


@dataclass(kw_only=True)
class Column:
    """Describes a column in a statement's result set.

    Each column represents a projected expression or field in the SELECT clause, including
    its name, data type, and optional description (from column comments).

    Columns are part of the schema, which is part of the statement's traits. See
    Statement.schema for notes on when schema information becomes available.
    """

    name: str
    """The column name (may be a user-provided alias or auto-generated expression label)."""
    type: ColumnTypeDefinition
    """The data type of the column (e.g., INTEGER, VARCHAR, ARRAY<STRING>, ROW(...), etc.)."""
    description: str | None = None
    """Optional description or comment for this column."""

    @classmethod
    def from_response(cls, data: StrAnyDict) -> Column:
        column_type = ColumnTypeDefinition.from_response(data["type"])
        return cls(name=data["name"], type=column_type, description=data.get("description"))


@dataclass(kw_only=True)
class Schema:
    """Schema describing the columns and types of a statement's result set.

    Used for type conversion and formatting rows as dicts. Present in Traits.schema
    for query statements; always None for DDL statements.
    """

    columns: list[Column]
    """The columns in the schema."""

    @classmethod
    def from_response(cls, data: StrAnyDict) -> Schema:
        columns = [Column.from_response(col) for col in data.get("columns", [])]
        return cls(columns=columns)

    def __iter__(self) -> Iterator[Column]:
        """Iterate over the columns in the schema."""
        return iter(self.columns)


@dataclass(kw_only=True)
class Traits:
    """Parsed statement traits from server response.

    Traits contain metadata about a statement including its schema, SQL kind, and
    whether it is append-only or bounded. They are populated from status.traits
    in the server response.

    **Availability:**
    Traits are None until the statement is polled from the server for the first time.
    The server does NOT send traits for FAILED statements. Once available, traits
    persist for the statement's lifetime.

    See Statement.schema property for schema availability notes.
    """

    connection_refs: list[str] | None
    """The names of connections that the SQL statement references (e.g., in FROM clauses)."""
    is_append_only: bool
    """Indicates the special case where results of a statement are insert/append only
       (indicating simple changelog parsing. May be either a streaming or batch/snapshot query.)."""
    is_bounded: bool
    """Does the result set have a bounded number of rows (aka not a streaming result?
       Implies is_append_only.)"""
    schema: Schema | None
    """The schema of the result set, describing columns and their types.

    None for: DDL statements (no result set), FAILED statements (traits not sent),
    or before first server poll. Schema is guaranteed available for query statements
    after the first poll.

    See Statement.schema property for usage notes.
    """
    sql_kind: str
    upsert_columns: list[int] | None
    """Zero-based indices of upsert columns, if any."""

    @classmethod
    def from_response(cls, data: StrAnyDict) -> Traits:
        schema_data = data.get("schema")
        schema = Schema.from_response(schema_data) if schema_data else None
        return cls(
            connection_refs=data.get("connection_refs"),
            is_append_only=data["is_append_only"],
            is_bounded=data["is_bounded"],
            schema=schema,
            sql_kind=data["sql_kind"],
            upsert_columns=data.get("upsert_columns"),
        )


def raise_if_broken(statement: Statement, cause: Callable[[], str | None] | None = None) -> None:
    """Raise if `statement` failed, is degraded or stopped; return if not. Shared by the cursor's
    readiness wait and the result readers, so a broken statement reads the same either way.

    `cause` is asked only for a FAILED statement: the latest message from its `/exceptions` list,
    which names a run-time failure's cause where the status detail only paraphrases it (None when
    there's none). Compute pool exhaustion is `raise_if_pool_exhausted`'s, since it deletes the
    statement.

    Raises:
        OperationalError: If the statement failed or is degraded.
        StatementStoppedError: If the statement is stopped (a subclass of OperationalError).
    """
    detail = statement.status.get("detail", "")
    if statement.is_failed:
        reason = cause() if cause is not None else None
        suffix = f" Cause: {reason}" if reason else ""
        raise OperationalError(f"Statement '{statement.name}' failed: {detail}{suffix}")

    # If the statement is degraded (unbounded and in a bad state), hmm.
    # For now, treat it as an error.
    if statement.is_degraded:
        raise OperationalError(f"Statement '{statement.name}' is in DEGRADED state: {detail}")

    # STOPPED is meant for a requested stop (Console, REST call, or another thread). But a
    # Confluent Cloud bug (FCP-5061) reports a snapshot statement that fails at run time as
    # STOPPED instead of FAILED, with the detail "This statement was stopped manually." That
    # detail is wrong then, but it's the best we can pass on until FCP-5061 is fixed. Either
    # way the statement stopped before it was ready, so it didn't succeed.
    if statement.is_stopped:
        raise StatementStoppedError(
            f"Statement '{statement.name}' stopped before it was ready: {detail}",
            statement_name=statement.name,
            statement=statement,
            phase=statement.phase,
        )


def raise_if_pool_exhausted(statement: Statement, delete: Callable[[], None]) -> None:
    """Raise `ComputePoolExhaustedError` if `statement` is PENDING for want of compute pool
    resources, first calling `delete()` to delete it (a failure to is logged, and reported in the
    error); return if not. Shared by the cursor's readiness wait and the result readers, which
    watch a statement that is still PENDING once execute() has returned (#357).
    """
    if not statement.is_pool_exhausted:
        return

    statement_deleted = False
    try:
        delete()
        statement_deleted = True
    except Exception as e:
        logger.error(f"Error deleting pool-exhausted statement {statement.name}: {e}")

    if statement_deleted:
        deletion_msg = "The statement has been deleted."
    else:
        deletion_msg = "The statement could not be deleted and may need manual cleanup."

    raise ComputePoolExhaustedError(
        f"Statement '{statement.name}' was not accepted for execution due to compute"
        f" pool exhaustion. {deletion_msg} Please retry your query.",
        statement_name=statement.name,
        statement_deleted=statement_deleted,
    )

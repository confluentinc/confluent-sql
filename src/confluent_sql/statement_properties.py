"""Discoverable, type-checkable enumerations of Flink SQL statement properties.

Statement properties are the `SET` options a statement is submitted with (`spec.properties` on the
wire). Callers can pass raw `str` keys and values, but this module curates the ones worth
discovering: the property *keys* as `Property`, and the fixed value sets as `PropertyValue`
subclasses. See the "Available SET options" reference:
https://docs.confluent.io/cloud/current/flink/reference/statements/set.html

Both `Property` and `PropertyValue` subclass `enum.StrEnum`. Members are genuine `str` instances:
they compare and hash as their wire string, so they drop straight into `PropertiesDict`, satisfy
the `isinstance(v, (str, int, bool))` validation in `validate_properties_dict`, JSON-serialize to
the bare wire string, and stringify to it in logs and error messages too -- all with no `.value`
unwrapping at the call site.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import Enum, StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, ClassVar

from .exceptions import InterfaceError
from .execution_mode import ExecutionMode

if TYPE_CHECKING:
    # Imported for annotations only: types.py imports the enums below, so a runtime import here
    # would close a cycle. `from __future__ import annotations` keeps the references lazy.
    from .types import PropertiesDict, PropertiesMapping


class Property(StrEnum):
    """A Flink SQL statement property key -- the `sql.*` options from the SET-options reference.

    Only statement-scoped `sql.*` keys are modeled; the `client.*` options from the same reference
    are gateway/client knobs, not statement properties, so they are deliberately omitted.
    """

    CURRENT_CATALOG = "sql.current-catalog"
    CURRENT_DATABASE = "sql.current-database"
    DRY_RUN = "sql.dry-run"
    INLINE_RESULT = "sql.inline-result"
    LOCAL_TIME_ZONE = "sql.local-time-zone"
    SNAPSHOT_MODE = "sql.snapshot.mode"
    SNAPSHOT_WRITE_MODE = "sql.snapshot.write-mode"
    STATE_TTL = "sql.state-ttl"
    INITIAL_OFFSET_FROM = "sql.tables.initial-offset-from"
    SCAN_BOUNDED_MODE = "sql.tables.scan.bounded.mode"
    SCAN_BOUNDED_TIMESTAMP_MILLIS = "sql.tables.scan.bounded.timestamp-millis"
    SCAN_IDLE_TIMEOUT = "sql.tables.scan.idle-timeout"
    SCAN_SOURCE_OPERATOR_PARALLELISM = "sql.tables.scan.source-operator-parallelism"
    SCAN_STARTUP_MODE = "sql.tables.scan.startup.mode"
    SCAN_STARTUP_SPECIFIC_OFFSETS = "sql.tables.scan.startup.specific-offsets"
    SCAN_STARTUP_TIMESTAMP_MILLIS = "sql.tables.scan.startup.timestamp-millis"
    SCAN_WATERMARK_ALIGNMENT_MAX_ALLOWED_DRIFT = (
        "sql.tables.scan.watermark-alignment.max-allowed-drift"
    )


DRIVER_OWNED_PROPERTIES: frozenset[Property] = frozenset(
    {Property.CURRENT_CATALOG, Property.CURRENT_DATABASE, Property.SNAPSHOT_MODE}
)
"""Statement properties the driver owns and overlays itself from connection/execution state (the
active catalog, database, and snapshot mode). They are not knobs a caller may set, so
`validate_properties_dict` rejects any of these appearing in a user-supplied properties dict rather
than silently letting the driver's overlay win. Kept in lockstep with the overlay that stamps
these keys (`Connection._build_statement_properties`) -- see the invariant test asserting the two
sets are equal."""


class PropertyValue(StrEnum):
    """Common base for enums of a property's fixed, enumerated value set.

    Gives every such value enum one shared identity to test against and lets `StatementProperties`
    (#163) treat them uniformly. Only properties with a documented fixed value set get a subclass;
    free-form values (catalog names, time zones, durations) stay plain.
    """


class SnapshotWriteMode(PropertyValue):
    """Values for `Property.SNAPSHOT_WRITE_MODE` -- the write mode for snapshot queries."""

    DEFAULT = "default"
    FAST_WRITE = "fast-write"  # disables exactly-once for performance; snapshot mode only


class SnapshotMode(PropertyValue):
    """Values for `Property.SNAPSHOT_MODE` -- whether a statement runs as a snapshot query."""

    NOW = "now"
    OFF = "off"


class ScanStartupMode(PropertyValue):
    """Values for `Property.SCAN_STARTUP_MODE` -- where Confluent-native table scans begin.

    This is Confluent's set, which is deliberately *not* Apache Flink's: Flink additionally offers
    `group-offsets` and defaults to it, whereas Confluent omits it and defaults to
    `earliest-offset`. `timestamp` requires `StatementProperties.scan_startup_timestamp_millis`
    as well. `specific-offsets` works only in a table's own options or a table hint such as
    `/*+ OPTIONS('scan.startup.mode'='specific-offsets', 'scan.startup.specific-offsets'='...') */`:
    as statement options, Confluent Cloud stores `sql.tables.scan.startup.specific-offsets` but
    never applies it, and the statement fails at submission. So `StatementProperties` rejects it.
    """

    EARLIEST_OFFSET = "earliest-offset"
    LATEST_OFFSET = "latest-offset"
    TIMESTAMP = "timestamp"
    SPECIFIC_OFFSETS = "specific-offsets"


class ScanBoundedMode(PropertyValue):
    """Values for `Property.SCAN_BOUNDED_MODE` -- where Confluent-native table scans end.

    Setting any mode but `unbounded` makes a streaming statement's table scans finite: e.g.
    `latest-offset` reads up to each partition's latest offset as of the start of consumption,
    then the statement can finish. `timestamp` requires
    `StatementProperties.scan_bounded_timestamp_millis` as well.

    A table's own `scan.bounded.mode` also accepts `specific-offsets`, but as a statement option
    it is rejected at submission ("Invalid value for option 'sql.tables.scan.bounded.mode'"), so
    it is not offered here.
    """

    LATEST_OFFSET = "latest-offset"
    TIMESTAMP = "timestamp"
    UNBOUNDED = "unbounded"


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

EpochMillisLike = datetime | int
"""A moment for the `*.timestamp-millis` options: a `datetime` (naive ones are taken as UTC) or a
raw count of milliseconds since the Unix epoch."""


def _to_epoch_millis(moment: EpochMillisLike) -> str:
    """Render a moment to the decimal epoch-milliseconds string the `*.timestamp-millis` options
    take. A naive `datetime` is taken as UTC; sub-millisecond precision is floored away (Kafka
    record timestamps are whole milliseconds). An `int` passes through unchecked: caveat emptor,
    as seconds where milliseconds are meant would go unnoticed."""
    if isinstance(moment, datetime):
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=UTC)
        return str((moment - _EPOCH) // timedelta(milliseconds=1))
    return str(moment)


def _to_flink_duration(delta: timedelta) -> str:
    """Render a `timedelta` to a Flink `Duration` string, e.g. `timedelta(hours=1)` -> `"3600 s"`.

    Whole seconds print as `"<n> s"`, otherwise `"<n> ms"`. Flink Durations bottom out at
    millisecond granularity, so a sub-millisecond `timedelta` would silently lose precision -- that
    raises instead, as does a negative duration (meaningless for the TTL this serves).
    """
    total_us = delta // timedelta(microseconds=1)
    if total_us < 0:
        raise ValueError(f"duration must be non-negative, got negative {delta!r}")
    if total_us % 1000 != 0:
        raise ValueError(f"duration has sub-millisecond precision Flink cannot express: {delta!r}")
    total_ms = total_us // 1000
    if total_ms % 1000 == 0:
        return f"{total_ms // 1000} s"
    return f"{total_ms} ms"


def _is_mode(value: object, wanted: str) -> bool:
    """Whether a scan mode field's value (enum member or raw str) is `wanted`. Flink matches enum
    option values case-insensitively, so a raw "TIMESTAMP" is the `timestamp` mode too."""
    return isinstance(value, str) and value.lower() == wanted


@dataclass(frozen=True, kw_only=True)
class StatementProperties:
    """Typed, validated view over a curated subset of Flink SET options.

    Unset fields (None) are omitted entirely; only explicitly set options are emitted, so this
    never fights the driver-owned overlay (catalog/database/snapshot.mode) or pins a server default.
    An `extra` dict is the escape hatch for options this class does not yet model -- and *only* for
    those: putting a modeled option's key in `extra` raises, so each property has exactly one
    spelling.

    The enum-typed fields also accept a raw `str` for forward compatibility: a Flink-side value this
    driver doesn't model yet can be passed directly on the field rather than smuggled through
    `extra`. A `PropertyValue` from the *wrong* property (e.g. a `SnapshotMode` on
    `snapshot_write_mode`) is a category error and is rejected at construction.

    The scan fields (`scan_startup_mode`, `scan_startup_timestamp_millis`, `scan_bounded_mode`,
    `scan_bounded_timestamp_millis`) apply to streaming statements only. A snapshot statement reads
    the whole table and silently ignores them, so executing one with any of them set raises.

    Field definitions and defaults track the Flink "Available SET options" reference:
    https://docs.confluent.io/cloud/current/flink/reference/statements/set.html#available-set-options
    """

    snapshot_write_mode: SnapshotWriteMode | str | None = None
    """`sql.snapshot.write-mode` (server default `"default"`): write mode for snapshot queries.
    `"fast-write"` trades exactly-once delivery for speed. Valid only in snapshot mode."""

    state_ttl: timedelta | None = None
    """`sql.state-ttl` (server default 0 ms, meaning no expiry): the minimum time idle state --
    state that hasn't been updated -- is retained before it becomes eligible for clearance (the
    system decides the actual clearance moment after this interval). Rendered to a Flink duration
    string."""

    scan_startup_mode: ScanStartupMode | str | None = None
    """`sql.tables.scan.startup.mode` (server default: the table's own): overwrites
    `scan.startup.mode` for Confluent-native tables in newly created queries. Not applied to a table
    that already uses a non-default value. Streaming statements only: refused for a snapshot one,
    which silently ignores it."""

    scan_startup_timestamp_millis: EpochMillisLike | None = None
    """`sql.tables.scan.startup.timestamp-millis`: where scans begin when `scan_startup_mode` is
    `timestamp`, and only then (each requires the other). A `datetime` (naive taken as UTC) or raw
    epoch milliseconds; rendered as epoch milliseconds. The check matters: Confluent Cloud accepts a
    `timestamp` startup mode with no timestamp and silently reads from the beginning. Streaming
    statements only."""

    scan_bounded_mode: ScanBoundedMode | str | None = None
    """`sql.tables.scan.bounded.mode` (server default: the table's own, normally unbounded):
    overwrites `scan.bounded.mode` for Confluent-native tables in newly created queries, making a
    streaming statement's scans finite. Not applied to a table that already uses a non-default
    value. Streaming statements only: refused for a snapshot one, which silently ignores it."""

    scan_bounded_timestamp_millis: EpochMillisLike | None = None
    """`sql.tables.scan.bounded.timestamp-millis`: where scans end when `scan_bounded_mode` is
    `timestamp`, and only then (each requires the other). A `datetime` (naive taken as UTC) or raw
    epoch milliseconds; rendered as epoch milliseconds. Streaming statements only."""

    local_time_zone: str | None = None
    """`sql.local-time-zone` (server default `"UTC"`): the time zone used when converting
    `TIMESTAMP_LTZ` to types without a zone (`TIMESTAMP`, `TIME`, or `STRING`). A TZDB id like
    `"America/Los_Angeles"` or a fixed offset like `"GMT+03:00"`."""

    extra: PropertiesMapping = field(default_factory=dict)
    """Escape hatch for SET options not modeled as a typed field above -- raw wire keys to values.
    May not carry a key a typed field already models; doing so raises at construction. Accepts any
    mapping at construction and is copied into a read-only one, so the instance stays as frozen as
    its fields -- hence the read-only `PropertiesMapping` annotation (not `PropertiesDict`)."""

    _STREAMING_ONLY_FIELDS: ClassVar[tuple[str, ...]] = (
        "scan_startup_mode",
        "scan_startup_timestamp_millis",
        "scan_bounded_mode",
        "scan_bounded_timestamp_millis",
    )
    """Fields a snapshot statement silently ignores: it reads the whole table, whatever scan
    positions it is given (in statement options or a table hint alike)."""

    _MODELED_KEY_TO_FIELD: ClassVar[dict[Property, str]] = {
        Property.SNAPSHOT_WRITE_MODE: "snapshot_write_mode",
        Property.STATE_TTL: "state_ttl",
        Property.SCAN_STARTUP_MODE: "scan_startup_mode",
        Property.SCAN_STARTUP_TIMESTAMP_MILLIS: "scan_startup_timestamp_millis",
        Property.SCAN_BOUNDED_MODE: "scan_bounded_mode",
        Property.SCAN_BOUNDED_TIMESTAMP_MILLIS: "scan_bounded_timestamp_millis",
        Property.LOCAL_TIME_ZONE: "local_time_zone",
    }
    """Every property this class models as a typed field, mapped to that field's name -- the source
    of truth for both rejecting `extra` collisions and naming the field to use instead."""

    def __post_init__(self) -> None:
        self._reject_wrong_enum("snapshot_write_mode", self.snapshot_write_mode, SnapshotWriteMode)
        self._reject_wrong_enum("scan_startup_mode", self.scan_startup_mode, ScanStartupMode)
        self._reject_wrong_enum("scan_bounded_mode", self.scan_bounded_mode, ScanBoundedMode)
        self._reject_wrong_field_types()
        self._reject_unusable_startup_mode()
        for mode_field, mode_value, payload_field in (
            ("scan_startup_mode", "timestamp", "scan_startup_timestamp_millis"),
            ("scan_bounded_mode", "timestamp", "scan_bounded_timestamp_millis"),
        ):
            self._reject_mode_payload_mismatch(mode_field, mode_value, payload_field)
        self._reject_extra_collisions()
        # Snapshot extra into a read-only mapping so the collision check above can't be voided by
        # mutating extra after construction. object.__setattr__ is the frozen escape hatch.
        object.__setattr__(self, "extra", MappingProxyType(dict(self.extra)))

    @staticmethod
    def _reject_wrong_enum(field_name: str, value: object, expected: type[PropertyValue]) -> None:
        """Reject any Enum that isn't the field's own value enum; a raw str always passes.

        Checks `Enum`, not just `PropertyValue`: every `StrEnum` member (including a
        `Property` *key*) is also a `str`, so narrowing to `PropertyValue` would let a stray
        `Property` slip past both this and the str type check and serialize as a bogus wire value.
        """
        if isinstance(value, Enum) and not isinstance(value, expected):
            raise InterfaceError(
                f"{field_name} was given a {type(value).__name__}; "
                f"expected a {expected.__name__} or a raw str"
            )

    def _reject_wrong_field_types(self) -> None:
        """Reject a field given the wrong Python type, so a bad value surfaces as a consistent
        InterfaceError here rather than a TypeError deep in rendering (e.g. a str `state_ttl`
        reaching `_to_flink_duration`). Enum-typed fields accept their bare `str` too."""
        self._reject_wrong_type(
            "snapshot_write_mode",
            self.snapshot_write_mode,
            str,
            "a SnapshotWriteMode, a raw str, or None",
        )
        self._reject_wrong_type(
            "scan_startup_mode",
            self.scan_startup_mode,
            str,
            "a ScanStartupMode, a raw str, or None",
        )
        self._reject_wrong_type(
            "scan_bounded_mode",
            self.scan_bounded_mode,
            str,
            "a ScanBoundedMode, a raw str, or None",
        )
        self._reject_wrong_type("state_ttl", self.state_ttl, timedelta, "a timedelta or None")
        for name in ("scan_startup_timestamp_millis", "scan_bounded_timestamp_millis"):
            value = getattr(self, name)
            # bool is an int subclass, but True is no timestamp.
            if isinstance(value, bool):
                raise InterfaceError(f"{name} must be a datetime, an int, or None, got bool")
            self._reject_wrong_type(name, value, (datetime, int), "a datetime, an int, or None")
        self._reject_wrong_type("local_time_zone", self.local_time_zone, str, "a str or None")
        if not isinstance(self.extra, Mapping):
            raise InterfaceError(f"extra must be a mapping, got {type(self.extra).__name__}")

    @staticmethod
    def _reject_wrong_type(
        field_name: str, value: object, expected: type | tuple[type, ...], description: str
    ) -> None:
        """Reject a non-None field value that isn't an instance of `expected`; None is always ok."""
        if value is not None and not isinstance(value, expected):
            raise InterfaceError(f"{field_name} must be {description}, got {type(value).__name__}")

    def _reject_unusable_startup_mode(self) -> None:
        """`specific-offsets` can't work as a statement option (see ScanStartupMode), so fail here,
        before submission, pointing at the table hint that does work."""
        if _is_mode(self.scan_startup_mode, ScanStartupMode.SPECIFIC_OFFSETS):
            raise InterfaceError(
                "scan_startup_mode='specific-offsets' doesn't take effect as a statement option "
                "(Confluent Cloud never applies sql.tables.scan.startup.specific-offsets); use a "
                "table hint instead: /*+ OPTIONS('scan.startup.mode'='specific-offsets', "
                "'scan.startup.specific-offsets'='partition:0,offset:42') */"
            )

    def _reject_mode_payload_mismatch(
        self, mode_field: str, mode_value: str, payload_field: str
    ) -> None:
        """A scan mode value that needs a payload, and that payload's field, require each other.
        Compares by wire string, case-insensitively as Flink does, so the enum member and a raw
        str in any case behave the same."""
        mode = getattr(self, mode_field)
        payload = getattr(self, payload_field)
        is_that_mode = _is_mode(mode, mode_value)
        if is_that_mode and payload is None:
            raise InterfaceError(f"{mode_field}='{mode_value}' requires {payload_field}")
        if payload is not None and not is_that_mode:
            raise InterfaceError(
                f"{payload_field} requires {mode_field}='{mode_value}', got {mode_field}="
                + ("None" if mode is None else f"'{mode}'")
            )

    def _reject_streaming_only_fields_in(self, execution_mode: ExecutionMode) -> None:
        """Raise if this is for a snapshot statement and any streaming-only field is set."""
        if not execution_mode.is_snapshot:
            return
        set_fields = [f for f in self._STREAMING_ONLY_FIELDS if getattr(self, f) is not None]
        if set_fields:
            raise InterfaceError(
                f"StatementProperties scan options are streaming-only, but a snapshot statement "
                f"was given {', '.join(set_fields)}: it reads the whole table and Confluent Cloud "
                "silently ignores scan positions. Use a streaming cursor, or leave them unset."
            )

    def _reject_extra_collisions(self) -> None:
        """Reject any `extra` key a typed field already models -- one spelling per property."""
        for key in self.extra:
            field_name = self._MODELED_KEY_TO_FIELD.get(key)  # type: ignore[arg-type]
            if field_name is not None:
                raise InterfaceError(
                    f"extra may not contain '{key}'; set it via the {field_name} field instead"
                )

    def to_properties_dict(self) -> PropertiesDict:
        """Render to the wire properties dict: `extra` first, then each set typed field on top.

        Typed values are assigned directly, not via `.value`, so an enum member and a raw
        forward-compat string both serialize correctly (`StrEnum` members are wire strings).
        """
        props: PropertiesDict = dict(self.extra)
        if self.snapshot_write_mode is not None:
            props[Property.SNAPSHOT_WRITE_MODE] = self.snapshot_write_mode
        if self.state_ttl is not None:
            props[Property.STATE_TTL] = _to_flink_duration(self.state_ttl)
        if self.scan_startup_mode is not None:
            props[Property.SCAN_STARTUP_MODE] = self.scan_startup_mode
        if self.scan_startup_timestamp_millis is not None:
            props[Property.SCAN_STARTUP_TIMESTAMP_MILLIS] = _to_epoch_millis(
                self.scan_startup_timestamp_millis
            )
        if self.scan_bounded_mode is not None:
            props[Property.SCAN_BOUNDED_MODE] = self.scan_bounded_mode
        if self.scan_bounded_timestamp_millis is not None:
            props[Property.SCAN_BOUNDED_TIMESTAMP_MILLIS] = _to_epoch_millis(
                self.scan_bounded_timestamp_millis
            )
        if self.local_time_zone is not None:
            props[Property.LOCAL_TIME_ZONE] = self.local_time_zone
        return props


def validate_properties_dict(
    properties: PropertiesDict | StatementProperties | None,
    *,
    execution_mode: ExecutionMode,
) -> PropertiesDict:
    """Normalize and validate a caller-supplied `properties` argument into a fresh wire dict.

    Accepts a raw `PropertiesDict`, a `StatementProperties` (downgraded via `to_properties_dict()`),
    or `None` (treated as empty). Validates that the result is a dict, every key is a `str`, every
    value is `str | int | bool`, and no key is in `DRIVER_OWNED_PROPERTIES` -- those are stamped by
    the driver's own connection/execution overlay and are not a caller knob.

    A `StatementProperties` with any streaming-only (scan) field set is also rejected when
    `execution_mode` is a snapshot one, which would silently ignore it. `execution_mode` is
    required and keyword-only so no caller can skip that check by omission. A raw dict is not
    checked for this: it stays the unchecked escape hatch.

    Always returns a dict distinct from any dict the caller passed in, so a subsequent overlay step
    can add keys without mutating caller state.

    Raises:
        InterfaceError: if `properties` is not a dict/StatementProperties/None, a key isn't a str,
            a value isn't str/int/bool, a key is driver-owned, or a snapshot statement's
            `StatementProperties` sets a scan field.
    """
    if properties is None:
        return {}

    if not isinstance(properties, (dict, StatementProperties)):
        raise InterfaceError(
            f"properties must be a dict or StatementProperties, got {type(properties).__name__}"
        )

    # to_properties_dict() already hands back a dict fresh from this call, owned by no one else --
    # copying it again below would just be a second allocation for nothing. A raw dict, in
    # contrast, is the caller's own object and must be copied before we or the overlay step touch
    # it.
    if downgraded_from_statement_properties := isinstance(properties, StatementProperties):
        properties._reject_streaming_only_fields_in(execution_mode)
        properties = properties.to_properties_dict()

    for key, value in properties.items():
        if not isinstance(key, str):
            raise InterfaceError(
                f"properties keys must be strings, got {type(key).__name__} for key {key!r}"
            )
        if not isinstance(value, (str, int, bool)):
            raise InterfaceError(
                f"properties values must be str, int, or bool, "
                f"got {type(value).__name__} for key {key!r}"
            )
        if key in DRIVER_OWNED_PROPERTIES:
            raise InterfaceError(f"'{key}' is a reserved system property.")

    return properties if downgraded_from_statement_properties else dict(properties)

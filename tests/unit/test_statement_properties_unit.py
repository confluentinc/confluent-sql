"""Unit tests for the statement_properties enumerations (Issue #162)."""

import json
import re
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest

import confluent_sql
from confluent_sql import InterfaceError
from confluent_sql.execution_mode import ExecutionMode
from confluent_sql.statement_properties import (
    DRIVER_OWNED_PROPERTIES,
    Property,
    PropertyValue,
    ScanBoundedMode,
    ScanStartupMode,
    SnapshotMode,
    SnapshotWriteMode,
    StatementProperties,
    _to_flink_duration,
    validate_properties_dict,
)

# Every sql.* statement key from the "Available SET options" table, verbatim off the wire.
# (The client.* options are gateway/client knobs, not statement properties, and are excluded.)
EXPECTED_PROPERTY_KEYS = {
    "sql.current-catalog",
    "sql.current-database",
    "sql.dry-run",
    "sql.inline-result",
    "sql.local-time-zone",
    "sql.snapshot.mode",
    "sql.snapshot.write-mode",
    "sql.state-ttl",
    "sql.tables.initial-offset-from",
    "sql.tables.scan.bounded.mode",
    "sql.tables.scan.bounded.timestamp-millis",
    "sql.tables.scan.idle-timeout",
    "sql.tables.scan.source-operator-parallelism",
    "sql.tables.scan.startup.mode",
    "sql.tables.scan.startup.specific-offsets",
    "sql.tables.scan.startup.timestamp-millis",
    "sql.tables.scan.watermark-alignment.max-allowed-drift",
}


class TestProperty:
    """The Property key enum: exact wire strings and complete, drift-proof membership."""

    def test_property_key_set_is_exactly_the_documented_sql_options(self):
        """Property must name every sql.* SET option and no extras -- catches add/drop drift."""
        assert {member.value for member in Property} == EXPECTED_PROPERTY_KEYS

    @pytest.mark.parametrize(
        ("member", "wire_key"),
        [
            (Property.CURRENT_CATALOG, "sql.current-catalog"),
            (Property.CURRENT_DATABASE, "sql.current-database"),
            (Property.SNAPSHOT_MODE, "sql.snapshot.mode"),
            (Property.SNAPSHOT_WRITE_MODE, "sql.snapshot.write-mode"),
            (Property.STATE_TTL, "sql.state-ttl"),
            (Property.LOCAL_TIME_ZONE, "sql.local-time-zone"),
            (Property.SCAN_STARTUP_MODE, "sql.tables.scan.startup.mode"),
            (Property.SCAN_BOUNDED_MODE, "sql.tables.scan.bounded.mode"),
        ],
    )
    def test_property_member_pins_exact_wire_key(self, member, wire_key):
        """A Property member's value and its str-equality both equal the wire key exactly."""
        assert member.value == wire_key
        assert member == wire_key

    def test_property_member_is_a_plain_str(self):
        """Property members are str subclass instances, so they drop into PropertiesDict/JSON."""
        assert isinstance(Property.SNAPSHOT_WRITE_MODE, str)

    def test_property_member_stringifies_to_wire_key_not_python_name(self):
        """str()/f-string of a member yields the wire key, not 'Property.SNAPSHOT_MODE' --
        so a member interpolated into a log line or error message reads correctly."""
        assert str(Property.SNAPSHOT_MODE) == "sql.snapshot.mode"
        assert f"{Property.SNAPSHOT_MODE}" == "sql.snapshot.mode"


class TestPropertyValues:
    """The value enums: exact wire values, a shared PropertyValue base, and bare-member JSON."""

    @pytest.mark.parametrize(
        ("member", "wire_value"),
        [
            (SnapshotWriteMode.DEFAULT, "default"),
            (SnapshotWriteMode.FAST_WRITE, "fast-write"),
            (SnapshotMode.NOW, "now"),
            (SnapshotMode.OFF, "off"),
        ],
    )
    def test_value_member_pins_exact_wire_value(self, member, wire_value):
        """Each value enum member's value and str-equality both equal the wire value exactly."""
        assert member.value == wire_value
        assert member == wire_value

    @pytest.mark.parametrize("value_enum", [SnapshotWriteMode, SnapshotMode])
    def test_value_enums_share_property_value_base(self, value_enum):
        """Every value enum derives from PropertyValue, the common statement-property-value base."""
        assert issubclass(value_enum, PropertyValue)

    def test_bare_members_json_serialize_to_wire_strings(self):
        """A dict keyed/valued by bare enum members serializes to the exact wire JSON --
        no .value unwrapping required by callers."""
        payload = {Property.SNAPSHOT_WRITE_MODE: SnapshotWriteMode.FAST_WRITE}
        assert json.loads(json.dumps(payload)) == {"sql.snapshot.write-mode": "fast-write"}


class TestScanStartupMode:
    """The scan.startup.mode value enum -- Confluent's set, which is not Apache Flink's."""

    @pytest.mark.parametrize(
        ("member", "wire_value"),
        [
            (ScanStartupMode.EARLIEST_OFFSET, "earliest-offset"),
            (ScanStartupMode.LATEST_OFFSET, "latest-offset"),
            (ScanStartupMode.TIMESTAMP, "timestamp"),
            (ScanStartupMode.SPECIFIC_OFFSETS, "specific-offsets"),
        ],
    )
    def test_member_pins_exact_wire_value(self, member, wire_value):
        """Each member's value and str-equality both equal the wire value exactly."""
        assert member.value == wire_value
        assert member == wire_value

    def test_derives_from_property_value(self):
        assert issubclass(ScanStartupMode, PropertyValue)

    def test_is_exactly_the_four_offered_modes(self):
        """`group-offsets` is left out on purpose: Confluent Cloud's statement-level parser
        accepts it, but live it fails a SELECT and stalls an INSERT (see the ScanStartupMode
        docstring). Guard against it creeping back in from the parser's list or Apache Flink's
        default."""
        assert {member.value for member in ScanStartupMode} == {
            "earliest-offset",
            "latest-offset",
            "timestamp",
            "specific-offsets",
        }


class TestScanBoundedMode:
    """The scan.bounded.mode value enum -- Confluent's set, limited to what a SET can complete."""

    @pytest.mark.parametrize(
        ("member", "wire_value"),
        [
            (ScanBoundedMode.LATEST_OFFSET, "latest-offset"),
            (ScanBoundedMode.TIMESTAMP, "timestamp"),
            (ScanBoundedMode.UNBOUNDED, "unbounded"),
        ],
    )
    def test_member_pins_exact_wire_value(self, member, wire_value):
        """Each member's value and str-equality both equal the wire value exactly."""
        assert member.value == wire_value
        assert member == wire_value

    def test_derives_from_property_value(self):
        assert issubclass(ScanBoundedMode, PropertyValue)

    @pytest.mark.parametrize("absent", ["group-offsets", "specific-offsets"])
    def test_omits_values_the_statement_option_rejects(self, absent):
        """No group-offsets (Apache Flink only), and no specific-offsets: valid in a table's own
        scan.bounded.mode, but the server rejects it as a statement option (see the integration
        test test_scan_bounded_mode_specific_offsets_is_rejected)."""
        assert absent not in {member.value for member in ScanBoundedMode}


class TestToFlinkDuration:
    """timedelta -> Flink Duration string: whole seconds as `s`, else `ms`, else raise."""

    @pytest.mark.parametrize(
        ("delta", "wire"),
        [
            (timedelta(hours=1), "3600 s"),
            (timedelta(minutes=5), "300 s"),
            (timedelta(seconds=90), "90 s"),
            (timedelta(0), "0 s"),
            (timedelta(milliseconds=1500), "1500 ms"),
            (timedelta(milliseconds=250), "250 ms"),
        ],
    )
    def test_renders_expected_duration(self, delta, wire):
        assert _to_flink_duration(delta) == wire

    @pytest.mark.parametrize("delta", [timedelta(microseconds=1), timedelta(microseconds=500)])
    def test_sub_millisecond_raises(self, delta):
        """Flink Durations bottom out at ms; sub-ms precision would be silently lost, so raise."""
        with pytest.raises(ValueError, match="sub-millisecond"):
            _to_flink_duration(delta)

    def test_negative_raises(self):
        with pytest.raises(ValueError, match="negative"):
            _to_flink_duration(timedelta(seconds=-1))


class TestStatementProperties:
    """The frozen typed view: rendering, forward-compat strings, and construction-time coherence."""

    def test_empty_renders_empty_dict(self):
        """An all-unset instance emits nothing -- never pins a default or fights the overlay."""
        assert StatementProperties().to_properties_dict() == {}

    def test_all_typed_fields_render_to_wire(self):
        sp = StatementProperties(
            snapshot_write_mode=SnapshotWriteMode.FAST_WRITE,
            state_ttl=timedelta(hours=1),
            scan_startup_mode=ScanStartupMode.TIMESTAMP,
            scan_startup_timestamp_millis=1_700_000_000_000,
            scan_bounded_mode=ScanBoundedMode.TIMESTAMP,
            scan_bounded_timestamp_millis=datetime(2024, 1, 1, tzinfo=UTC),
            local_time_zone="America/Los_Angeles",
        )
        assert sp.to_properties_dict() == {
            "sql.snapshot.write-mode": "fast-write",
            "sql.state-ttl": "3600 s",
            "sql.tables.scan.startup.mode": "timestamp",
            "sql.tables.scan.startup.timestamp-millis": "1700000000000",
            "sql.tables.scan.bounded.mode": "timestamp",
            "sql.tables.scan.bounded.timestamp-millis": "1704067200000",
            "sql.local-time-zone": "America/Los_Angeles",
        }

    def test_unset_fields_are_omitted(self):
        sp = StatementProperties(snapshot_write_mode=SnapshotWriteMode.DEFAULT)
        result = sp.to_properties_dict()
        assert result == {"sql.snapshot.write-mode": "default"}
        assert "sql.state-ttl" not in result

    def test_extra_passes_through_including_unmodeled_keys(self):
        sp = StatementProperties(extra={"sql.dry-run": True, "sql.some.future-option": "x"})
        assert sp.to_properties_dict() == {"sql.dry-run": True, "sql.some.future-option": "x"}

    def test_bare_string_value_reaches_wire_for_forward_compat(self):
        """A not-yet-modeled server value is passable as a raw str on the typed field, and lands
        verbatim -- to_properties_dict assigns the field directly, never `.value`."""
        result = StatementProperties(snapshot_write_mode="turbo-write").to_properties_dict()
        assert result == {"sql.snapshot.write-mode": "turbo-write"}

    @pytest.mark.parametrize(
        ("kwargs", "wire_key"),
        [
            ({"scan_startup_mode": "future-mode"}, "sql.tables.scan.startup.mode"),
            ({"scan_bounded_mode": "future-mode"}, "sql.tables.scan.bounded.mode"),
        ],
    )
    def test_scan_mode_bare_string_reaches_wire(self, kwargs, wire_key):
        result = StatementProperties(**kwargs).to_properties_dict()
        assert result == {wire_key: "future-mode"}

    @pytest.mark.parametrize(
        ("kwargs", "wrong_type", "expected_type"),
        [
            ({"snapshot_write_mode": SnapshotMode.NOW}, "SnapshotMode", "SnapshotWriteMode"),
            (
                {"scan_startup_mode": SnapshotWriteMode.FAST_WRITE},
                "SnapshotWriteMode",
                "ScanStartupMode",
            ),
            # A Property key member is also a str, so it must be rejected as an Enum -- not waved
            # through by the str-based type check and serialized as a bogus wire value.
            (
                {"snapshot_write_mode": Property.SNAPSHOT_WRITE_MODE},
                "Property",
                "SnapshotWriteMode",
            ),
            ({"scan_startup_mode": Property.SCAN_STARTUP_MODE}, "Property", "ScanStartupMode"),
            (
                {"scan_bounded_mode": ScanStartupMode.LATEST_OFFSET},
                "ScanStartupMode",
                "ScanBoundedMode",
            ),
        ],
    )
    def test_wrong_enum_member_raises(self, kwargs, wrong_type, expected_type):
        """Any Enum that isn't the field's own value enum is a category error, rejected at
        construction -- including a str-based Enum like Property that would otherwise pass the
        str type check and serialize as a bogus wire value. A raw str still passes."""
        field_name = next(iter(kwargs))
        with pytest.raises(
            InterfaceError,
            match=(
                rf"{field_name} was given a {wrong_type}; "
                rf"expected a {expected_type} or a raw str"
            ),
        ):
            StatementProperties(**kwargs)

    def test_correct_enum_and_bare_string_do_not_raise(self):
        StatementProperties(snapshot_write_mode=SnapshotWriteMode.FAST_WRITE)
        StatementProperties(snapshot_write_mode="anything-goes")
        StatementProperties(
            scan_startup_mode=ScanStartupMode.TIMESTAMP, scan_startup_timestamp_millis=0
        )
        StatementProperties(scan_startup_mode="anything-goes")
        StatementProperties(scan_bounded_mode=ScanBoundedMode.LATEST_OFFSET)
        StatementProperties(scan_bounded_mode="anything-goes")

    def test_extra_colliding_with_set_field_raises(self):
        with pytest.raises(
            InterfaceError, match=r"extra may not contain 'sql\.snapshot\.write-mode'"
        ):
            StatementProperties(
                snapshot_write_mode=SnapshotWriteMode.FAST_WRITE,
                extra={"sql.snapshot.write-mode": "fast-write"},
            )

    def test_extra_colliding_with_unset_field_still_raises(self):
        """The collision rule keys off *modeled*, not *assigned*: the field is left unset here and
        the extra key is still rejected -- one spelling per property, always via the field."""
        with pytest.raises(InterfaceError, match=r"extra may not contain 'sql\.state-ttl'"):
            StatementProperties(extra={"sql.state-ttl": "3600 s"})

    def test_extra_may_not_carry_scan_bounded_mode(self):
        with pytest.raises(
            InterfaceError,
            match=r"extra may not contain 'sql\.tables\.scan\.bounded\.mode'; "
            r"set it via the scan_bounded_mode field instead",
        ):
            StatementProperties(extra={"sql.tables.scan.bounded.mode": "latest-offset"})

    def test_extra_collision_detected_when_keyed_by_enum_member(self):
        """A Property member used as an extra key collides just like its raw string would."""
        with pytest.raises(InterfaceError, match=r"extra may not contain 'sql\.state-ttl'"):
            StatementProperties(extra={Property.STATE_TTL: "3600 s"})

    @pytest.mark.parametrize(
        ("kwargs", "field_name", "description"),
        [
            ({"state_ttl": "100 ms"}, "state_ttl", "a timedelta or None"),
            ({"local_time_zone": 5}, "local_time_zone", "a str or None"),
            (
                {"snapshot_write_mode": 5},
                "snapshot_write_mode",
                "a SnapshotWriteMode, a raw str, or None",
            ),
            (
                {"scan_startup_mode": 5},
                "scan_startup_mode",
                "a ScanStartupMode, a raw str, or None",
            ),
            (
                {"scan_bounded_mode": 5},
                "scan_bounded_mode",
                "a ScanBoundedMode, a raw str, or None",
            ),
        ],
    )
    def test_wrong_field_type_raises_at_construction(self, kwargs, field_name, description):
        """A field given the wrong Python type is rejected at construction with a consistent
        InterfaceError -- not left to blow up as a TypeError deep in rendering (e.g. a str
        state_ttl reaching _to_flink_duration)."""
        got = type(next(iter(kwargs.values()))).__name__
        with pytest.raises(
            InterfaceError,
            match=rf"{field_name} must be {re.escape(description)}, got {got}",
        ):
            StatementProperties(**kwargs)

    def test_non_mapping_extra_raises_at_construction(self):
        with pytest.raises(InterfaceError, match=r"extra must be a mapping, got list"):
            StatementProperties(extra=[("sql.dry-run", True)])  # type: ignore[arg-type]

    def test_extra_is_read_only_after_construction(self):
        """extra is snapshotted into a read-only mapping, so the one-spelling-per-property
        invariant enforced at construction can't be broken by mutating extra afterward."""
        sp = StatementProperties(extra={"sql.some.future-option": "x"})
        with pytest.raises(TypeError):
            sp.extra["sql.state-ttl"] = "3600 s"  # type: ignore[index]

    def test_source_extra_dict_is_copied_not_aliased(self):
        """extra is copied at construction, so later mutation of the caller's own dict does not
        leak into the (advertised-frozen) instance."""
        source: dict = {"sql.some.future-option": "x"}
        sp = StatementProperties(extra=source)
        source["sql.another-future-option"] = "y"
        assert sp.to_properties_dict() == {"sql.some.future-option": "x"}


SCAN_TIMESTAMP_PAIRS = [
    pytest.param(
        "scan_startup_mode",
        "scan_startup_timestamp_millis",
        "sql.tables.scan.startup.timestamp-millis",
        ScanStartupMode.TIMESTAMP,
        ScanStartupMode.LATEST_OFFSET,
        id="startup",
    ),
    pytest.param(
        "scan_bounded_mode",
        "scan_bounded_timestamp_millis",
        "sql.tables.scan.bounded.timestamp-millis",
        ScanBoundedMode.TIMESTAMP,
        ScanBoundedMode.LATEST_OFFSET,
        id="bounded",
    ),
]
"""Each scan mode field with its timestamp companion, that companion's wire key, the mode's
`timestamp` member, and one other member."""


@pytest.mark.parametrize(
    ("mode_field", "ts_field", "wire_key", "timestamp_mode", "other_mode"), SCAN_TIMESTAMP_PAIRS
)
class TestScanTimestampFields:
    """The `*.timestamp-millis` companions: a datetime (naive taken as UTC) or raw epoch ms, valid
    only together with their mode's `timestamp` value."""

    @pytest.mark.parametrize(
        ("moment", "wire"),
        [
            pytest.param(datetime(2024, 1, 1, tzinfo=UTC), "1704067200000", id="aware-utc"),
            pytest.param(
                datetime(2024, 1, 1, 1, tzinfo=timezone(timedelta(hours=1))),
                "1704067200000",
                id="aware-other-zone",
            ),
            pytest.param(datetime(2024, 1, 1), "1704067200000", id="naive-is-utc"),
            pytest.param(
                datetime(2024, 1, 1, 0, 0, 0, 1999, tzinfo=UTC),
                "1704067200001",
                id="sub-ms-floored",
            ),
            pytest.param(1_704_067_200_000, "1704067200000", id="raw-int"),
            # Floor, not truncation toward zero: half a millisecond before the epoch is -1.
            pytest.param(
                datetime(1969, 12, 31, 23, 59, 59, 999_500, tzinfo=UTC), "-1", id="pre-epoch-floor"
            ),
            # Caveat emptor: an int is not range-checked.
            pytest.param(-5, "-5", id="raw-int-unchecked"),
        ],
    )
    def test_renders_epoch_millis(
        self, mode_field, ts_field, wire_key, timestamp_mode, other_mode, moment, wire
    ):
        sp = StatementProperties(**{mode_field: timestamp_mode, ts_field: moment})
        assert sp.to_properties_dict()[wire_key] == wire

    def test_raw_str_timestamp_mode_accepts_timestamp(
        self, mode_field, ts_field, wire_key, timestamp_mode, other_mode
    ):
        """The cross-check compares wire strings, so a raw "timestamp" works like the member."""
        sp = StatementProperties(**{mode_field: "timestamp", ts_field: 0})
        assert sp.to_properties_dict()[wire_key] == "0"

    @pytest.mark.parametrize("as_raw_str", [False, True], ids=["enum", "raw-str"])
    def test_timestamp_mode_requires_timestamp(
        self, mode_field, ts_field, wire_key, timestamp_mode, other_mode, as_raw_str
    ):
        kwargs: dict[str, Any] = {mode_field: "timestamp" if as_raw_str else timestamp_mode}
        with pytest.raises(InterfaceError, match=rf"{mode_field}='timestamp' requires {ts_field}"):
            StatementProperties(**kwargs)

    @pytest.mark.parametrize("mode_is_set", [True, False], ids=["other-mode", "mode-unset"])
    def test_timestamp_requires_timestamp_mode(
        self, mode_field, ts_field, wire_key, timestamp_mode, other_mode, mode_is_set
    ):
        kwargs = {ts_field: 0, mode_field: other_mode if mode_is_set else None}
        got = f"'{other_mode}'" if mode_is_set else "None"
        with pytest.raises(
            InterfaceError,
            match=rf"{ts_field} requires {mode_field}='timestamp', got {mode_field}={got}",
        ):
            StatementProperties(**kwargs)

    @pytest.mark.parametrize(
        "bad",
        ["1704067200000", 1.5, True, date(2024, 1, 1), timedelta(hours=1)],
        ids=["str", "float", "bool", "date", "timedelta"],
    )
    def test_wrong_type_raises(
        self, mode_field, ts_field, wire_key, timestamp_mode, other_mode, bad
    ):
        """bool is rejected explicitly: it is an int subclass, but True is no timestamp."""
        with pytest.raises(
            InterfaceError,
            match=rf"{ts_field} must be a datetime, an int, or None, got {type(bad).__name__}",
        ):
            StatementProperties(**{mode_field: timestamp_mode, ts_field: bad})

    def test_companion_of_the_other_mode_raises(
        self, mode_field, ts_field, wire_key, timestamp_mode, other_mode
    ):
        """The copy-paste slip: this pair's timestamp mode, the other pair's timestamp. Both halves
        are unmatched, so it is rejected either way round."""
        other_ts_field = (
            "scan_bounded_timestamp_millis"
            if ts_field == "scan_startup_timestamp_millis"
            else "scan_startup_timestamp_millis"
        )
        with pytest.raises(InterfaceError, match="requires"):
            StatementProperties(**{mode_field: timestamp_mode, other_ts_field: 0})

    def test_extra_may_not_carry_timestamp_key(
        self, mode_field, ts_field, wire_key, timestamp_mode, other_mode
    ):
        with pytest.raises(
            InterfaceError,
            match=rf"extra may not contain '{re.escape(wire_key)}'; set it via the {ts_field}",
        ):
            StatementProperties(extra={wire_key: "0"})


class TestRawModeStringsAreCanonicalized:
    """A raw scan mode string matching an enum member case-insensitively is stored as that member,
    so it is sent lowercase and gets the same checks. Today's server needs that: it drops the
    timestamp of an uppercase `TIMESTAMP` mode and reads the whole topic (FSE-2433)."""

    @pytest.mark.parametrize(
        ("kwargs", "field_name", "member"),
        [
            (
                {"scan_startup_mode": "TIMESTAMP", "scan_startup_timestamp_millis": 1},
                "scan_startup_mode",
                ScanStartupMode.TIMESTAMP,
            ),
            (
                {"scan_startup_mode": "Earliest-Offset"},
                "scan_startup_mode",
                ScanStartupMode.EARLIEST_OFFSET,
            ),
            (
                {"scan_startup_mode": "latest-offset"},
                "scan_startup_mode",
                ScanStartupMode.LATEST_OFFSET,
            ),
            (
                {"scan_bounded_mode": "Latest-Offset"},
                "scan_bounded_mode",
                ScanBoundedMode.LATEST_OFFSET,
            ),
            (
                {"scan_bounded_mode": "TIMESTAMP", "scan_bounded_timestamp_millis": 1},
                "scan_bounded_mode",
                ScanBoundedMode.TIMESTAMP,
            ),
        ],
    )
    def test_matching_raw_str_becomes_the_member(self, kwargs, field_name, member):
        sp = StatementProperties(**kwargs)
        assert getattr(sp, field_name) is member

    def test_uppercase_timestamp_is_sent_lowercase(self):
        sp = StatementProperties(scan_startup_mode="TIMESTAMP", scan_startup_timestamp_millis=1)
        assert sp.to_properties_dict()["sql.tables.scan.startup.mode"] == "timestamp"

    def test_uppercase_timestamp_mode_still_requires_timestamp(self):
        with pytest.raises(InterfaceError, match="requires scan_startup_timestamp_millis"):
            StatementProperties(scan_startup_mode="TIMESTAMP")

    def test_timestamp_without_mixed_case_timestamp_mode_is_still_refused(self):
        with pytest.raises(InterfaceError, match="requires scan_startup_mode='timestamp'"):
            StatementProperties(
                scan_startup_mode="Earliest-Offset", scan_startup_timestamp_millis=1
            )

    def test_unknown_raw_str_is_kept_verbatim(self):
        sp = StatementProperties(scan_startup_mode="Some-Future-Mode")
        assert sp.scan_startup_mode == "Some-Future-Mode"
        assert not isinstance(sp.scan_startup_mode, ScanStartupMode)


TOPIC_OFFSETS = {"orders": {0: 42, 1: 300}, "payments": {0: 7}}
TOPIC_OFFSETS_WIRE = (
    "topic:orders,partition:0,offset:42;topic:orders,partition:1,offset:300;"
    "topic:payments,partition:0,offset:7"
)


class TestScanStartupSpecificOffsets:
    """`scan_startup_specific_offsets`: topic -> partition -> offset, sent in the topic-keyed form
    Confluent Cloud's statement-level parser reads (FSE-2433). Until that server fix is deployed
    the statement fails at submission; the integration canary watches for the fix."""

    def test_renders_topic_keyed_entries_in_order(self):
        sp = StatementProperties(
            scan_startup_mode=ScanStartupMode.SPECIFIC_OFFSETS,
            scan_startup_specific_offsets=TOPIC_OFFSETS,
        )
        assert sp.to_properties_dict() == {
            "sql.tables.scan.startup.mode": "specific-offsets",
            "sql.tables.scan.startup.specific-offsets": TOPIC_OFFSETS_WIRE,
        }

    def test_raw_str_passes_through(self):
        sp = StatementProperties(
            scan_startup_mode="specific-offsets",
            scan_startup_specific_offsets="topic:t,partition:0,offset:1",
        )
        assert (
            sp.to_properties_dict()["sql.tables.scan.startup.specific-offsets"]
            == "topic:t,partition:0,offset:1"
        )

    @pytest.mark.parametrize(
        "mode", [ScanStartupMode.SPECIFIC_OFFSETS, "specific-offsets", "SPECIFIC-OFFSETS"]
    )
    def test_mode_requires_offsets(self, mode):
        with pytest.raises(
            InterfaceError,
            match="scan_startup_mode='specific-offsets' requires scan_startup_specific_offsets",
        ):
            StatementProperties(scan_startup_mode=mode)

    @pytest.mark.parametrize("mode", [None, ScanStartupMode.EARLIEST_OFFSET])
    def test_offsets_require_mode(self, mode):
        with pytest.raises(
            InterfaceError,
            match="scan_startup_specific_offsets requires scan_startup_mode='specific-offsets'",
        ):
            StatementProperties(scan_startup_mode=mode, scan_startup_specific_offsets=TOPIC_OFFSETS)

    @pytest.mark.parametrize(
        ("offsets", "match"),
        [
            ({}, "at least one topic"),
            ({"orders": {}}, "topic 'orders' must name at least one partition"),
            ("", "must not be empty"),
            ("  ", "must not be empty"),
            ({"orders": {-1: 0}}, "partitions and offsets must be non-negative ints"),
            ({"orders": {0: -1}}, "partitions and offsets must be non-negative ints"),
            ({"orders": {0: True}}, "partitions and offsets must be non-negative ints"),
            ({"orders": {"0": 1}}, "partitions and offsets must be non-negative ints"),
            ({"orders": {0: 1.5}}, "partitions and offsets must be non-negative ints"),
            ({"orders": [0, 1]}, "topic 'orders' must map partitions to offsets"),
            ({7: {0: 1}}, "is not a legal Kafka topic name"),
            ({"": {0: 1}}, "is not a legal Kafka topic name"),
            ({"a,b": {0: 1}}, "is not a legal Kafka topic name"),
            ({"a;b": {0: 1}}, "is not a legal Kafka topic name"),
            ({"a:b": {0: 1}}, "is not a legal Kafka topic name"),
            ({"a b": {0: 1}}, "is not a legal Kafka topic name"),
            ({"x" * 250: {0: 1}}, "is not a legal Kafka topic name"),
            ({".": {0: 1}}, "is not a legal Kafka topic name"),
            ({"..": {0: 1}}, "is not a legal Kafka topic name"),
            (["orders"], "must be a mapping of topic to partition offsets, a raw str, or None"),
        ],
    )
    def test_bad_shape_raises(self, offsets, match):
        with pytest.raises(InterfaceError, match=match):
            StatementProperties(
                scan_startup_mode=ScanStartupMode.SPECIFIC_OFFSETS,
                scan_startup_specific_offsets=offsets,
            )

    @pytest.mark.parametrize("topic", ["My_topic.v2-x", "..."])
    def test_legal_topic_names_accepted(self, topic):
        """Kafka reserves only "." and ".." among all-dot names, so "..." is legal."""
        sp = StatementProperties(
            scan_startup_mode=ScanStartupMode.SPECIFIC_OFFSETS,
            scan_startup_specific_offsets={topic: {0: 0}},
        )
        assert sp.to_properties_dict()["sql.tables.scan.startup.specific-offsets"] == (
            f"topic:{topic},partition:0,offset:0"
        )

    def test_is_copied_and_read_only(self):
        source = {"orders": {0: 1}}
        sp = StatementProperties(
            scan_startup_mode=ScanStartupMode.SPECIFIC_OFFSETS,
            scan_startup_specific_offsets=source,
        )
        source["orders"][0] = 99
        source["payments"] = {0: 1}
        assert sp.to_properties_dict()["sql.tables.scan.startup.specific-offsets"] == (
            "topic:orders,partition:0,offset:1"
        )
        offsets = sp.scan_startup_specific_offsets
        assert isinstance(offsets, Mapping)
        with pytest.raises(TypeError):
            offsets["payments"] = {0: 1}  # type: ignore[index]
        with pytest.raises(TypeError):
            offsets["orders"][0] = 5  # type: ignore[index]

    def test_extra_may_not_carry_offsets_key(self):
        with pytest.raises(
            InterfaceError,
            match="extra may not contain 'sql.tables.scan.startup.specific-offsets'; set it via "
            "the scan_startup_specific_offsets field instead",
        ):
            StatementProperties(extra={"sql.tables.scan.startup.specific-offsets": "x"})


class TestScanBoundedSpecificOffsetsRefused:
    """`specific-offsets` as the bounded statement option is rejected by Confluent Cloud at
    submission, and no statement-level bounded offsets key exists (see the integration test
    test_scan_bounded_mode_specific_offsets_is_rejected). A raw str gets past the enum, so it is
    refused at construction, pointing at the table hint that works."""

    @pytest.mark.parametrize("mode", ["specific-offsets", "Specific-Offsets"])
    def test_raw_bounded_specific_offsets_raises_pointing_at_hint(self, mode):
        with pytest.raises(
            InterfaceError,
            match=r"scan_bounded_mode='specific-offsets' isn't accepted as a statement option.*"
            r"/\*\+ OPTIONS\('scan\.bounded\.mode'='specific-offsets'",
        ):
            StatementProperties(scan_bounded_mode=mode)


# One StatementProperties per streaming-only (scan) field, each valid on its own.
STREAMING_ONLY_FIELD_CASES = {
    "scan_startup_mode": StatementProperties(scan_startup_mode=ScanStartupMode.LATEST_OFFSET),
    "scan_startup_timestamp_millis": StatementProperties(
        scan_startup_mode=ScanStartupMode.TIMESTAMP, scan_startup_timestamp_millis=1
    ),
    "scan_bounded_mode": StatementProperties(scan_bounded_mode=ScanBoundedMode.LATEST_OFFSET),
    "scan_bounded_timestamp_millis": StatementProperties(
        scan_bounded_mode=ScanBoundedMode.TIMESTAMP, scan_bounded_timestamp_millis=1
    ),
    "scan_startup_specific_offsets": StatementProperties(
        scan_startup_mode=ScanStartupMode.SPECIFIC_OFFSETS,
        scan_startup_specific_offsets={"orders": {0: 1}},
    ),
}
SNAPSHOT_MODES = [m for m in ExecutionMode if m.is_snapshot]
STREAMING_MODES = [m for m in ExecutionMode if not m.is_snapshot]


class TestStreamingOnlyFieldsOnSnapshot:
    """A snapshot statement reads the whole table and Confluent Cloud silently ignores every scan
    position, from statement options and table hints alike (see the integration test
    test_scan_timestamp_cuts_streaming_scans_only). So the typed scan fields are refused for a
    snapshot statement; a raw dict stays the unchecked escape hatch."""

    @pytest.mark.parametrize("mode", SNAPSHOT_MODES, ids=str)
    @pytest.mark.parametrize("field", list(STREAMING_ONLY_FIELD_CASES))
    def test_snapshot_statement_rejects_each_scan_field(self, field, mode):
        with pytest.raises(
            InterfaceError,
            match=rf"scan options are streaming-only, but a snapshot statement was given .*{field}",
        ):
            validate_properties_dict(STREAMING_ONLY_FIELD_CASES[field], execution_mode=mode)

    @pytest.mark.parametrize("mode", STREAMING_MODES, ids=str)
    @pytest.mark.parametrize("field", list(STREAMING_ONLY_FIELD_CASES))
    def test_streaming_statement_accepts_each_scan_field(self, field, mode):
        sp = STREAMING_ONLY_FIELD_CASES[field]
        assert validate_properties_dict(sp, execution_mode=mode) == sp.to_properties_dict()

    def test_message_names_every_set_field(self):
        sp = StatementProperties(
            scan_startup_mode=ScanStartupMode.EARLIEST_OFFSET,
            scan_bounded_mode=ScanBoundedMode.LATEST_OFFSET,
        )
        with pytest.raises(InterfaceError, match="given scan_startup_mode, scan_bounded_mode:"):
            validate_properties_dict(sp, execution_mode=ExecutionMode.SNAPSHOT)

    @pytest.mark.parametrize("mode", SNAPSHOT_MODES, ids=str)
    def test_snapshot_statement_accepts_non_scan_fields(self, mode):
        sp = StatementProperties(snapshot_write_mode=SnapshotWriteMode.FAST_WRITE)
        assert validate_properties_dict(sp, execution_mode=mode) == {
            "sql.snapshot.write-mode": "fast-write"
        }

    def test_execution_mode_is_required_keyword(self):
        """Required and keyword-only, so no call site can skip the check by omission."""
        sp = STREAMING_ONLY_FIELD_CASES["scan_startup_mode"]
        with pytest.raises(TypeError):
            validate_properties_dict(sp)  # type: ignore[call-arg]
        with pytest.raises(TypeError):
            validate_properties_dict(sp, ExecutionMode.SNAPSHOT)  # type: ignore[misc]

    def test_raw_dict_is_not_checked(self):
        raw = STREAMING_ONLY_FIELD_CASES["scan_bounded_mode"].to_properties_dict()
        assert validate_properties_dict(raw, execution_mode=ExecutionMode.SNAPSHOT) == raw


class TestDriverOwnedProperties:
    """The frozenset of keys `validate_properties_dict` rejects from caller input (#166)."""

    def test_is_exactly_catalog_database_and_snapshot_mode(self):
        expected = {Property.CURRENT_CATALOG, Property.CURRENT_DATABASE, Property.SNAPSHOT_MODE}
        assert expected == DRIVER_OWNED_PROPERTIES


ANY_MODE = ExecutionMode.STREAMING_QUERY
"""For shape checks that don't depend on the execution mode."""


class TestValidatePropertiesDict:
    """Normalization + validation of a caller-supplied `properties` argument (#166): downgrades a
    `StatementProperties`, treats `None` as empty, and otherwise enforces the same dict/key/value
    shape and driver-owned-key rejection `Connection._build_statement_properties` used to inline."""

    def test_none_becomes_empty_dict(self):
        assert validate_properties_dict(None, execution_mode=ANY_MODE) == {}

    def test_statement_properties_is_downgraded(self):
        sp = StatementProperties(snapshot_write_mode=SnapshotWriteMode.FAST_WRITE)
        assert validate_properties_dict(sp, execution_mode=ANY_MODE) == {
            "sql.snapshot.write-mode": "fast-write"
        }

    def test_plain_dict_passes_through_by_value(self):
        """The returned dict is a distinct object from the caller's, so a subsequent overlay step
        can add keys without mutating the caller's own dict."""
        source: dict = {"custom-prop": "value"}
        result = validate_properties_dict(source, execution_mode=ANY_MODE)
        assert result == source
        assert result is not source
        result["another-prop"] = "other-value"
        assert "another-prop" not in source

    def test_rejects_non_dict(self):
        with pytest.raises(
            InterfaceError, match="properties must be a dict or StatementProperties, got str"
        ):
            validate_properties_dict("not-a-dict", execution_mode=ANY_MODE)  # type: ignore[arg-type]

    def test_rejects_non_string_key(self):
        with pytest.raises(InterfaceError, match="properties keys must be strings, got int"):
            validate_properties_dict({123: "value"}, execution_mode=ANY_MODE)  # type: ignore[dict-item]

    @pytest.mark.parametrize(
        "invalid_value",
        [[1, 2, 3], {"nested": "dict"}, 3.14, None],
    )
    def test_rejects_invalid_value_type(self, invalid_value):
        with pytest.raises(InterfaceError, match="properties values must be str, int, or bool"):
            validate_properties_dict({"key": invalid_value}, execution_mode=ANY_MODE)

    @pytest.mark.parametrize(
        ("key", "wire_key"),
        [
            ("sql.current-catalog", "sql.current-catalog"),
            (Property.CURRENT_DATABASE, "sql.current-database"),
            (Property.SNAPSHOT_MODE, "sql.snapshot.mode"),
        ],
    )
    def test_rejects_driver_owned_key(self, key, wire_key):
        """A driver-owned key is rejected whether supplied as a raw string or a `Property`
        member."""
        with pytest.raises(InterfaceError, match=f"'{wire_key}' is a reserved system property"):
            validate_properties_dict({key: "user-value"}, execution_mode=ANY_MODE)

    def test_rejects_driver_owned_key_smuggled_through_statement_properties_extra(self):
        with pytest.raises(
            InterfaceError, match="'sql.snapshot.mode' is a reserved system property"
        ):
            validate_properties_dict(
                StatementProperties(extra={"sql.snapshot.mode": "off"}), execution_mode=ANY_MODE
            )


def test_enums_are_reexported_from_package_root():
    """Property, PropertyValue, and the value enums are importable straight off confluent_sql."""
    assert confluent_sql.Property is Property
    assert confluent_sql.PropertyValue is PropertyValue
    assert confluent_sql.SnapshotWriteMode is SnapshotWriteMode
    assert confluent_sql.SnapshotMode is SnapshotMode
    assert confluent_sql.ScanStartupMode is ScanStartupMode
    assert confluent_sql.ScanBoundedMode is ScanBoundedMode
    assert confluent_sql.StatementProperties is StatementProperties

"""Unit tests for statement properties parameter support (Issue #68)."""

import json
from unittest.mock import Mock

import pytest

from confluent_sql import InterfaceError, connect
from confluent_sql.connection import Connection
from confluent_sql.execution_mode import ExecutionMode
from confluent_sql.statement_properties import (
    DRIVER_OWNED_PROPERTIES,
    Property,
    ScanStartupMode,
    SnapshotWriteMode,
    StatementProperties,
)
from tests.conftest import dataplane_httpx


@pytest.fixture()
def invalid_credential_connection() -> Connection:
    """A connection with invalid credentials for testing."""
    return connect(
        environment_id="env-id",
        organization_id="org-id",
        compute_pool_id="cp-id",
        cloud_provider="aws",
        cloud_region="us-east-1",
        flink_api_key="key",
        flink_api_secret="secret",
    )


class TestExecuteStatementProperties:
    """Tests for properties parameter in _execute_statement method."""

    def install_request_mock(self, connection: Connection, mocker):
        """Helper method to set up a request mock for testing _execute_statement."""
        mock_response = Mock()
        mock_response.json.return_value = {
            "name": "test-statement",
            "status": {"phase": "RUNNING"},
        }
        return mocker.patch.object(
            dataplane_httpx(connection), "request", return_value=mock_response
        )

    def test_properties_none_uses_defaults(self, invalid_credential_connection, mocker):
        """Verify default properties are set when properties=None."""
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)

        invalid_credential_connection._execute_statement(
            "SELECT 1",
            ExecutionMode.SNAPSHOT,
            properties=None,
        )

        payload = request_mock.call_args[1]["json"]
        assert "sql.current-catalog" in payload["spec"]["properties"]
        assert "sql.snapshot.mode" in payload["spec"]["properties"]

    def test_properties_empty_dict_uses_defaults(self, invalid_credential_connection, mocker):
        """Verify empty dict doesn't interfere with default properties."""
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)

        invalid_credential_connection._execute_statement(
            "SELECT 1",
            ExecutionMode.SNAPSHOT,
            properties={},
        )

        payload = request_mock.call_args[1]["json"]
        assert "sql.current-catalog" in payload["spec"]["properties"]

    def test_properties_user_values_added(self, invalid_credential_connection, mocker):
        """Verify user properties are included in payload."""
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)

        user_props = {"custom-prop": "custom-value"}
        invalid_credential_connection._execute_statement(
            "SELECT 1",
            ExecutionMode.SNAPSHOT,
            properties=user_props,
        )

        payload = request_mock.call_args[1]["json"]
        props = payload["spec"]["properties"]
        assert props["custom-prop"] == "custom-value"

    def test_properties_validates_dict_type(self, invalid_credential_connection):
        """Verify InterfaceError is raised if properties is not a dict."""
        with pytest.raises(InterfaceError, match="properties must be a dict"):
            invalid_credential_connection._execute_statement(
                "SELECT 1",
                ExecutionMode.SNAPSHOT,
                properties="not-a-dict",
            )

    def test_properties_validates_key_types(self, invalid_credential_connection):
        """Verify InterfaceError is raised if property keys are not strings."""
        with pytest.raises(InterfaceError, match="properties keys must be strings"):
            invalid_credential_connection._execute_statement(
                "SELECT 1",
                ExecutionMode.SNAPSHOT,
                properties={123: "value"},
            )

    @pytest.mark.parametrize(
        "invalid_value",
        [
            [1, 2, 3],  # list
            {"nested": "dict"},  # dict
            3.14,  # float
            None,  # None
        ],
    )
    def test_properties_validates_value_types(self, invalid_credential_connection, invalid_value):
        """Verify InterfaceError is raised for invalid value types."""
        with pytest.raises(InterfaceError, match="properties values must be str, int, or bool"):
            invalid_credential_connection._execute_statement(
                "SELECT 1",
                ExecutionMode.SNAPSHOT,
                properties={"key": invalid_value},
            )

    def test_properties_supports_all_valid_types(self, invalid_credential_connection, mocker):
        """Verify str, int, and bool values all work."""
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)

        user_props = {
            "string-prop": "value",
            "int-prop": 42,
            "bool-prop": True,
        }
        invalid_credential_connection._execute_statement(
            "SELECT 1",
            ExecutionMode.SNAPSHOT,
            properties=user_props,
        )

        payload = request_mock.call_args[1]["json"]
        props = payload["spec"]["properties"]
        assert props["string-prop"] == "value"
        assert props["int-prop"] == 42
        assert props["bool-prop"] is True

    def test_properties_mixed_user_and_system(self, invalid_credential_connection, mocker):
        """Verify mixed user and system properties work correctly."""
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)

        user_props = {
            "custom-prop-1": "value1",
            "custom-prop-2": 123,
        }

        invalid_credential_connection._execute_statement(
            "SELECT 1",
            ExecutionMode.SNAPSHOT,
            properties=user_props,
        )

        payload = request_mock.call_args[1]["json"]
        props = payload["spec"]["properties"]

        # User properties should be present
        assert props["custom-prop-1"] == "value1"
        assert props["custom-prop-2"] == 123
        # System properties should be present
        assert "sql.current-catalog" in props
        assert "sql.snapshot.mode" in props

    def test_properties_enum_key_and_value_reach_wire_as_strings(
        self, invalid_credential_connection, mocker
    ):
        """A bare Property key and PropertyValue value survive _build_statement_properties and
        serialize to their wire strings -- guards the public #162 promise (enum members are usable
        directly in properties=) against a future normalization/re-validation step in the merge
        dropping or mangling them. Wire strings are asserted as literals, independent of the enums
        under test."""
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)

        invalid_credential_connection._execute_statement(
            "SELECT 1",
            ExecutionMode.SNAPSHOT,
            properties={Property.SNAPSHOT_WRITE_MODE: SnapshotWriteMode.FAST_WRITE},
        )

        payload = request_mock.call_args[1]["json"]
        # Present under the wire-string key with the wire-string value, though keyed by an enum.
        assert payload["spec"]["properties"]["sql.snapshot.write-mode"] == "fast-write"
        # ...and it round-trips through JSON as a bare string, not an enum repr.
        serialized = json.loads(json.dumps(payload))
        assert serialized["spec"]["properties"]["sql.snapshot.write-mode"] == "fast-write"

    def test_statement_properties_object_downgrades_and_reaches_wire(
        self, invalid_credential_connection, mocker
    ):
        """A StatementProperties passed as `properties` is downgraded via to_properties_dict and its
        options reach the wire alongside the driver's system overlay."""
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)

        invalid_credential_connection._execute_statement(
            "SELECT 1",
            ExecutionMode.SNAPSHOT,
            properties=StatementProperties(
                snapshot_write_mode=SnapshotWriteMode.FAST_WRITE,
                local_time_zone="UTC",
            ),
        )

        props = request_mock.call_args[1]["json"]["spec"]["properties"]
        assert props["sql.snapshot.write-mode"] == "fast-write"
        assert props["sql.local-time-zone"] == "UTC"
        # System overlay still applied on top of the downgraded dict.
        assert "sql.current-catalog" in props
        assert props["sql.snapshot.mode"] == "now"

    def test_statement_properties_extra_reserved_key_still_rejected(
        self, invalid_credential_connection
    ):
        """A reserved/driver-owned key smuggled through StatementProperties.extra is rejected by
        the same wire-validation a raw dict faces -- the downgrade doesn't launder it past the
        reserved-property check."""
        with pytest.raises(
            InterfaceError, match="'sql.snapshot.mode' is a reserved system property"
        ):
            invalid_credential_connection._execute_statement(
                "SELECT 1",
                ExecutionMode.SNAPSHOT,
                properties=StatementProperties(extra={"sql.snapshot.mode": "off"}),
            )

    def test_properties_streaming_mode_no_snapshot(self, invalid_credential_connection, mocker):
        """Verify snapshot.mode is not set in streaming mode."""
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)

        invalid_credential_connection._execute_statement(
            "SELECT 1",
            ExecutionMode.STREAMING_QUERY,
            properties=None,
        )

        payload = request_mock.call_args[1]["json"]
        props = payload["spec"]["properties"]

        # snapshot.mode should NOT be set for streaming mode
        assert "sql.snapshot.mode" not in props
        # But catalog should still be set
        assert "sql.current-catalog" in props

    def test_snapshot_statement_rejects_scan_field_before_sending(
        self, invalid_credential_connection, mocker
    ):
        """The execution mode reaches validation: a snapshot statement given a streaming-only
        scan field raises without a request being sent."""
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)
        with pytest.raises(InterfaceError, match="scan options are streaming-only"):
            invalid_credential_connection._execute_statement(
                "SELECT 1",
                ExecutionMode.SNAPSHOT,
                properties=StatementProperties(scan_startup_mode=ScanStartupMode.LATEST_OFFSET),
            )
        request_mock.assert_not_called()

    def test_streaming_statement_sends_scan_field(self, invalid_credential_connection, mocker):
        request_mock = self.install_request_mock(invalid_credential_connection, mocker)
        invalid_credential_connection._execute_statement(
            "SELECT 1",
            ExecutionMode.STREAMING_QUERY,
            properties=StatementProperties(scan_startup_mode=ScanStartupMode.LATEST_OFFSET),
        )
        props = request_mock.call_args[1]["json"]["spec"]["properties"]
        assert props["sql.tables.scan.startup.mode"] == "latest-offset"

    @pytest.mark.parametrize(
        "reserved_property",
        [
            "sql.current-catalog",
            "sql.current-database",
            "sql.snapshot.mode",
        ],
    )
    def test_properties_rejects_reserved_system_properties(
        self, invalid_credential_connection, reserved_property
    ):
        """Verify InterfaceError is raised when user attempts to provide reserved
        system properties."""

        with pytest.raises(InterfaceError, match="is a reserved system property"):
            invalid_credential_connection._execute_statement(
                "SELECT 1",
                ExecutionMode.SNAPSHOT,
                properties={reserved_property: "user-value"},
            )

    @pytest.mark.parametrize(
        ("reserved_member", "wire_key"),
        [
            (Property.CURRENT_CATALOG, "sql.current-catalog"),
            (Property.CURRENT_DATABASE, "sql.current-database"),
            (Property.SNAPSHOT_MODE, "sql.snapshot.mode"),
        ],
    )
    def test_properties_rejects_reserved_property_passed_as_enum_member(
        self, invalid_credential_connection, reserved_member, wire_key
    ):
        """A reserved key supplied as a Property member is rejected identically to its raw string,
        naming the wire key -- pins the enum/reserved-set interop the connection.py adoption relies
        on (enum members hash and compare as their wire string)."""

        with pytest.raises(InterfaceError, match=f"'{wire_key}' is a reserved system property"):
            invalid_credential_connection._execute_statement(
                "SELECT 1",
                ExecutionMode.SNAPSHOT,
                properties={reserved_member: "user-value"},
            )


class TestDriverOwnedPropertiesInvariant:
    """`DRIVER_OWNED_PROPERTIES` and the overlay it gates must stay in lockstep (#166): every key
    the overlay stamps is rejected from caller input, and vice versa."""

    def test_overlay_stamped_keys_match_driver_owned_properties(self):
        """Drives the overlay for real (database set, snapshot mode) with no user properties, so
        the resulting key set is exactly what `_build_statement_properties` stamps -- not a
        hand-duplicated literal that could drift from `DRIVER_OWNED_PROPERTIES` unnoticed."""
        conn = connect(
            environment_id="env-id",
            organization_id="org-id",
            compute_pool_id="cp-id",
            cloud_provider="aws",
            cloud_region="us-east-1",
            flink_api_key="key",
            flink_api_secret="secret",
            database="mydb",
        )

        merged = conn._build_statement_properties({}, ExecutionMode.SNAPSHOT)

        assert set(merged.keys()) == DRIVER_OWNED_PROPERTIES


class TestConnectionLocalTimeZoneDefault:
    """Connection-level `local_time_zone` default (#168): fills in `sql.local-time-zone` when a
    call's own properties are silent, never overrides an explicit per-call value, and emits
    nothing when unset."""

    def test_unset_by_default_emits_nothing(self, invalid_credential_connection):
        """No local_time_zone kwarg was passed to connect() -- the property defaults to None and
        no sql.local-time-zone key is stamped."""
        assert invalid_credential_connection.local_time_zone is None

        merged = invalid_credential_connection._build_statement_properties(
            None, ExecutionMode.SNAPSHOT
        )

        assert Property.LOCAL_TIME_ZONE not in merged

    def test_connect_kwarg_seeds_property_and_reaches_wire(self):
        """connect(local_time_zone=...) wires through to the property, and fills in the merged
        properties when a call omits its own local_time_zone."""
        conn = connect(
            environment_id="env-id",
            organization_id="org-id",
            compute_pool_id="cp-id",
            cloud_provider="aws",
            cloud_region="us-east-1",
            flink_api_key="key",
            flink_api_secret="secret",
            local_time_zone="America/New_York",
        )

        assert conn.local_time_zone == "America/New_York"

        merged = conn._build_statement_properties(None, ExecutionMode.SNAPSHOT)

        assert merged[Property.LOCAL_TIME_ZONE] == "America/New_York"

    def test_per_call_value_overrides_connection_default(self, invalid_credential_connection):
        """An explicit per-call sql.local-time-zone wins over the connection-level default."""
        invalid_credential_connection.local_time_zone = "America/New_York"

        merged = invalid_credential_connection._build_statement_properties(
            {Property.LOCAL_TIME_ZONE: "America/Chicago"}, ExecutionMode.SNAPSHOT
        )

        assert merged[Property.LOCAL_TIME_ZONE] == "America/Chicago"

    def test_per_call_statement_properties_overrides_connection_default(
        self, invalid_credential_connection
    ):
        """Same override, but via a StatementProperties(local_time_zone=...) rather than a raw
        dict key -- exercises the downgrade-then-merge path."""
        invalid_credential_connection.local_time_zone = "America/New_York"

        merged = invalid_credential_connection._build_statement_properties(
            StatementProperties(local_time_zone="America/Chicago"), ExecutionMode.SNAPSHOT
        )

        assert merged[Property.LOCAL_TIME_ZONE] == "America/Chicago"

    def test_mutating_property_affects_only_subsequent_calls(self, invalid_credential_connection):
        """Mutating Connection.local_time_zone has no retroactive effect on already-built
        properties, and takes effect for calls made after the mutation."""
        before = invalid_credential_connection._build_statement_properties(
            None, ExecutionMode.SNAPSHOT
        )
        assert Property.LOCAL_TIME_ZONE not in before

        invalid_credential_connection.local_time_zone = "America/Chicago"

        after = invalid_credential_connection._build_statement_properties(
            None, ExecutionMode.SNAPSHOT
        )
        assert after[Property.LOCAL_TIME_ZONE] == "America/Chicago"
        # The dict already built before the mutation is untouched.
        assert Property.LOCAL_TIME_ZONE not in before

    def test_setter_rejects_non_str_non_none(self, invalid_credential_connection):
        with pytest.raises(InterfaceError, match="local_time_zone must be a str or None"):
            invalid_credential_connection.local_time_zone = 5  # type: ignore[assignment]

    def test_connect_kwarg_rejects_non_str_non_none(self):
        with pytest.raises(InterfaceError, match="local_time_zone must be a str or None"):
            connect(
                environment_id="env-id",
                organization_id="org-id",
                compute_pool_id="cp-id",
                cloud_provider="aws",
                cloud_region="us-east-1",
                flink_api_key="key",
                flink_api_secret="secret",
                local_time_zone=5,  # type: ignore[arg-type]
            )

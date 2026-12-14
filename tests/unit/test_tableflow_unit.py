"""Unit tests for the network-free Tableflow types, builders, and response parsers."""

from __future__ import annotations

import dataclasses
import json
from typing import assert_type

import pytest

from confluent_sql.exceptions import InterfaceError, OperationalError
from confluent_sql.tableflow import (
    AzureAdlsStorage,
    ByobAwsStorage,
    FailingTableFormat,
    GcsStorage,
    ManagedStorage,
    TableflowApi,
    TableflowErrorHandlingLog,
    TableflowErrorHandlingSkip,
    TableflowErrorHandlingSuspend,
    TableflowErrorHandlingUnknown,
    TableflowPhase,
    TableflowStorageUnknown,
    TableflowTopic,
    TableflowTopicConfig,
    TableFormat,
    build_create_payload,
    error_handling_from_spec,
    normalize_table_formats,
    storage_from_spec,
)


class TestTableFormatStringSemantics:
    def test_members_stringify_to_their_wire_value(self) -> None:
        assert str(TableFormat.ICEBERG) == "ICEBERG"
        assert f"{TableFormat.DELTA}" == "DELTA"


def _table_formats_typing(api: TableflowApi) -> None:
    """Type-checked only, never called: str members are statically valid, result is the enum."""
    assert_type(normalize_table_formats(["ICEBERG", "DELTA"]), list[TableFormat])
    assert_type(normalize_table_formats("ICEBERG"), list[TableFormat])
    api.enable("t", table_formats=["ICEBERG"], storage=ManagedStorage())
    api.update("t", table_formats=["ICEBERG", TableFormat.DELTA])


def test_table_formats_typing_helper_is_only_type_checked() -> None:
    assert callable(_table_formats_typing)


class TestNormalizeTableFormats:
    """The `table_formats` argument accepts a single TableFormat or a collection of them."""

    def test_singleton(self) -> None:
        assert normalize_table_formats(TableFormat.ICEBERG) == ["ICEBERG"]

    def test_bare_string_treated_as_singleton(self) -> None:
        # A plain str (not a TableFormat instance) is iterable; it must be handled as one format,
        # not split into characters.
        assert normalize_table_formats("ICEBERG") == ["ICEBERG"]

    def test_bare_unknown_string_error_names_whole_string(self) -> None:
        # The error must blame the whole string ("ICEBURG"), not a stray character from splitting.
        with pytest.raises(InterfaceError, match="ICEBURG"):
            normalize_table_formats("ICEBURG")

    def test_returns_enum_members(self) -> None:
        result = normalize_table_formats(["DELTA", "ICEBERG"])
        assert result == [TableFormat.ICEBERG, TableFormat.DELTA]
        assert all(isinstance(fmt, TableFormat) for fmt in result)

    def test_normalized_output_json_encodes_to_plain_strings(self) -> None:
        payload = build_create_payload(
            table_name="orders",
            table_formats=normalize_table_formats("ICEBERG"),
            storage=ManagedStorage(),
            config=None,
            environment_id="env-1",
            kafka_cluster_id="lkc-1",
        )
        assert json.dumps(payload["spec"]["table_formats"]) == '["ICEBERG"]'

    def test_single_element_collection(self) -> None:
        assert normalize_table_formats([TableFormat.DELTA]) == ["DELTA"]

    def test_both_formats_canonically_ordered(self) -> None:
        # Declaration order (ICEBERG before DELTA) regardless of input order -- deterministic body.
        assert normalize_table_formats({TableFormat.DELTA, TableFormat.ICEBERG}) == [
            "ICEBERG",
            "DELTA",
        ]

    def test_duplicate_raises(self) -> None:
        with pytest.raises(InterfaceError, match="duplicate formats: ICEBERG"):
            normalize_table_formats([TableFormat.ICEBERG, TableFormat.ICEBERG])

    def test_empty_collection_raises(self) -> None:
        with pytest.raises(InterfaceError, match="at least one TableFormat"):
            normalize_table_formats([])

    def test_unknown_format_raises(self) -> None:
        with pytest.raises(InterfaceError, match="unknown table format"):
            normalize_table_formats(["ICEBURG"])


class TestTableflowPhase:
    """Phase is an extensible enum: known members plus a lenient unknown fallback."""

    @pytest.mark.parametrize(
        ("phase", "terminal"),
        [
            (TableflowPhase.PENDING, False),
            (TableflowPhase.RUNNING, True),
            (TableflowPhase.FAILED, True),
            (TableflowPhase.UNKNOWN, False),
        ],
    )
    def test_is_terminal(self, phase: TableflowPhase, terminal: bool) -> None:
        assert phase.is_terminal is terminal

    def test_unknown_value_maps_to_unknown(self) -> None:
        assert TableflowPhase("SOME_FUTURE_STATE") is TableflowPhase.UNKNOWN

    def test_missing_value_maps_to_unknown(self) -> None:
        assert TableflowPhase(None) is TableflowPhase.UNKNOWN


class TestStorageToSpec:
    """Each storage variant emits its `kind` discriminator plus only its writable fields."""

    def test_managed(self) -> None:
        assert ManagedStorage().to_spec() == {"kind": "Managed"}

    def test_byob_aws(self) -> None:
        storage = ByobAwsStorage(bucket_name="my-bucket", provider_integration_id="cspi-abc")
        assert storage.to_spec() == {
            "kind": "ByobAws",
            "bucket_name": "my-bucket",
            "provider_integration_id": "cspi-abc",
        }

    def test_azure_adls(self) -> None:
        storage = AzureAdlsStorage(
            storage_account_name="acct1",
            container_name="container1",
            provider_integration_id="cspi-xyz",
        )
        assert storage.to_spec() == {
            "kind": "AzureDataLakeStorageGen2",
            "storage_account_name": "acct1",
            "container_name": "container1",
            "provider_integration_id": "cspi-xyz",
        }

    def test_gcs(self) -> None:
        storage = GcsStorage(
            bucket_name="my-gcs-bucket",
            provider_integration_id="cspi-stgce89r7",
        )
        assert storage.to_spec() == {
            "kind": "GoogleCloudStorage",
            "bucket_name": "my-gcs-bucket",
            "provider_integration_id": "cspi-stgce89r7",
        }

    def test_storage_is_frozen(self) -> None:
        storage = ByobAwsStorage(bucket_name="b", provider_integration_id="cspi-1")
        with pytest.raises(dataclasses.FrozenInstanceError):
            storage.bucket_name = "other"  # type: ignore[misc]


class TestStorageFromSpec:
    """Parsing the response `spec.storage` back into a typed object, by `kind`."""

    def test_managed(self) -> None:
        assert storage_from_spec({"kind": "Managed", "table_path": "s3://x"}) == ManagedStorage()

    def test_byob_aws_drops_readonly_fields(self) -> None:
        parsed = storage_from_spec(
            {
                "kind": "ByobAws",
                "bucket_name": "b",
                "provider_integration_id": "cspi-1",
                "bucket_region": "us-east-1",
                "table_path": "s3://x",
            }
        )
        assert parsed == ByobAwsStorage(bucket_name="b", provider_integration_id="cspi-1")

    def test_azure_adls_drops_readonly_fields(self) -> None:
        parsed = storage_from_spec(
            {
                "kind": "AzureDataLakeStorageGen2",
                "storage_account_name": "acct1",
                "container_name": "container1",
                "provider_integration_id": "cspi-xyz",
                "storage_region": "centralus",
                "table_path": "abfss://x",
            }
        )
        assert parsed == AzureAdlsStorage(
            storage_account_name="acct1",
            container_name="container1",
            provider_integration_id="cspi-xyz",
        )

    def test_gcs_drops_readonly_fields(self) -> None:
        parsed = storage_from_spec(
            {
                "kind": "GoogleCloudStorage",
                "bucket_name": "my-gcs-bucket",
                "provider_integration_id": "cspi-stgce89r7",
                "bucket_region": "us-central1",
                "table_path": "gs://my-gcs-bucket/10011010/11101100/org-1/env-2/lkc-3/v1/tableId",
            }
        )
        assert parsed == GcsStorage(
            bucket_name="my-gcs-bucket",
            provider_integration_id="cspi-stgce89r7",
        )

    def test_unknown_kind_falls_back_to_unknown(self) -> None:
        # Mirrors TableflowPhase's UNKNOWN fallback: a future server-side storage kind shouldn't
        # break response parsing for an otherwise-healthy topic.
        assert storage_from_spec({"kind": "Martian"}) == TableflowStorageUnknown(
            raw={"kind": "Martian"}
        )

    def test_unknown_kind_still_reads_kind_polymorphically(self) -> None:
        # .kind stays a valid, uniform way to read the discriminator across every TableflowStorage
        # variant (fixed to the "UNKNOWN" sentinel here); .raw carries the real value.
        parsed = storage_from_spec({"kind": "Martian"})
        assert parsed.kind == "UNKNOWN"
        assert isinstance(parsed, TableflowStorageUnknown)
        assert parsed.raw == {"kind": "Martian"}

    def test_unknown_kind_preserves_unmodeled_fields(self) -> None:
        # An unrecognized kind could carry any fields at all -- there's no way to know which of
        # them matter, so the whole object must be kept, not just the kind string.
        data = {"kind": "Martian", "regolith_depth_cm": 40, "atmosphere": "thin"}
        parsed = storage_from_spec(data)
        assert isinstance(parsed, TableflowStorageUnknown)
        assert parsed.raw == data
        assert parsed.to_spec() == data


class TestTableflowErrorHandlingToSpec:
    """Error-handling option variants are discriminated on `mode`; only LOG carries a target."""

    def test_suspend(self) -> None:
        assert TableflowErrorHandlingSuspend().to_spec() == {"mode": "SUSPEND"}

    def test_skip(self) -> None:
        assert TableflowErrorHandlingSkip().to_spec() == {"mode": "SKIP"}

    def test_log_default_target(self) -> None:
        assert TableflowErrorHandlingLog().to_spec() == {"mode": "LOG", "target": "error_log"}

    def test_log_custom_target(self) -> None:
        assert TableflowErrorHandlingLog(target="my_dlq").to_spec() == {
            "mode": "LOG",
            "target": "my_dlq",
        }


class TestErrorHandlingFromSpec:
    """Parsing the response `config.error_handling` back into a typed object, by `mode`."""

    def test_suspend(self) -> None:
        assert error_handling_from_spec({"mode": "SUSPEND"}) == TableflowErrorHandlingSuspend()

    def test_log_with_target(self) -> None:
        assert error_handling_from_spec({"mode": "LOG", "target": "dlq"}) == (
            TableflowErrorHandlingLog(target="dlq")
        )

    def test_unknown_mode_falls_back_to_unknown(self) -> None:
        # Mirrors TableflowPhase's UNKNOWN fallback: a future server-side error-handling mode
        # shouldn't break response parsing for an otherwise-healthy topic.
        assert error_handling_from_spec({"mode": "QUARANTINE"}) == TableflowErrorHandlingUnknown(
            raw={"mode": "QUARANTINE"}
        )

    def test_unknown_mode_still_reads_mode_polymorphically(self) -> None:
        # .mode stays a valid, uniform way to read the discriminator across every
        # TableflowErrorHandling variant (fixed to the "UNKNOWN" sentinel here); .raw carries the
        # real value.
        parsed = error_handling_from_spec({"mode": "QUARANTINE"})
        assert parsed.mode == "UNKNOWN"
        assert isinstance(parsed, TableflowErrorHandlingUnknown)
        assert parsed.raw == {"mode": "QUARANTINE"}

    def test_unknown_mode_preserves_unmodeled_fields(self) -> None:
        # An unrecognized mode could carry any fields at all -- there's no way to know which of
        # them matter, so the whole object must be kept, not just the mode string.
        data = {"mode": "QUARANTINE", "quarantine_topic": "dlq-2"}
        parsed = error_handling_from_spec(data)
        assert isinstance(parsed, TableflowErrorHandlingUnknown)
        assert parsed.raw == data
        assert parsed.to_spec() == data


class TestTableflowTopicConfig:
    """Config emits only the fields actually set; an empty config emits an empty dict."""

    def test_empty(self) -> None:
        assert TableflowTopicConfig().to_spec() == {}

    def test_retention_only(self) -> None:
        # int in, str out: the API schema types retention_ms as string (int64, string-encoded
        # to dodge JS/IEEE-754 double precision loss) on every request, even when this dataclass
        # is constructed with a plain int for caller convenience -- confirmed against the live
        # API, which rejects a non-string value outright.
        assert TableflowTopicConfig(retention_ms=604800000).to_spec() == {
            "retention_ms": "604800000"
        }

    def test_data_retention_only(self) -> None:
        # Same string-encoded int64 wire format as retention_ms (see test_retention_only),
        # applied independently here since data_retention_ms has its own coercion branch
        # in to_spec().
        assert TableflowTopicConfig(data_retention_ms=2592000000).to_spec() == {
            "data_retention_ms": "2592000000"
        }

    def test_all_fields(self) -> None:
        config = TableflowTopicConfig(
            retention_ms=604800000,
            data_retention_ms=2592000000,
            error_handling=TableflowErrorHandlingLog(target="dlq"),
        )
        assert config.to_spec() == {
            "retention_ms": "604800000",
            "data_retention_ms": "2592000000",
            "error_handling": {"mode": "LOG", "target": "dlq"},
        }

    def test_from_spec_parses_wire_strings_to_int(self) -> None:
        # The inverse of the int-to-string encoding above: a real GET/create response always
        # has these as strings on the wire, and from_spec must parse them back to int so a
        # config round-tripped through from_spec/to_spec compares equal to one built directly.
        config = TableflowTopicConfig.from_spec(
            {"retention_ms": "604800000", "data_retention_ms": "2592000000"}
        )
        assert config == TableflowTopicConfig(retention_ms=604800000, data_retention_ms=2592000000)

    def test_from_spec_empty(self) -> None:
        assert TableflowTopicConfig.from_spec({}) == TableflowTopicConfig()


class TestBuildCreatePayload:
    """The POST body assembles spec from the wire formats, storage, config, and connection ids."""

    def test_minimal(self) -> None:
        payload = build_create_payload(
            table_name="orders",
            table_formats=["ICEBERG"],
            storage=ManagedStorage(),
            config=None,
            environment_id="env-1",
            kafka_cluster_id="lkc-1",
        )
        assert payload == {
            "spec": {
                "display_name": "orders",
                "storage": {"kind": "Managed"},
                "table_formats": ["ICEBERG"],
                "environment": {"id": "env-1"},
                "kafka_cluster": {"id": "lkc-1"},
            }
        }

    def test_both_formats_and_config(self) -> None:
        payload = build_create_payload(
            table_name="orders",
            table_formats=["ICEBERG", "DELTA"],
            storage=ManagedStorage(),
            config=TableflowTopicConfig(retention_ms=604800000),
            environment_id="env-1",
            kafka_cluster_id="lkc-1",
        )
        assert payload["spec"]["table_formats"] == ["ICEBERG", "DELTA"]
        assert payload["spec"]["config"] == {"retention_ms": "604800000"}

    def test_empty_config_omitted(self) -> None:
        payload = build_create_payload(
            table_name="orders",
            table_formats=["DELTA"],
            storage=ManagedStorage(),
            config=TableflowTopicConfig(),
            environment_id="env-1",
            kafka_cluster_id="lkc-1",
        )
        assert "config" not in payload["spec"]


def _topic_response(
    *,
    display_name: str = "orders",
    phase: str = "PENDING",
    table_formats: list[str] | None = None,
    failing_table_formats: list[dict] | None = None,
) -> dict:
    """A tableflow.v1.TableflowTopic JSON dict, mirroring the create/read response shape."""
    return {
        "api_version": "tableflow/v1",
        "kind": "TableflowTopic",
        "metadata": {"self": "https://api.confluent.cloud/tableflow/v1/tableflow-topics/orders"},
        "spec": {
            "display_name": display_name,
            "storage": {"kind": "Managed", "table_path": "s3://x"},
            "table_formats": table_formats if table_formats is not None else ["ICEBERG"],
            "environment": {"id": "env-1"},
            "kafka_cluster": {"id": "lkc-1"},
            "suspended": False,
            "config": {"retention_ms": "604800000", "enable_compaction": True},
        },
        "status": {
            "phase": phase,
            "write_mode": "APPEND",
            "error_message": "",
            "failing_table_formats": failing_table_formats or [],
        },
    }


class TestTableflowTopicFromResponse:
    """Parsing the full response into the read model and its sub-structures."""

    def test_parses_spec_and_status(self) -> None:
        topic = TableflowTopic.from_response(
            _topic_response(table_formats=["ICEBERG", "DELTA"], phase="RUNNING")
        )
        assert topic.spec.display_name == "orders"
        assert topic.spec.table_formats == [TableFormat.ICEBERG, TableFormat.DELTA]
        assert topic.spec.storage == ManagedStorage()
        assert topic.spec.environment_id == "env-1"
        assert topic.spec.kafka_cluster_id == "lkc-1"
        assert topic.spec.suspended is False
        # enable_compaction is deprecated/read-only and deliberately not modeled -- dropped,
        # not retained.
        assert topic.spec.config == TableflowTopicConfig(retention_ms=604800000)
        assert topic.status.write_mode == "APPEND"
        assert topic.phase is TableflowPhase.RUNNING
        assert topic.status.phase is TableflowPhase.RUNNING

    def test_parses_failing_table_formats(self) -> None:
        topic = TableflowTopic.from_response(
            _topic_response(
                phase="FAILED",
                failing_table_formats=[
                    {"format": "ICEBERG", "error_message": "Schema validation failed"}
                ],
            )
        )
        assert topic.status.failing_table_formats == [
            FailingTableFormat(format=TableFormat.ICEBERG, error_message="Schema validation failed")
        ]

    def test_unknown_phase_is_lenient(self) -> None:
        topic = TableflowTopic.from_response(_topic_response(phase="SOME_FUTURE_STATE"))
        assert topic.phase is TableflowPhase.UNKNOWN

    def test_missing_required_section_raises(self) -> None:
        response = _topic_response()
        del response["status"]
        with pytest.raises(OperationalError, match="missing 'status'"):
            TableflowTopic.from_response(response)

    def test_malformed_retention_ms_raises_operational_error(self) -> None:
        # optional_int_from_str's int(s) raises ValueError on a non-numeric wire value -- caught
        # and converted to OperationalError right there (not by a blanket catch further up the
        # parse tree, which would just as readily mask a real bug elsewhere in parsing).
        response = _topic_response()
        response["spec"]["config"] = {"retention_ms": "not-a-number"}
        with pytest.raises(OperationalError, match="Error parsing int value"):
            TableflowTopic.from_response(response)

    def test_null_storage_raises_operational_error(self) -> None:
        # A present-but-null spec.storage is now checked explicitly in storage_from_spec (rather
        # than relying on a bare .get() to raise AttributeError and a broad catch further up the
        # parse tree to relabel it).
        response = _topic_response()
        response["spec"]["storage"] = None
        with pytest.raises(OperationalError, match="Error parsing Tableflow storage"):
            TableflowTopic.from_response(response)

    def test_unrecognized_table_format_raises_operational_error(self) -> None:
        # TableFormat(fmt) raises ValueError on an unrecognized format -- caught and converted to
        # OperationalError right at table_format_from_spec, same rationale as the two tests above.
        response = _topic_response(table_formats=["ICEBERG", "MARTIAN"])
        with pytest.raises(OperationalError, match="Error parsing Tableflow table format"):
            TableflowTopic.from_response(response)

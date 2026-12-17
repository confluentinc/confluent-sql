"""Unit tests for `RtceApi` (lightning-table enablement), its types, and `Connection` wiring."""

from __future__ import annotations

from typing import Any
from unittest.mock import Mock

import pytest

from confluent_sql import (
    CloudScope,
    InterfaceError,
    OperationalError,
    ProgrammingError,
    RtceApi,
    RtcePhase,
    RtceTopic,
    RtceTopicAlreadyExistsError,
    RtceTopicNotFoundError,
)
from confluent_sql.connection import Connection, connect
from confluent_sql.credentials import ControlPlaneSurface
from confluent_sql.rtce import (
    MAX_DESCRIPTION_LENGTH,
    build_create_payload,
    build_update_payload,
    validate_description,
    validate_table_name,
)
from tests.conftest import failing_request, install_controlplane_httpx, ok_response

RESOURCE_PATH = "/rtce/v1/rtce-topics"
DESCRIPTION = "orders, for the lookup service"


def _connect(**overrides: Any) -> Connection:
    kwargs: dict[str, Any] = {
        "flink_api_key": "flink-k",
        "flink_api_secret": "flink-s",
        "global_api_key": "",
        "global_api_secret": "",
        "environment_id": "env-1",
        "organization_id": "org-1",
        "cloud_provider": "aws",
        "cloud_region": "us-east-2",
        "endpoint": "https://flink.example.com",
        "database": "",
    }
    kwargs.update(overrides)
    return connect(**kwargs)


def _topic_body(*, topic_name: str = "orders", phase: str = "PENDING", **status: Any) -> dict:
    return {
        "metadata": {},
        "spec": {
            "cloud": "AWS",
            "region": "us-east-2",
            "topic_name": topic_name,
            "description": DESCRIPTION,
            "environment": {"id": "env-1"},
            "kafka_cluster": {"id": "lkc-1"},
        },
        "status": {"phase": phase, **status},
    }


def _api(**overrides: Any) -> RtceApi:
    kwargs: dict[str, Any] = {
        "environment_id": "env-1",
        "resolve_kafka_cluster_id": lambda: "lkc-1",
        "cloud_provider": "aws",
        "cloud_region": "us-east-2",
        "endpoint": None,
    }
    kwargs.update(overrides)
    return RtceApi(Mock(), **kwargs)


def _no_sleep(mocker, n: int = 1) -> None:
    mocker.patch("confluent_sql.polling.sleep_with_backoff", return_value=iter([None] * n))


class TestRtcePhase:
    def test_unrecognized_phase_parses_to_unknown(self) -> None:
        assert RtcePhase("SOMETHING_NEW") is RtcePhase.UNKNOWN

    def test_deprecated_provisioning_is_a_member(self) -> None:
        assert RtcePhase("PROVISIONING") is RtcePhase.PROVISIONING


class TestRtceTopicParsing:
    def test_parses_spec_status_and_phase(self) -> None:
        topic = RtceTopic.from_response(
            _topic_body(
                phase="FAILED",
                error_code="E1",
                error_message="topic gone",
                resolution="recreate it",
                message="m",
            )
        )
        assert topic.phase is RtcePhase.FAILED
        assert topic.spec.topic_name == "orders"
        assert topic.spec.cloud == "AWS"
        assert topic.spec.region == "us-east-2"
        assert topic.spec.description == DESCRIPTION
        assert topic.spec.environment_id == "env-1"
        assert topic.spec.kafka_cluster_id == "lkc-1"
        assert topic.status.error_message == "topic gone"
        assert topic.status.resolution == "recreate it"
        assert topic.status.error_code == "E1"
        assert topic.status.message == "m"

    def test_missing_section_is_an_operational_error(self) -> None:
        with pytest.raises(OperationalError, match="missing"):
            RtceTopic.from_response({"spec": {}})


class TestPayloadBuilders:
    def test_create_payload(self) -> None:
        assert build_create_payload(
            topic_name="orders",
            description=DESCRIPTION,
            cloud="AWS",
            region="us-east-2",
            environment_id="env-1",
            kafka_cluster_id="lkc-1",
        ) == {
            "spec": {
                "cloud": "AWS",
                "region": "us-east-2",
                "topic_name": "orders",
                "description": DESCRIPTION,
                "environment": {"id": "env-1"},
                "kafka_cluster": {"id": "lkc-1"},
            }
        }

    def test_update_payload_carries_identity_and_description_only(self) -> None:
        assert build_update_payload(
            description="new", environment_id="env-1", kafka_cluster_id="lkc-1"
        ) == {
            "spec": {
                "description": "new",
                "environment": {"id": "env-1"},
                "kafka_cluster": {"id": "lkc-1"},
            }
        }


class TestEnable:
    def test_posts_expected_body(self) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(), status_code=202))
        topic = api.enable("orders", description=DESCRIPTION, wait_for_active=False)
        args, kwargs = api._request.call_args
        assert args[0] == RESOURCE_PATH
        assert kwargs["method"] == "POST"
        assert kwargs["json"]["spec"]["cloud"] == "AWS"  # upper-cased for the wire
        assert kwargs["json"]["spec"]["region"] == "us-east-2"
        assert kwargs["json"]["spec"]["kafka_cluster"] == {"id": "lkc-1"}
        assert topic.phase is RtcePhase.PENDING

    def test_409_raises_already_exists(self) -> None:
        api = _api()
        api._request = failing_request(409)
        with pytest.raises(RtceTopicAlreadyExistsError) as exc:
            api.enable("orders", description=DESCRIPTION)
        assert exc.value.table_name == "orders"

    @pytest.mark.parametrize("description", ["", "x" * 2049])
    def test_description_length_is_validated_before_any_request(self, description: str) -> None:
        api = _api()
        api._request = Mock()
        with pytest.raises(InterfaceError, match="description"):
            api.enable("orders", description=description)
        api._request.assert_not_called()

    def test_unknown_cloud_and_region_raise_programming_error(self) -> None:
        api = _api(cloud_provider=None, cloud_region=None, endpoint="https://flink.example.com")
        api._request = Mock()
        with pytest.raises(ProgrammingError, match="cloud"):
            api.enable("orders", description=DESCRIPTION)
        api._request.assert_not_called()

    def test_scope_falls_back_to_the_standard_flink_endpoint(self) -> None:
        api = _api(
            cloud_provider=None,
            cloud_region=None,
            endpoint="https://flink.us-east-2.aws.confluent.cloud",
        )
        api._request = Mock(return_value=ok_response(_topic_body(), status_code=202))
        api.enable("orders", description=DESCRIPTION, wait_for_active=False)
        assert api._request.call_args.kwargs["json"]["spec"]["region"] == "us-east-2"

    def test_blocks_for_active_by_default(self, mocker) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(), status_code=202))
        _no_sleep(mocker)
        api._get_enablement = Mock(  # type: ignore[method-assign]
            return_value=RtceTopic.from_response(_topic_body(phase="ACTIVE"))
        )
        assert api.enable("orders", description=DESCRIPTION).phase is RtcePhase.ACTIVE

    def test_degraded_is_not_settled(self, mocker) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(), status_code=202))
        _no_sleep(mocker, 2)
        api._get_enablement = Mock(  # type: ignore[method-assign]
            side_effect=[
                RtceTopic.from_response(_topic_body(phase="DEGRADED")),
                RtceTopic.from_response(_topic_body(phase="ACTIVE")),
            ]
        )
        assert api.enable("orders", description=DESCRIPTION).phase is RtcePhase.ACTIVE
        assert api._get_enablement.call_count == 2

    def test_failed_raises_with_error_and_resolution(self, mocker) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(), status_code=202))
        _no_sleep(mocker)
        failed = _topic_body(phase="FAILED", error_message="topic gone", resolution="recreate it")
        api._get_enablement = Mock(return_value=RtceTopic.from_response(failed))  # type: ignore[method-assign]
        with pytest.raises(OperationalError, match="topic gone.*recreate it"):
            api.enable("orders", description=DESCRIPTION)

    def test_failed_without_detail_has_no_dangling_colon(self) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(phase="FAILED"), status_code=202))
        with pytest.raises(OperationalError) as exc_info:
            api.enable("orders", description=DESCRIPTION)
        assert str(exc_info.value).endswith("transitioned to FAILED")

    def test_timeout_names_the_last_phase_and_its_detail(self, mocker) -> None:
        """A topic stuck DEGRADED times out, and the error says so rather than only 'did not
        reach ACTIVE'."""
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(), status_code=202))
        _no_sleep(mocker)
        degraded = _topic_body(phase="DEGRADED", error_message="lagging", resolution="wait it out")
        api._get_enablement = Mock(return_value=RtceTopic.from_response(degraded))  # type: ignore[method-assign]
        expected = (
            "did not reach ACTIVE within 300 seconds; last seen DEGRADED: lagging wait it out"
        )
        with pytest.raises(OperationalError, match=expected):
            api.enable("orders", description=DESCRIPTION)


MALFORMED_TABLE_NAMES = [
    "",
    "1abc",
    "has-dash",
    "has space",
    "a.b",
    "orders#suffix",
    "orders?x=1",
    "a/../b",
    "orders\n",  # `$` alone would accept a trailing newline
]


class TestCloudScope:
    """`cloud_scope()` is the side-effect-free check `enable()` itself routes through."""

    def test_explicit_provider_and_region_win_over_the_endpoint(self) -> None:
        api = _api(endpoint="https://flink.eu-west-1.gcp.confluent.cloud")
        assert api.cloud_scope() == CloudScope("AWS", "us-east-2")

    @pytest.mark.parametrize(
        "endpoint",
        [
            "https://flink.us-east-2.aws.confluent.cloud",
            "https://flink.us-east-2.aws.private.confluent.cloud",
        ],
    )
    def test_parses_a_standard_endpoint(self, endpoint: str) -> None:
        api = _api(cloud_provider=None, cloud_region=None, endpoint=endpoint)
        assert api.cloud_scope() == CloudScope("AWS", "us-east-2")

    def test_nonstandard_endpoint_without_provider_and_region_raises(self) -> None:
        api = _api(cloud_provider=None, cloud_region=None, endpoint="https://flink.example.com")
        api._request = Mock()
        with pytest.raises(ProgrammingError, match="Lightning tables are scoped"):
            api.cloud_scope()
        api._request.assert_not_called()

    def test_enable_routes_through_cloud_scope(self) -> None:
        api = _api()
        api._request = Mock()
        api.cloud_scope = Mock(side_effect=ProgrammingError("boom"))  # type: ignore[method-assign]
        with pytest.raises(ProgrammingError, match="boom"):
            api.enable("orders", description=DESCRIPTION)
        api._request.assert_not_called()

    def test_inferred_values_flow_through_the_connection(self, mocker) -> None:
        conn = _connect(cloud_provider="gcp", cloud_region="eu-west-1")
        assert conn.get_rtce_api().cloud_scope() == CloudScope("GCP", "eu-west-1")


class TestValidators:
    """The public validators, called directly as an adapter would before running any DDL."""

    @pytest.mark.parametrize("name", ["orders", "o", "Orders_2024", "a_b_c"])
    def test_valid_table_name_passes(self, name: str) -> None:
        validate_table_name(name)

    @pytest.mark.parametrize("name", [*MALFORMED_TABLE_NAMES, None])
    def test_malformed_table_name_raises(self, name: Any) -> None:
        with pytest.raises(InterfaceError, match="table name"):
            validate_table_name(name)

    @pytest.mark.parametrize("length", [1, MAX_DESCRIPTION_LENGTH])
    def test_description_at_the_length_bounds_passes(self, length: int) -> None:
        validate_description("x" * length)

    @pytest.mark.parametrize("description", ["", "x" * (MAX_DESCRIPTION_LENGTH + 1), None])
    def test_description_out_of_bounds_raises(self, description: Any) -> None:
        with pytest.raises(InterfaceError, match="description"):
            validate_description(description)

    def test_max_description_length_is_the_api_limit(self) -> None:
        assert MAX_DESCRIPTION_LENGTH == 2048


class TestTableNameValidation:
    """Every method that puts the name in a URL rejects a malformed one before any request (so
    `orders#suffix` can't address `orders` as a URL fragment, nor `x/../y` another resource)."""

    CALLS = [
        pytest.param(lambda api, name: api.enable(name, description=DESCRIPTION), id="enable"),
        pytest.param(lambda api, name: api.get(name), id="get"),
        pytest.param(lambda api, name: api.update(name, description=DESCRIPTION), id="update"),
        pytest.param(lambda api, name: api.disable(name), id="disable"),
    ]

    @pytest.mark.parametrize("call", CALLS)
    @pytest.mark.parametrize("name", MALFORMED_TABLE_NAMES)
    def test_malformed_name_is_rejected_before_any_request(self, call, name: str) -> None:
        api = _api(resolve_kafka_cluster_id=Mock(side_effect=AssertionError("no cluster lookup")))
        api._request = Mock()
        with pytest.raises(InterfaceError, match="table name"):
            call(api, name)
        api._request.assert_not_called()


class TestGet:
    def test_gets_with_environment_and_cluster_params(self) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(phase="ACTIVE")))
        topic = api.get("orders")
        args, kwargs = api._request.call_args
        assert args[0] == f"{RESOURCE_PATH}/orders"
        assert kwargs["params"] == {"environment": "env-1", "spec.kafka_cluster": "lkc-1"}
        assert topic.phase is RtcePhase.ACTIVE

    def test_404_raises_not_found(self) -> None:
        api = _api()
        api._request = failing_request(404)
        with pytest.raises(RtceTopicNotFoundError) as exc:
            api.get("orders")
        assert exc.value.table_name == "orders"


class TestUpdate:
    def test_patches_description(self) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(phase="ACTIVE")))
        api.update("orders", description="new", wait_for_queryable=False)
        args, kwargs = api._request.call_args
        assert args[0] == f"{RESOURCE_PATH}/orders"
        assert kwargs["method"] == "PATCH"
        assert kwargs["json"]["spec"]["description"] == "new"

    def test_404_raises_not_found(self) -> None:
        api = _api()
        api._request = failing_request(404)
        with pytest.raises(RtceTopicNotFoundError):
            api.update("orders", description="new")

    def test_degraded_is_settled_for_an_update(self) -> None:
        """A description change can't repair a degradation, so the update returns rather than
        waiting out (and timing out on) an update that was applied."""
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(phase="DEGRADED")))
        api._get_enablement = Mock()  # type: ignore[method-assign]
        assert api.update("orders", description="new").phase is RtcePhase.DEGRADED
        api._get_enablement.assert_not_called()

    def test_update_waits_out_pending_to_degraded(self, mocker) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(_topic_body(phase="PENDING")))
        _no_sleep(mocker)
        api._get_enablement = Mock(  # type: ignore[method-assign]
            return_value=RtceTopic.from_response(_topic_body(phase="DEGRADED"))
        )
        assert api.update("orders", description="new").phase is RtcePhase.DEGRADED
        api._get_enablement.assert_called_once()

    def test_description_is_validated(self) -> None:
        api = _api()
        api._request = Mock()
        with pytest.raises(InterfaceError, match="description"):
            api.update("orders", description="")
        api._request.assert_not_called()


class TestDisable:
    def test_deletes_with_params_then_waits_for_404(self, mocker) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(status_code=204))
        _no_sleep(mocker, 2)
        api._get_enablement = Mock(  # type: ignore[method-assign]
            side_effect=[
                RtceTopic.from_response(_topic_body(phase="DELETING")),
                RtceTopicNotFoundError("gone", table_name="orders"),
            ]
        )
        api.disable("orders")
        args, kwargs = api._request.call_args
        assert args[0] == f"{RESOURCE_PATH}/orders"
        assert kwargs["method"] == "DELETE"
        assert kwargs["params"] == {"environment": "env-1", "spec.kafka_cluster": "lkc-1"}
        assert api._get_enablement.call_count == 2

    def test_no_wait_returns_after_the_delete(self) -> None:
        api = _api()
        api._request = Mock(return_value=ok_response(status_code=204))
        api._get_enablement = Mock()  # type: ignore[method-assign]
        api.disable("orders", wait_for_removal=False)
        api._get_enablement.assert_not_called()

    def test_404_raises_not_found(self) -> None:
        api = _api()
        api._request = failing_request(404)
        with pytest.raises(RtceTopicNotFoundError):
            api.disable("orders")


class TestGetRtceApi:
    def test_composed_lazily_once_and_cached(self) -> None:
        conn = _connect(cloud_api_key="ck", cloud_api_secret="cs")
        assert conn._rtce_api is None
        assert conn.get_rtce_api() is conn.get_rtce_api()

    def test_closed_connection_raises(self) -> None:
        conn = _connect(cloud_api_key="ck", cloud_api_secret="cs")
        conn.close()
        with pytest.raises(InterfaceError, match="closed"):
            conn.get_rtce_api()

    def test_requests_carry_the_rtce_credential(self) -> None:
        conn = _connect(cloud_api_key="ck", cloud_api_secret="cs")
        client = Mock()
        client.request = Mock(return_value=Mock(content=b"{}"))
        install_controlplane_httpx(conn, client)
        conn.get_rtce_api()._request("/x", method="POST", json={}, raise_for_status=False)
        client.request.assert_called_once_with(
            "POST",
            "/x",
            json={},
            auth=conn._credentials.for_surface(ControlPlaneSurface.RTCE),
        )


class TestRtceCredentials:
    """RTCE takes a global key or the cloud pair (as Artifacts does), never a dedicated one."""

    def test_cloud_pair_authenticates_rtce(self) -> None:
        conn = _connect(cloud_api_key="ck", cloud_api_secret="cs")
        auth = conn._credentials.for_surface(ControlPlaneSurface.RTCE)
        assert auth is not None

    def test_global_pair_authenticates_rtce(self) -> None:
        conn = _connect(global_api_key="gk", global_api_secret="gs")
        assert conn._credentials.for_surface(ControlPlaneSurface.RTCE) is not None

    def test_no_control_plane_key_fails_closed_naming_the_cloud_pair(self) -> None:
        conn = _connect()
        with pytest.raises(ProgrammingError, match="cloud_api_key/cloud_api_secret"):
            conn._credentials.for_surface(ControlPlaneSurface.RTCE)

    def test_tableflow_pair_does_not_reach_rtce(self) -> None:
        conn = _connect(tableflow_api_key="tk", tableflow_api_secret="ts")
        with pytest.raises(ProgrammingError):
            conn._credentials.for_surface(ControlPlaneSurface.RTCE)

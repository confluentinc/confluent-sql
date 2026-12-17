"""Unit tests for `ConnectionTransport`, the collaborator that owns a `Connection`'s HTTP plumbing:
the two `ServiceClient`s (Flink gateway data plane, control plane), their endpoints, User-Agent
and timeouts (#290).

`Connection`-level behavior (error precedence in `__init__`, cloud inference settling the endpoint,
...) is covered by the `test_connection_*_unit.py` modules; this file drives the collaborator
directly. No test here touches the network: the httpx clients are built (lazily, as in production)
but never asked to send.
"""

from __future__ import annotations

import dataclasses
from functools import partial
from unittest.mock import patch

import httpx
import pytest

from confluent_sql import InterfaceError, InternalError, ProgrammingError
from confluent_sql.connect_options import DEFAULT_TIMEOUTS, Timeouts
from confluent_sql.credentials import AuthMethod, ConnectionCredentials, KeyPair, KeyScope
from confluent_sql.transport import (
    CLOUD_INFERENCE_HINT,
    DEFAULT_CONTROLPLANE_ENDPOINT,
    CloudScope,
    ConnectionTransport,
    flink_endpoint_for,
    resolve_cloud_scope,
    resolve_flink_endpoint,
)

FLINK_ENDPOINT = "https://flink.us-east-2.aws.confluent.cloud"
DATAPLANE_PATH = "/sql/v1/organizations/org-1/environments/env-1"
USER_AGENT = "transport-test/1.0"


def _credentials() -> ConnectionCredentials:
    credentials = ConnectionCredentials()
    credentials.configure_api_key_mode(AuthMethod(keys={KeyScope.FLINK: KeyPair("fk", "fs")}))
    return credentials


def _no_endpoint_transport(**overrides) -> ConnectionTransport:
    """A transport over API-key credentials whose Flink endpoint is still pending, as under cloud
    inference (#310)."""
    kwargs = {
        "credentials": _credentials(),
        "timeouts": DEFAULT_TIMEOUTS,
        "user_agent": USER_AGENT,
        "controlplane_endpoint": None,
        "dataplane_path": lambda: DATAPLANE_PATH,
    }
    kwargs.update(overrides)
    return ConnectionTransport(**kwargs)


def _transport(**overrides) -> ConnectionTransport:
    """The same, with its Flink endpoint already settled."""
    transport = _no_endpoint_transport(**overrides)
    transport.set_flink_endpoint(FLINK_ENDPOINT)
    return transport


class TestFlinkEndpointFor:
    def test_builds_the_regional_gateway_url(self) -> None:
        assert flink_endpoint_for("aws", "us-east-2") == FLINK_ENDPOINT


class TestResolveFlinkEndpoint:
    """The endpoint-vs-cloud-info gate (#213, #310): which Flink endpoint to use, or None to infer
    it later from the database's Kafka cluster. Precedence: endpoint, then a complete provider and
    region pair, then inference, else a per-field error."""

    @staticmethod
    def _resolve(*, endpoint=None, provider=None, region=None, can_infer=False):
        return resolve_flink_endpoint(
            endpoint=endpoint, cloud_provider=provider, cloud_region=region, can_infer=can_infer
        )

    def test_an_endpoint_wins_over_everything_and_passes_through(self) -> None:
        # A provider/region beside an endpoint only scopes artifact calls (#319); it is not an
        # error, and inference is never attempted.
        assert self._resolve(
            endpoint="https://flink.private.test", provider="aws", region="r", can_infer=True
        ) == ("https://flink.private.test")

    def test_a_complete_pair_builds_the_regional_endpoint_without_inferring(self) -> None:
        assert self._resolve(provider="aws", region="us-east-2", can_infer=True) == FLINK_ENDPOINT

    @pytest.mark.parametrize(
        ("provider", "region"), [(None, None), ("aws", None), (None, "us-east-2"), ("", "")]
    )
    def test_an_incomplete_pair_defers_to_inference_when_it_is_possible(
        self, provider, region
    ) -> None:
        assert self._resolve(provider=provider, region=region, can_infer=True) is None

    @pytest.mark.parametrize("endpoint", [None, ""])
    def test_a_falsy_endpoint_counts_as_absent(self, endpoint) -> None:
        assert self._resolve(endpoint=endpoint, provider="aws", region="us-east-2") == (
            FLINK_ENDPOINT
        )

    @pytest.mark.parametrize(
        ("provider", "region", "missing"),
        [
            (None, None, "provider"),
            (None, "us-east-2", "provider"),
            ("aws", None, "region"),
            ("aws", "", "region"),
        ],
    )
    def test_names_the_missing_field_when_nothing_can_be_inferred(
        self, provider, region, missing
    ) -> None:
        with pytest.raises(InterfaceError) as excinfo:
            self._resolve(provider=provider, region=region)

        assert str(excinfo.value) == (
            f"Cloud {missing} is required when endpoint is not provided" + CLOUD_INFERENCE_HINT
        )


class TestControlplane:
    def test_defaults_to_the_public_api_host(self) -> None:
        transport = _transport()

        assert transport.controlplane_endpoint == DEFAULT_CONTROLPLANE_ENDPOINT
        assert str(transport.controlplane.httpx_client.base_url).rstrip("/") == (
            DEFAULT_CONTROLPLANE_ENDPOINT
        )

    @pytest.mark.parametrize("given", ["https://api.example.test", "https://api.example.test/"])
    def test_custom_endpoint_loses_any_trailing_slash(self, given: str) -> None:
        transport = _transport(controlplane_endpoint=given)

        assert transport.controlplane_endpoint == "https://api.example.test"
        assert str(transport.controlplane.httpx_client.base_url).rstrip("/") == (
            "https://api.example.test"
        )

    def test_client_carries_no_credential_of_its_own(self) -> None:
        # Each request names its surface's credential; see Connection._controlplane_request.
        assert _transport().controlplane.httpx_client.auth is None

    def test_client_carries_user_agent_and_timeout(self) -> None:
        timeouts = dataclasses.replace(DEFAULT_TIMEOUTS, httpx_request_timeout_secs=7.5)
        client = _transport(timeouts=timeouts).controlplane.httpx_client

        assert client.headers["User-Agent"] == USER_AGENT
        assert client.timeout == httpx.Timeout(7.5)


class TestDataplane:
    def test_base_url_is_the_endpoint_plus_the_late_bound_path(self) -> None:
        path = {"value": "/sql/v1/organizations/org-A/environments/env-A"}
        transport = _transport(dataplane_path=lambda: path["value"])
        # Not read until the client is first built, so a path settled late in __init__ is honored.
        path["value"] = DATAPLANE_PATH

        client = transport.dataplane.httpx_client

        assert str(client.base_url).rstrip("/") == FLINK_ENDPOINT + DATAPLANE_PATH

    def test_client_authenticates_with_the_flink_credential(self) -> None:
        credentials = _credentials()
        client = _transport(credentials=credentials).dataplane.httpx_client

        assert client.auth is credentials.flink_auth

    def test_client_carries_user_agent_and_timeout(self) -> None:
        timeouts = dataclasses.replace(DEFAULT_TIMEOUTS, httpx_request_timeout_secs=7.5)
        client = _transport(timeouts=timeouts).dataplane.httpx_client

        assert client.headers["User-Agent"] == USER_AGENT
        assert client.timeout == httpx.Timeout(7.5)

    def test_building_before_the_endpoint_is_settled_is_a_driver_bug(self) -> None:
        with pytest.raises(InternalError, match="Flink endpoint"):
            _no_endpoint_transport().dataplane.httpx_client  # noqa: B018

    def test_clients_are_built_lazily_and_once(self) -> None:
        with patch("confluent_sql.transport.httpx.Client", wraps=httpx.Client) as client_class:
            transport = _transport()
            assert client_class.call_count == 0

            first = transport.dataplane.httpx_client
            assert transport.dataplane.httpx_client is first
            assert client_class.call_count == 1

            transport.controlplane.httpx_client  # noqa: B018
            assert client_class.call_count == 2


class TestRequestEntryPoints:
    """`dataplane_request` / `controlplane_request` are what callers send through, so they never
    reach through to a `ServiceClient`. Each is a method that looks up the live client's `request`
    on every call, so one that is held on to never goes stale."""

    def test_dataplane_request_sends_on_the_dataplane_client_only(self) -> None:
        transport = _transport()
        with (
            patch.object(transport.dataplane, "request") as dataplane,
            patch.object(transport.controlplane, "request") as controlplane,
        ):
            result = transport.dataplane_request("/statements", method="POST", json={"a": 1})

        dataplane.assert_called_once_with("/statements", method="POST", json={"a": 1})
        controlplane.assert_not_called()
        assert result is dataplane.return_value

    def test_controlplane_request_sends_on_the_controlplane_client_only(self) -> None:
        transport = _transport()
        with (
            patch.object(transport.dataplane, "request") as dataplane,
            patch.object(transport.controlplane, "request") as controlplane,
        ):
            result = transport.controlplane_request("/org/v2/organizations", auth=None)

        controlplane.assert_called_once_with("/org/v2/organizations", auth=None)
        dataplane.assert_not_called()
        assert result is controlplane.return_value

    @pytest.mark.parametrize("plane", ["dataplane", "controlplane"])
    def test_a_held_entry_point_still_finds_the_live_client(self, plane: str) -> None:
        """A long-lived collaborator (the statements API) holds the entry point itself. Looking
        up the client's `request` happens on each call, so a patch made after it was captured is
        honored -- and nothing stale is kept."""
        transport = _transport()
        held = getattr(transport, f"{plane}_request")  # captured once, before the patch

        with patch.object(getattr(transport, plane), "request") as patched:
            result = held("/x", method="POST")

        patched.assert_called_once_with("/x", method="POST")
        assert result is patched.return_value


class TestFlinkEndpoint:
    def test_reports_empty_while_pending(self) -> None:
        assert _no_endpoint_transport().flink_endpoint == ""

    @pytest.mark.parametrize("given", [FLINK_ENDPOINT, FLINK_ENDPOINT + "/"])
    def test_set_loses_any_trailing_slash(self, given: str) -> None:
        transport = _no_endpoint_transport()

        transport.set_flink_endpoint(given)

        assert transport.flink_endpoint == FLINK_ENDPOINT

    def test_may_be_replaced_until_the_dataplane_client_is_built(self) -> None:
        transport = _transport()

        transport.set_flink_endpoint("https://flink.other.test")

        assert transport.flink_endpoint == "https://flink.other.test"
        client = transport.dataplane.httpx_client
        assert str(client.base_url).startswith("https://flink.other.test/")

    def test_cannot_be_changed_once_the_dataplane_client_is_built(self) -> None:
        transport = _transport()
        transport.dataplane.httpx_client  # noqa: B018

        with pytest.raises(InternalError, match="already built"):
            transport.set_flink_endpoint("https://flink.other.test")

        assert transport.flink_endpoint == FLINK_ENDPOINT


class TestUserAgent:
    def test_reports_the_constructed_value(self) -> None:
        assert _transport().user_agent == USER_AGENT

    @pytest.mark.parametrize("value", [None, 7, b"bytes"])
    def test_rejects_a_non_string(self, value) -> None:
        with pytest.raises(InterfaceError, match="must be a string"):
            _transport().user_agent = value

    @pytest.mark.parametrize("value", ["", "x" * 101])
    def test_rejects_a_bad_length(self, value: str) -> None:
        with pytest.raises(InterfaceError, match="between 1 and 100"):
            _transport().user_agent = value

    @pytest.mark.parametrize("value", ["", "x" * 101, 7])
    def test_construction_validates_too(self, value) -> None:
        with pytest.raises(InterfaceError):
            _transport(user_agent=value)

    def test_boundary_lengths_are_accepted(self) -> None:
        transport = _transport()
        for value in ("a", "b" * 100):
            transport.user_agent = value
            assert transport.user_agent == value

    def test_rejected_value_leaves_the_old_one_in_place(self) -> None:
        transport = _transport()

        with pytest.raises(InterfaceError):
            transport.user_agent = ""

        assert transport.user_agent == USER_AGENT

    def test_reaches_clients_already_built_and_ones_not_yet_built(self) -> None:
        transport = _transport()
        built = transport.dataplane.httpx_client

        transport.user_agent = "changed/2.0"

        assert built.headers["User-Agent"] == "changed/2.0"
        assert transport.controlplane.httpx_client.headers["User-Agent"] == "changed/2.0"


class TestTimeouts:
    def test_exposes_the_timeouts_it_was_built_with(self) -> None:
        timeouts = Timeouts(httpx_request_timeout_secs=3.0)

        assert _transport(timeouts=timeouts).timeouts is timeouts


class TestClose:
    def test_closes_every_built_client(self) -> None:
        transport = _transport()
        dataplane = transport.dataplane.httpx_client
        controlplane = transport.controlplane.httpx_client

        transport.close()

        assert dataplane.is_closed
        assert controlplane.is_closed

    def test_never_builds_a_client_just_to_close_it(self) -> None:
        with patch("confluent_sql.transport.httpx.Client", wraps=httpx.Client) as client_class:
            _transport().close()

        assert client_class.call_count == 0

    def test_is_idempotent(self) -> None:
        transport = _transport()
        transport.controlplane.httpx_client  # noqa: B018

        transport.close()
        transport.close()


_resolve = partial(resolve_cloud_scope, subject="Artifacts")


class TestResolveCloudScope:
    """Cloud/region come from connect()'s arguments (even alongside an explicit endpoint), else
    from a standard Flink endpoint; ProgrammingError if neither works."""

    PRIVATE_LINK = "https://flink.dom123.us-east-2.aws.private.confluent.cloud"

    def test_cloud_is_uppercased_for_the_api(self) -> None:
        assert _resolve("aws", "us-east-2", "") == CloudScope("AWS", "us-east-2")

    def test_recovered_from_standard_flink_endpoint(self) -> None:
        scope = _resolve("", "", "https://flink.eu-west-1.gcp.confluent.cloud")
        assert scope == CloudScope("GCP", "eu-west-1")

    def test_explicit_cloud_arguments_win_over_endpoint_parse(self) -> None:
        scope = _resolve("aws", "us-east-2", "https://flink.eu-west-1.gcp.confluent.cloud")
        assert scope == CloudScope("AWS", "us-east-2")

    def test_private_link_endpoint_uses_explicit_cloud_arguments(self) -> None:
        assert _resolve("aws", "us-east-2", self.PRIVATE_LINK) == CloudScope("AWS", "us-east-2")

    def test_endpoint_host_is_matched_case_insensitively(self) -> None:
        scope = _resolve("", "", "https://FLINK.EU-West-1.GCP.confluent.cloud")
        assert scope == CloudScope("GCP", "eu-west-1")

    @pytest.mark.parametrize(
        "endpoint",
        [
            "https://flink.internal.example.com",
            PRIVATE_LINK,
            "https://flink.us/east.aws.confluent.cloud",
            "https://flink.us-east-2.aws.confluent.cloud?x=y",
            "https://flink.us-east-2.aws.confluent.cloud/path",
            "https://flink.us_east.aws.confluent.cloud",
            "https://flink.us-east-2.aws.confluent.cloud.example.com",
            "https://flink.us-east-2.aws.confluent.cloud\n",
        ],
        ids=[
            "custom-host",
            "private-link",
            "slash-in-label",
            "query-string",
            "path",
            "underscore",
            "extra-host-suffix",
            "trailing-newline",
        ],
    )
    def test_unrecoverable_endpoint_raises(self, endpoint: str) -> None:
        with pytest.raises(ProgrammingError, match="cloud_provider and cloud_region"):
            _resolve("", "", endpoint)

    @pytest.mark.parametrize(("cloud", "region"), [("aws", ""), ("", "us-east-2")])
    def test_half_supplied_arguments_fall_back_to_the_endpoint(self, cloud, region) -> None:
        scope = _resolve(cloud, region, "https://flink.eu-west-1.gcp.confluent.cloud")
        assert scope == CloudScope("GCP", "eu-west-1")

    def test_none_arguments_are_treated_as_absent(self) -> None:
        with pytest.raises(ProgrammingError, match="cloud_provider and cloud_region"):
            _resolve(None, None, "https://flink.internal.example.com")

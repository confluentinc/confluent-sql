"""Unit tests for wiring interactive human-login OAuth through connect() (#150).

The OAuth machinery (PKCE primitives, callback server, the CCloudOAuth provider, the
process-wide holder) is exercised end to end by the tests under tests/unit/oauth/.
This file tests only the assembly on top: auth="oauth" mode selection/validation on
connect()/Connection, and wiring the acquired provider's two httpx.Auth views onto the driver's
three clients.

Every test here drives a FakeOAuthProvider injected through the internal oauth_provider_factory
testing hook (mirroring oauth.acquire()'s own provider_factory seam) rather than a real browser
login -- see tests/unit/oauth/test_holder_unit.py's FakeProvider for the same pattern one layer
down.
"""

from __future__ import annotations

from typing import Literal
from unittest.mock import Mock

import httpx
import pytest

from confluent_sql import (
    AmbiguousOrganizationError,
    ClusterMismatchError,
    InterfaceError,
    InternalError,
    OperationalError,
    ReauthenticationReason,
    ReauthenticationRequired,
    Timeouts,
    connect,
)
from confluent_sql.connection import Connection
from confluent_sql.credentials import ControlPlaneSurface
from confluent_sql.oauth.config import CCloudOAuthConfig
from confluent_sql.oauth.provider import OAuthMetrics
from confluent_sql.utils import DEFAULT_HTTP_TIMEOUT_SECS
from tests.conftest import controlplane_httpx, install_controlplane_httpx, install_dataplane_httpx

pytestmark = pytest.mark.oauth

CONFIG = CCloudOAuthConfig(
    auth_service_domain="login.confluent.io",
    api_host="https://confluent.cloud",
    client_id="test-client-id",
)

DEFAULT_ORG = "org-from-session"
"""What a `FakeOAuthProvider` reports when `login()` is handed no org -- the analogue of
Confluent Cloud resolving the user's default and reporting it back."""


@pytest.fixture(autouse=True)
def _single_organization_user(monkeypatch):
    """By default every OAuth connection here belongs to exactly one organization -- the one the
    fake login settles on -- so an omitted organization_id passes the login's validation (#311)
    with no network. Tests exercising the multi/zero-organization paths re-patch the lookup."""
    monkeypatch.setattr(Connection, "_lookup_organizations", lambda self: [(DEFAULT_ORG, None)])


class _MarkerAuth(httpx.Auth):
    """A trivial httpx.Auth that stamps an identifiable header, so a request-level test can
    assert the right auth object actually got attached to a client."""

    def __init__(self, marker: str) -> None:
        self.marker = marker

    def auth_flow(self, request: httpx.Request):
        request.headers["X-Marker"] = self.marker
        yield request


class FakeOAuthProvider:
    """A stand-in for `CCloudOAuth` covering the surface Connection touches.

    Implements the `OAuthProvider` protocol structurally. Unlike `test_holder_unit.py`'s
    `FakeProvider` (whose `control_plane_auth`/`data_plane_auth` deliberately raise
    NotImplementedError, since the holder never touches them), this fake needs those views to
    actually work -- they're exactly what `connect()` wires onto the driver's clients.
    """

    def __init__(
        self,
        config: CCloudOAuthConfig,
        http_timeout_secs: float = DEFAULT_HTTP_TIMEOUT_SECS,
        http_user_agent: str = Connection.DEFAULT_USER_AGENT,
    ) -> None:
        self.config = config
        self.http_timeout_secs = http_timeout_secs
        self.http_user_agent = http_user_agent
        self._organization_id: str | None = None
        self.data_plane_auth = _MarkerAuth("dp")
        self.control_plane_auth = _MarkerAuth("cp")
        self.closed = False
        self.metrics_value = OAuthMetrics()
        """Settable by a test, so `Connection.oauth_metrics` can be asserted to delegate to
        whatever this fake's `metrics` property currently returns, rather than to some fixed
        value baked into the fake."""

    def login(self, org_resource_id: str | None = None, *, timeout: float = 0.0) -> None:
        self._organization_id = org_resource_id if org_resource_id is not None else DEFAULT_ORG

    def reauthenticate(self, *, timeout: float = 0.0) -> None:
        # Never exercised here -- reauthenticate() tests live in
        # tests/unit/oauth/test_provider_unit.py and test_holder_unit.py; this fake only needs
        # the method to exist to satisfy the OAuthProvider protocol structurally.
        raise NotImplementedError

    @property
    def organization_id(self) -> str | None:
        return self._organization_id

    @property
    def metrics(self) -> OAuthMetrics:
        return self.metrics_value

    def close(self) -> None:
        self.closed = True


def _oauth_connect(**overrides) -> Connection:
    """connect() in oauth mode with the network-free params filled in, driving a
    `FakeOAuthProvider` instead of a real browser login.

    organization_id defaults to "" (omitted) since, unlike every other mode, auth="oauth" never
    requires it. Tests exercising the org-supplied/mismatch cases override it explicitly.
    """
    params: dict = {
        "auth": "oauth",
        "oauth_config": CONFIG,
        "oauth_provider_factory": FakeOAuthProvider,
        "environment_id": "env-1",
        "organization_id": "",
        "cloud_provider": "aws",
        "cloud_region": "us-east-1",
    }
    params.update(overrides)
    return connect(**params)


def _provider(conn: Connection) -> FakeOAuthProvider:
    """Type-narrowing helper: every oauth-mode Connection in this file is built with
    oauth_provider_factory=FakeOAuthProvider (directly, or via the holder's reuse/join path for
    a second Connection), so the adopted provider is always a FakeOAuthProvider here -- this just
    gives assertions a concrete type instead of the `OAuthProvider | None` it is declared as."""
    provider = conn._credentials._oauth_provider  # noqa: SLF001
    assert isinstance(provider, FakeOAuthProvider)
    return provider


class TestOauthValidation:
    """connect()/Connection validation of auth="oauth" mode selection and its exclusivity."""

    def test_invalid_auth_value_raises(self):
        with pytest.raises(InterfaceError, match="auth must be 'api_key' or 'oauth'"):
            connect(
                auth="bogus",  # type: ignore[arg-type]
                environment_id="env-1",
                organization_id="org-1",
                cloud_provider="aws",
                cloud_region="us-east-1",
            )

    def test_invalid_auth_value_raises_even_with_organization_id_omitted(self):
        """Regression guard: the org-required gate inspects `auth` itself (`auth != "oauth"`), so
        an invalid `auth` value must be validated *before* that gate -- otherwise a caller who
        also omitted organization_id (no global key either) would see the misleading "Organization
        ID is required" instead of the actual mistake."""
        with pytest.raises(InterfaceError, match="auth must be 'api_key' or 'oauth'"):
            connect(
                auth="bogus",  # type: ignore[arg-type]
                environment_id="env-1",
                cloud_provider="aws",
                cloud_region="us-east-1",
            )

    def test_oauth_config_without_auth_raises_even_with_organization_id_omitted(self):
        """Same masking hazard as test_invalid_auth_value_raises_even_with_organization_id_omitted,
        for the oauth_config-without-auth="oauth" mistake specifically."""
        with pytest.raises(
            InterfaceError, match="oauth_config may only be supplied when auth='oauth'"
        ):
            connect(
                oauth_config=CONFIG,
                environment_id="env-1",
                cloud_provider="aws",
                cloud_region="us-east-1",
            )

    @pytest.mark.parametrize("auth_kwargs", [{}, {"auth": "api_key"}])
    def test_oauth_config_without_auth_oauth_raises(self, auth_kwargs):
        with pytest.raises(
            InterfaceError, match="oauth_config may only be supplied when auth='oauth'"
        ):
            connect(
                oauth_config=CONFIG,
                environment_id="env-1",
                organization_id="org-1",
                cloud_provider="aws",
                cloud_region="us-east-1",
                **auth_kwargs,
            )

    @pytest.mark.parametrize(
        "key_param",
        [
            "global_api_key",
            "global_api_secret",
            "flink_api_key",
            "flink_api_secret",
            "tableflow_api_key",
            "tableflow_api_secret",
            "connect_api_key",
            "connect_api_secret",
            "cloud_api_key",
            "cloud_api_secret",
        ],
    )
    def test_auth_oauth_mutually_exclusive_with_each_api_key_param(self, key_param):
        """auth="oauth" combined with any API-key param raises the specific exclusivity error."""
        with pytest.raises(
            InterfaceError,
            match="auth='oauth' cannot be combined with API key credentials",
        ):
            _oauth_connect(**{key_param: "some-value"})

    @pytest.mark.parametrize(
        "byoidc_kwargs",
        [
            {"external_access_token": "tok-xyz"},
            {"identity_pool_id": "pool-9"},
            {"external_access_token": "tok-xyz", "identity_pool_id": "pool-9"},
        ],
        ids=["token_only", "pool_only", "both"],
    )
    def test_auth_oauth_mutually_exclusive_with_any_byoidc_param(self, byoidc_kwargs):
        """Either BYOIDC parameter alone (not just the complete pair) trips the exclusivity error,
        before the BYOIDC pair-completeness check could report a different mistake."""
        with pytest.raises(
            InterfaceError,
            match="auth='oauth' cannot be combined with external_access_token",
        ):
            _oauth_connect(**byoidc_kwargs)

    def test_auth_oauth_does_not_require_organization_id(self):
        """Unlike every other mode, omitting organization_id under auth="oauth" is not an error --
        it's discovered from the interactive login's session instead."""
        conn = _oauth_connect()
        assert conn.organization_id == DEFAULT_ORG

    def test_organization_id_can_be_omitted_from_the_call_entirely(self):
        """organization_id defaults to "" on connect() itself, so a caller can drop the kwarg
        entirely -- not just pass organization_id="" -- under auth="oauth"."""
        conn = connect(
            auth="oauth",
            oauth_config=CONFIG,
            oauth_provider_factory=FakeOAuthProvider,
            environment_id="env-1",
            cloud_provider="aws",
            cloud_region="us-east-1",
        )
        assert conn.organization_id == DEFAULT_ORG

    def test_http_timeout_secs_reaches_the_oauth_provider(self):
        """The provider's private token-chain client must honor the caller's http_timeout_secs,
        not fall back to httpx's implicit default."""
        conn = _oauth_connect(timeouts=Timeouts(httpx_request_timeout_secs=3.5))
        assert _provider(conn).http_timeout_secs == 3.5

    def test_default_http_timeout_secs_reaches_the_oauth_provider(self):
        conn = _oauth_connect()
        assert _provider(conn).http_timeout_secs == DEFAULT_HTTP_TIMEOUT_SECS

    def test_http_user_agent_reaches_the_oauth_provider(self):
        """The provider's private token-chain client must identify as the caller's
        http_user_agent, not httpx's stock one."""
        conn = _oauth_connect(http_user_agent="my-app/1.0")
        assert _provider(conn).http_user_agent == "my-app/1.0"

    def test_default_http_user_agent_reaches_the_oauth_provider(self):
        conn = _oauth_connect()
        assert _provider(conn).http_user_agent == Connection.DEFAULT_USER_AGENT

    def test_auth_api_key_default_is_unaffected(self):
        """Regression guard: omitting auth= behaves exactly as before (api_key mode)."""
        conn = connect(
            global_api_key="gk",
            global_api_secret="gs",
            environment_id="env-1",
            organization_id="org-1",
            cloud_provider="aws",
            cloud_region="us-east-1",
        )
        assert not conn._credentials.is_oauth
        assert conn._credentials.oauth_metrics is None


class TestOauthAuthWiring:
    """The auth objects auth="oauth" installs on the httpx clients."""

    def test_oauth_flink_auth_is_providers_data_plane_auth(self):
        conn = _oauth_connect()
        assert conn._credentials.flink_auth is _provider(conn).data_plane_auth

    @pytest.mark.parametrize("surface", list(ControlPlaneSurface))
    def test_oauth_surface_auth_is_providers_control_plane_auth(self, surface):
        """One control-plane token reaches Tableflow, Connect, Artifacts, and CMK alike -- every
        surface shares the very same object."""
        conn = _oauth_connect()
        assert conn._credentials.for_surface(surface) is _provider(conn).control_plane_auth

    def test_api_key_mode_controlplane_auth_is_now_a_basicauth_instance(self):
        """Regression pin for the tuple->httpx.Auth widening oauth mode needed: a global-key
        connection's control-plane auth is now an httpx.BasicAuth object, not a raw (key, secret)
        tuple."""
        conn = connect(
            global_api_key="gk",
            global_api_secret="gs",
            environment_id="env-1",
            organization_id="org-1",
            cloud_provider="aws",
            cloud_region="us-east-1",
        )
        for surface in ControlPlaneSurface:
            assert isinstance(conn._credentials.for_surface(surface), httpx.BasicAuth)


class TestOauthMetrics:
    """`Connection.oauth_metrics` -- the supported replacement for peeking at
    the provider's `metrics` directly."""

    def test_none_outside_oauth_mode(self):
        conn = connect(
            global_api_key="gk",
            global_api_secret="gs",
            environment_id="env-1",
            organization_id="org-1",
            cloud_provider="aws",
            cloud_region="us-east-1",
        )
        assert conn.oauth_metrics is None

    def test_delegates_to_the_providers_metrics(self):
        conn = _oauth_connect()
        provider = _provider(conn)
        provider.metrics_value = OAuthMetrics(refresh_chain_count=3, refresh_chain_secs=1.5)
        assert conn.oauth_metrics == provider.metrics_value


class TestOauthCmkCapabilityGain:
    """The genuine capability gain over API-key mode: CMK/Tableflow/Connect reach with no global
    key, since one control-plane token covers all three."""

    def test_resolve_kafka_cluster_id_succeeds_under_oauth_without_global_key(self):
        conn = _oauth_connect(database="mydb")

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "data": [{"id": "lkc-123", "spec": {"display_name": "mydb"}}],
                    "metadata": {},
                },
            )

        # Install the client directly (as test_connection_byoidc_unit.py does for the Flink
        # client) rather than driving the control-plane ServiceClient's own lazy construction, so
        # the mock transport is in place before any request fires.
        install_controlplane_httpx(
            conn,
            httpx.Client(
                base_url=conn._transport.controlplane_endpoint,
                transport=httpx.MockTransport(handler),
            ),
        )
        try:
            assert conn._resolve_kafka_cluster_id() == "lkc-123"
        finally:
            conn.close()

    def test_tableflow_and_connect_clients_build_successfully_under_oauth(self):
        """No surface's ProgrammingError fires under oauth mode -- every surface has a credential,
        and the one control-plane client builds."""
        conn = _oauth_connect()
        try:
            _ = controlplane_httpx(conn)
            auths = [conn._credentials.for_surface(surface) for surface in ControlPlaneSurface]
        finally:
            conn.close()
        assert all(auth is _provider(conn).control_plane_auth for auth in auths)


class TestOauthOrganizationId:
    """organization_id discovery under auth="oauth" and the one-identity guard the
    holder already enforces once `connect()` actually calls into it."""

    def test_organization_id_supplied_scopes_the_session(self):
        conn = _oauth_connect(organization_id="org-X")
        assert conn.organization_id == "org-X"
        assert _provider(conn).organization_id == "org-X"

    def test_organization_id_omitted_resolved_from_session(self):
        conn = _oauth_connect(organization_id="")
        assert conn.organization_id == DEFAULT_ORG

    def test_second_connect_mismatched_organization_id_raises_interface_error(self):
        _oauth_connect(organization_id="org-X")
        with pytest.raises(
            InterfaceError, match="already has an interactive OAuth login for organization"
        ):
            _oauth_connect(organization_id="org-Y")

    def test_second_connect_omitted_organization_id_inherits_established_org(self):
        _oauth_connect(organization_id="org-X")
        conn2 = _oauth_connect(organization_id="")
        assert conn2.organization_id == "org-X"


def _recording_factory(providers: list[FakeOAuthProvider]):
    """An `oauth_provider_factory` that records each provider it builds, so a test can see how many
    logins were attempted and which were closed."""

    def factory(*args, **kwargs):
        providers.append(FakeOAuthProvider(*args, **kwargs))
        return providers[-1]

    return factory


class TestOauthOrganizationResolution:
    """An omitted organization_id is checked against /org/v2/organizations as part of the login
    itself, exactly the rule a global key applies, rather than taken silently from the login's
    default (#311)."""

    def test_single_organization_passes_and_the_logins_organization_is_used(self, monkeypatch):
        """The listing only has to find exactly one organization; the connection then uses the
        organization the login's tokens are scoped to, never a second opinion from the listing."""
        lookup = Mock(return_value=[("org-listed", "Listed")])
        monkeypatch.setattr(Connection, "_lookup_organizations", lambda self: lookup())
        conn = _oauth_connect(organization_id="")
        lookup.assert_called_once()
        assert conn.organization_id == DEFAULT_ORG
        lookup.assert_called_once()

    def test_multiple_organizations_raise_ambiguous_error_from_connect(self, monkeypatch):
        monkeypatch.setattr(
            Connection,
            "_lookup_organizations",
            lambda self: [("org-a", "Alpha"), ("org-b", None)],
        )
        with pytest.raises(AmbiguousOrganizationError) as exc:
            _oauth_connect(organization_id="")
        assert exc.value.organization_ids == ["org-a", "org-b"]
        assert 'org-a ("Alpha")' in str(exc.value)

    def test_no_organizations_raises_operational_error_from_connect(self, monkeypatch):
        monkeypatch.setattr(Connection, "_lookup_organizations", lambda self: [])
        with pytest.raises(OperationalError, match="No organizations visible") as exc:
            _oauth_connect(organization_id="")
        assert not isinstance(exc.value, AmbiguousOrganizationError)

    def test_failed_resolution_closes_the_half_built_connection(self, monkeypatch):
        closed: list[Connection] = []
        real_close = Connection.close

        def spy_close(self):
            closed.append(self)
            real_close(self)

        monkeypatch.setattr(Connection, "close", spy_close)
        monkeypatch.setattr(Connection, "_lookup_organizations", lambda self: [])
        with pytest.raises(OperationalError):
            _oauth_connect(organization_id="")
        assert len(closed) == 1

    def test_explicit_organization_id_skips_the_lookup(self, monkeypatch):
        lookup = Mock(side_effect=AssertionError("must not list organizations"))
        monkeypatch.setattr(Connection, "_lookup_organizations", lambda self: lookup())
        conn = _oauth_connect(organization_id="org-X")
        assert conn.organization_id == "org-X"
        lookup.assert_not_called()

    def test_lookup_goes_through_the_organization_surface_with_the_logins_auth(self, monkeypatch):
        monkeypatch.undo()  # use the real _lookup_organizations
        sent: list[tuple[ControlPlaneSurface, httpx.Auth]] = []

        def fake_request(self, surface, url, **kwargs):
            # What the real _controlplane_request attaches, which the login's validation needs
            # wired before the connection has finished constructing.
            sent.append((surface, self._credentials.for_surface(surface)))
            response = Mock()
            response.json.return_value = {"data": [{"id": "org-1"}], "metadata": {}}
            return response

        monkeypatch.setattr(Connection, "_controlplane_request", fake_request)
        conn = _oauth_connect(organization_id="")
        assert [surface for surface, _ in sent] == [ControlPlaneSurface.ORGANIZATION]
        assert sent[0][1] is _provider(conn).control_plane_auth

    def test_a_login_that_settles_no_organization_is_a_driver_bug(self):
        class OrglessProvider(FakeOAuthProvider):
            def login(self, org_resource_id=None, *, timeout=0.0):
                pass

        with pytest.raises(InternalError, match="driver bug"):
            _oauth_connect(organization_id="", oauth_provider_factory=OrglessProvider)


class TestOauthAmbiguityIsALoginFailure:
    """The ambiguity check runs inside the process-wide login, so a failed check fails that login
    like any other: the half-built provider is closed and the slot cleared. Nothing is left
    established with an organization the user never chose, so a retry naming one just works."""

    def test_retry_with_an_explicit_org_after_the_ambiguity_error_succeeds(self, monkeypatch):
        providers: list[FakeOAuthProvider] = []
        factory = _recording_factory(providers)
        monkeypatch.setattr(
            Connection, "_lookup_organizations", lambda self: [("org-a", None), ("org-b", None)]
        )
        with pytest.raises(AmbiguousOrganizationError):
            _oauth_connect(organization_id="", oauth_provider_factory=factory)
        assert providers[0].closed

        conn = _oauth_connect(organization_id="org-b", oauth_provider_factory=factory)
        assert conn.organization_id == "org-b"
        assert len(providers) == 2

    def test_zero_organizations_fails_the_login_too(self, monkeypatch):
        providers: list[FakeOAuthProvider] = []
        monkeypatch.setattr(Connection, "_lookup_organizations", lambda self: [])
        with pytest.raises(OperationalError):
            _oauth_connect(organization_id="", oauth_provider_factory=_recording_factory(providers))
        assert providers[0].closed

    def test_omitted_org_inherits_an_established_logins_org_without_listing(self, monkeypatch):
        """The established login's organization was either named or already validated, so a later
        connect() that omits it inherits it -- no listing, even for a multi-organization user."""
        _oauth_connect(organization_id="org-X")
        monkeypatch.setattr(
            Connection,
            "_lookup_organizations",
            lambda self: pytest.fail("an established login must not be re-validated"),
        )
        assert _oauth_connect(organization_id="").organization_id == "org-X"

    def test_a_validated_login_is_not_validated_again(self, monkeypatch):
        lookup = Mock(return_value=[(DEFAULT_ORG, None)])
        monkeypatch.setattr(Connection, "_lookup_organizations", lambda self: lookup())
        _oauth_connect(organization_id="")
        assert _oauth_connect(organization_id="").organization_id == DEFAULT_ORG
        lookup.assert_called_once()


class TestOauthLoginValidationNeverReauthenticates:
    """The validation's listing runs inside the login's own `acquire()`, before the holder has
    published the provider. There is nothing established to re-authenticate, so
    `ReauthenticationRequired` there must propagate as the authentication failure it is, not be
    "recovered" by `reauth="auto"` into a ProgrammingError about a missing login."""

    @staticmethod
    def _lookup_that_is_refused(connection: Connection) -> list[tuple[str, str | None]]:
        """A listing sent through the real policy chokepoint, as the real request is."""

        def refused() -> httpx.Response:
            raise ReauthenticationRequired("session dead", ReauthenticationReason.ABSOLUTE_EXPIRY)

        connection._credentials.send_with_policy(refused)
        raise AssertionError("unreachable: the refused request always raises")

    def test_reauthentication_required_propagates_under_auto_and_the_policy_is_restored(
        self, monkeypatch
    ):
        reauth_mock = Mock()
        monkeypatch.setattr("confluent_sql.credentials.oauth_reauthenticate", reauth_mock)
        monkeypatch.setattr(Connection, "_lookup_organizations", self._lookup_that_is_refused)
        built: list[Connection] = []
        real_close = Connection.close

        def spy_close(conn):
            built.append(conn)
            real_close(conn)

        monkeypatch.setattr(Connection, "close", spy_close)
        providers: list[FakeOAuthProvider] = []

        with pytest.raises(ReauthenticationRequired):
            _oauth_connect(
                organization_id="",
                reauth="auto",
                oauth_provider_factory=_recording_factory(providers),
            )

        reauth_mock.assert_not_called()
        assert providers[0].closed
        assert [conn._credentials.reauth_policy for conn in built] == ["auto"]

    @pytest.mark.parametrize("policy", ["auto", "raise"])
    def test_the_configured_policy_survives_a_successful_validation(self, policy):
        conn = _oauth_connect(organization_id="", reauth=policy)
        assert conn._credentials.reauth_policy == policy


class TestOauthClose:
    """Connection.close() under auth="oauth" never closes the shared provider -- it is
    process-shared, so tearing it down here could break another live Connection."""

    def test_close_does_not_close_the_shared_provider(self):
        conn = _oauth_connect()
        provider = _provider(conn)

        conn.close()

        assert provider.closed is False

    def test_close_is_idempotent(self):
        conn = _oauth_connect()
        conn.close()
        conn.close()
        assert conn.is_closed


class _FlakyReauthAuth(httpx.Auth):
    """Raises `ReauthenticationRequired` on its first use, then stamps a bearer normally --
    the shape a real oauth-mode auth view takes once a request hits the wall and someone (the
    driver's "auto" policy, or the app itself under "raise") recovers the session."""

    def __init__(self) -> None:
        self.calls = 0

    def auth_flow(self, request: httpx.Request):
        self.calls += 1
        if self.calls == 1:
            raise ReauthenticationRequired("session dead", ReauthenticationReason.ABSOLUTE_EXPIRY)
        request.headers["Authorization"] = "Bearer fresh-token"
        yield request


def _connection_with_flaky_flink_auth(
    reauth: Literal["auto", "raise"],
) -> tuple[Connection, _FlakyReauthAuth]:
    """A plain api_key-mode Connection whose Flink client is swapped for one backed by
    `_FlakyReauthAuth`, so `ConnectionCredentials.send_with_policy` can be exercised directly
    without a real oauth-mode login. `reauth` is poked onto the private attribute rather than
    threaded through connect()'s validation, since that validation (tested separately below) only
    allows a non-default `reauth` together with `auth="oauth"`.
    """
    conn = connect(
        global_api_key="gk",
        global_api_secret="gs",
        environment_id="env-1",
        organization_id="org-1",
        cloud_provider="aws",
        cloud_region="us-east-1",
    )
    conn._credentials.reauth_policy = reauth
    auth = _FlakyReauthAuth()
    install_dataplane_httpx(
        conn,
        httpx.Client(  # noqa: SLF001
            auth=auth,
            base_url="https://flink.example.confluent.cloud",
            transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
        ),
    )
    return conn, auth


class TestReauthPolicy:
    """The `reauth=` policy knob and `ConnectionCredentials.send_with_policy`, the chokepoint that
    applies it whenever a request raises `ReauthenticationRequired`."""

    def test_validation_rejects_an_invalid_value(self):
        with pytest.raises(InterfaceError, match="reauth must be 'auto' or 'raise'"):
            connect(
                reauth="bogus",  # type: ignore[arg-type]
                environment_id="env-1",
                organization_id="org-1",
                cloud_provider="aws",
                cloud_region="us-east-1",
            )

    def test_validation_rejects_a_non_default_value_combined_with_api_key_mode(self):
        with pytest.raises(InterfaceError, match="reauth may only be supplied when auth='oauth'"):
            connect(
                reauth="raise",
                global_api_key="gk",
                global_api_secret="gs",
                environment_id="env-1",
                organization_id="org-1",
                cloud_provider="aws",
                cloud_region="us-east-1",
            )

    def test_oauth_connection_defaults_reauth_to_auto(self):
        conn = _oauth_connect()
        assert conn._credentials.reauth_policy == "auto"

    def test_oauth_connection_honors_an_explicit_reauth(self):
        conn = _oauth_connect(reauth="raise")
        assert conn._credentials.reauth_policy == "raise"

    def test_auto_policy_reauthenticates_and_retries_transparently(self, monkeypatch):
        conn, auth = _connection_with_flaky_flink_auth("auto")
        reauth_mock = Mock()
        monkeypatch.setattr("confluent_sql.credentials.oauth_reauthenticate", reauth_mock)
        try:
            response = conn._transport.dataplane_request("/some/path")
        finally:
            conn.close()

        assert response.status_code == 200
        reauth_mock.assert_called_once_with()
        assert auth.calls == 2

    def test_raise_policy_leaves_the_exception_unhandled_and_unretried(self, monkeypatch):
        conn, auth = _connection_with_flaky_flink_auth("raise")
        reauth_mock = Mock()
        monkeypatch.setattr("confluent_sql.credentials.oauth_reauthenticate", reauth_mock)
        try:
            with pytest.raises(ReauthenticationRequired):
                conn._transport.dataplane_request("/some/path")
        finally:
            conn.close()

        reauth_mock.assert_not_called()
        assert auth.calls == 1

    def test_artifact_get_honors_the_auto_policy(self, monkeypatch):
        """Artifact GETs take the retrying path (via `_send_untranslated`), which must go through
        `ConnectionCredentials.send_with_policy` like every other request path."""
        conn, auth = _connection_with_flaky_flink_auth("auto")
        install_controlplane_httpx(
            conn,
            httpx.Client(  # noqa: SLF001
                base_url="https://api.example.confluent.cloud",
                transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
            ),
        )
        conn._credentials._surface_auth[ControlPlaneSurface.ARTIFACTS] = auth  # noqa: SLF001
        reauth_mock = Mock()
        monkeypatch.setattr("confluent_sql.credentials.oauth_reauthenticate", reauth_mock)
        try:
            response = conn.get_artifacts_api()._request("/artifact/v1/flink-artifacts")
        finally:
            conn.close()

        assert response.status_code == 200
        reauth_mock.assert_called_once_with()
        assert auth.calls == 2

    @pytest.mark.parametrize("policy", ["auto", "raise"])
    def test_retried_control_plane_get_applies_the_reauth_policy_once(
        self, monkeypatch, policy: Literal["auto", "raise"]
    ):
        """`ReauthenticationRequired` is not a transport error, so the GET retry layer must neither
        swallow nor repeat it: `auto` reauthenticates exactly once inside the one attempt, and
        `raise` propagates after a single attempt."""
        conn, auth = _connection_with_flaky_flink_auth(policy)
        install_controlplane_httpx(
            conn,
            httpx.Client(  # noqa: SLF001
                base_url="https://api.example.confluent.cloud",
                transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
            ),
        )
        conn._credentials._surface_auth[ControlPlaneSurface.CONNECT] = auth  # noqa: SLF001
        reauth_mock = Mock()
        monkeypatch.setattr("confluent_sql.credentials.oauth_reauthenticate", reauth_mock)
        try:
            if policy == "raise":
                with pytest.raises(ReauthenticationRequired):
                    conn.get_connector_api()._request("/connect/v1/some/path")
                reauth_mock.assert_not_called()
                assert auth.calls == 1
            else:
                response = conn.get_connector_api()._request("/connect/v1/some/path")
                assert response.status_code == 200
                reauth_mock.assert_called_once_with()
                assert auth.calls == 2
        finally:
            conn.close()


class TestOauthCloudInference:
    """Under auth="oauth", cloud/region are inferred from the database's cluster (#310)."""

    def test_minimal_oauth_connect_infers_endpoint_and_seeds_cluster_id(self, mocker):
        cluster = {
            "id": "lkc-9",
            "spec": {"display_name": "my_cluster", "cloud": "GCP", "region": "europe-west1"},
        }
        cmk = mocker.patch.object(
            Connection,
            "_controlplane_request",
            return_value=httpx.Response(
                200,
                json={"data": [cluster], "metadata": {}},
                request=httpx.Request("GET", "https://api.confluent.cloud/cmk/v2/clusters"),
            ),
        )

        conn = _oauth_connect(cloud_provider="", cloud_region="", database="my_cluster")

        assert conn._transport.flink_endpoint == "https://flink.europe-west1.gcp.confluent.cloud"
        assert conn._resolve_kafka_cluster_id() == "lkc-9"
        cmk.assert_called_once()
        assert cmk.call_args.args[0] is ControlPlaneSurface.CMK

    def test_oauth_without_database_cannot_infer(self):
        with pytest.raises(InterfaceError, match="Cloud provider is required"):
            _oauth_connect(cloud_provider="", cloud_region="")

    @pytest.mark.parametrize(
        "supplied,error",
        [
            ({"cloud_provider": "gcp"}, None),
            ({"cloud_provider": "aws"}, ClusterMismatchError),
        ],
    )
    def test_half_supplied_pair_is_completed_or_checked(self, mocker, supplied, error):
        cluster = {
            "id": "lkc-9",
            "spec": {"display_name": "my_cluster", "cloud": "GCP", "region": "europe-west1"},
        }
        mocker.patch.object(
            Connection,
            "_controlplane_request",
            return_value=httpx.Response(
                200,
                json={"data": [cluster], "metadata": {}},
                request=httpx.Request("GET", "https://api.confluent.cloud/cmk/v2/clusters"),
            ),
        )
        params = {"cloud_provider": "", "cloud_region": "", "database": "my_cluster", **supplied}

        if error is None:
            conn = _oauth_connect(**params)
            assert (
                conn._transport.flink_endpoint == "https://flink.europe-west1.gcp.confluent.cloud"
            )
        else:
            with pytest.raises(error) as caught:
                _oauth_connect(**params)
            assert caught.value.parameters == ["cloud_provider"]

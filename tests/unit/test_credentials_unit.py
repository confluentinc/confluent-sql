"""Unit tests for `ConnectionCredentials`, the collaborator that owns a `Connection`'s
credential mode: which `httpx.Auth` each plane and control-plane surface carries, and what happens
when an oauth session can no longer be refreshed (#290).

`Connection`-level behavior (error precedence in `__init__`, the oauth login callback, ...) is
covered by the `test_connection_*_unit.py` modules; this file drives the collaborator directly.
"""

from __future__ import annotations

import dataclasses
import inspect
from typing import Any
from unittest.mock import Mock, patch

import httpx
import pytest

from confluent_sql import (
    InterfaceError,
    InternalError,
    ProgrammingError,
    ReauthenticationReason,
    ReauthenticationRequired,
)
from confluent_sql.auth import FlinkBearerAuth
from confluent_sql.connection import connect
from confluent_sql.context import BACKGROUND
from confluent_sql.credentials import (
    _API_KEY_SCOPE_LIST,
    AuthMethod,
    ConnectionCredentials,
    ControlPlaneSurface,
    KeyPair,
    KeyScope,
)
from confluent_sql.oauth.config import PROD

GLOBAL_KEY = {"global_api_key": "gk", "global_api_secret": "gs"}
FLINK_KEY = {"flink_api_key": "fk", "flink_api_secret": "fs"}
BYOIDC = {"external_access_token": "tok", "identity_pool_id": "pool-1"}


_KEY_KWARGS = tuple(f"{scope.value}_api_{half}" for scope in KeyScope for half in ("key", "secret"))


def _params(**flat: Any) -> AuthMethod:
    """An `AuthMethod` from `connect()`-style flat keywords: the `<scope>_api_key/_secret` ones
    become `keys`, the rest (`auth` -> `mode`, `reauth`, BYOIDC, ...) pass through."""
    keys = {
        scope: KeyPair(
            flat.pop(f"{scope.value}_api_key", None), flat.pop(f"{scope.value}_api_secret", None)
        )
        for scope in KeyScope
    }
    if "auth" in flat:
        flat["mode"] = flat.pop("auth")
    return AuthMethod(keys=keys, **flat)


def _api_key_auth(**flat: Any) -> ConnectionCredentials:
    """A `ConnectionCredentials` configured from flat keywords, the way `connect()` spells them."""
    auth = ConnectionCredentials()
    auth.configure_api_key_mode(_params(**flat))
    return auth


def _fake_provider() -> Mock:
    return Mock(name="provider", data_plane_auth=Mock(), control_plane_auth=Mock())


def _reauth_required() -> ReauthenticationRequired:
    return ReauthenticationRequired("session dead", ReauthenticationReason.ABSOLUTE_EXPIRY)


class TestUnconfigured:
    def test_reports_no_oauth_login(self) -> None:
        auth = ConnectionCredentials()

        assert not auth.is_oauth
        assert auth.oauth_metrics is None

    def test_credentials_before_configuration_are_a_driver_bug(self) -> None:
        auth = ConnectionCredentials()

        with pytest.raises(InternalError):
            auth.flink_auth  # noqa: B018
        with pytest.raises(InternalError):
            auth.for_surface(ControlPlaneSurface.CMK)


class TestApiKeyMode:
    def test_global_key_authenticates_every_plane_and_surface(self) -> None:
        auth = _api_key_auth(**GLOBAL_KEY)

        assert isinstance(auth.flink_auth, httpx.BasicAuth)
        assert not auth.is_oauth
        for surface in ControlPlaneSurface:
            assert isinstance(auth.for_surface(surface), httpx.BasicAuth)

    def test_flink_only_key_reaches_no_control_plane_surface(self) -> None:
        auth = _api_key_auth(**FLINK_KEY)

        assert isinstance(auth.flink_auth, httpx.BasicAuth)
        with pytest.raises(ProgrammingError, match="global API key"):
            auth.for_surface(ControlPlaneSurface.CMK)
        with pytest.raises(ProgrammingError, match="tableflow_api_key/tableflow_api_secret"):
            auth.for_surface(ControlPlaneSurface.TABLEFLOW)

    def test_dedicated_pair_reaches_only_its_own_surface(self) -> None:
        auth = _api_key_auth(connect_api_key="ck", connect_api_secret="cs", **FLINK_KEY)

        assert isinstance(auth.for_surface(ControlPlaneSurface.CONNECT), httpx.BasicAuth)
        with pytest.raises(ProgrammingError, match="Artifacts require"):
            auth.for_surface(ControlPlaneSurface.ARTIFACTS)

    def test_no_usable_credential_is_rejected_at_configuration(self) -> None:
        with pytest.raises(InterfaceError, match="global_api_key/global_api_secret or flink_api"):
            _api_key_auth()


class TestByoidcMode:
    def test_bearer_token_on_flink_and_fail_closed_control_plane(self) -> None:
        auth = _api_key_auth(**BYOIDC)

        assert isinstance(auth.flink_auth, FlinkBearerAuth)
        assert not auth.is_oauth
        for surface in ControlPlaneSurface:
            with pytest.raises(ProgrammingError, match="BYOIDC"):
                auth.for_surface(surface)

    def test_mutually_exclusive_with_api_keys(self) -> None:
        with pytest.raises(InterfaceError, match="mutually exclusive"):
            _api_key_auth(**BYOIDC, **GLOBAL_KEY)

    def test_pair_must_be_supplied_together(self) -> None:
        with pytest.raises(InterfaceError, match="must be provided together"):
            _api_key_auth(external_access_token="tok")


class TestOAuthMode:
    def test_adopted_provider_supplies_every_credential(self) -> None:
        auth = ConnectionCredentials()
        provider = _fake_provider()

        auth.adopt_oauth_provider(provider)

        assert auth.is_oauth
        assert auth.flink_auth is provider.data_plane_auth
        for surface in ControlPlaneSurface:
            assert auth.for_surface(surface) is provider.control_plane_auth
        assert auth.oauth_metrics is provider.metrics

    def test_adoption_replaces_earlier_credentials(self) -> None:
        auth = _api_key_auth(**GLOBAL_KEY)
        provider = _fake_provider()

        auth.adopt_oauth_provider(provider)

        assert auth.flink_auth is provider.data_plane_auth


class TestSendWithPolicy:
    def test_passes_the_response_through(self) -> None:
        response = Mock(spec=httpx.Response)

        assert ConnectionCredentials().send_with_policy(lambda: response) is response

    def test_raise_policy_propagates_reauthentication_required(self) -> None:
        auth = ConnectionCredentials(reauth="raise")
        do_request = Mock(side_effect=_reauth_required())

        with (
            patch("confluent_sql.credentials.oauth_reauthenticate") as reauthenticate,
            pytest.raises(ReauthenticationRequired),
        ):
            auth.send_with_policy(do_request)

        reauthenticate.assert_not_called()
        do_request.assert_called_once()

    def test_auto_policy_reauthenticates_then_retries_once(self) -> None:
        auth = ConnectionCredentials(reauth="auto")
        response = Mock(spec=httpx.Response)
        do_request = Mock(side_effect=[_reauth_required(), response])

        with patch("confluent_sql.credentials.oauth_reauthenticate") as reauthenticate:
            assert auth.send_with_policy(do_request) is response

        reauthenticate.assert_called_once_with()
        assert do_request.call_count == 2

    def test_auto_policy_raises_for_a_request_that_refuses_interactive_reauth(self) -> None:
        """A request made where blocking on a browser login would be wrong (cursor.close(), say)
        passes a Context refusing it: the failure is raised for the caller to handle."""
        auth = ConnectionCredentials(reauth="auto")
        do_request = Mock(side_effect=_reauth_required())

        with (
            patch("confluent_sql.credentials.oauth_reauthenticate") as reauthenticate,
            pytest.raises(ReauthenticationRequired),
        ):
            auth.send_with_policy(do_request, BACKGROUND.without_interactive_reauth())

        reauthenticate.assert_not_called()
        do_request.assert_called_once()

    def test_auto_policy_does_not_retry_a_second_time(self) -> None:
        auth = ConnectionCredentials(reauth="auto")
        do_request = Mock(side_effect=[_reauth_required(), _reauth_required()])

        with (
            patch("confluent_sql.credentials.oauth_reauthenticate"),
            pytest.raises(ReauthenticationRequired),
        ):
            auth.send_with_policy(do_request)

        assert do_request.call_count == 2


class TestReauthRaises:
    def test_forces_raise_inside_and_restores_the_configured_policy(self) -> None:
        auth = ConnectionCredentials(reauth="auto")

        with auth.reauth_raises():
            assert auth.reauth_policy == "raise"

        assert auth.reauth_policy == "auto"

    def test_restores_the_policy_when_the_body_raises(self) -> None:
        auth = ConnectionCredentials(reauth="auto")

        with pytest.raises(RuntimeError, match="boom"), auth.reauth_raises():
            raise RuntimeError("boom")

        assert auth.reauth_policy == "auto"


DEDICATED_SCOPES = [scope for scope in KeyScope if scope not in (KeyScope.GLOBAL, KeyScope.FLINK)]


def _scope(
    scope: KeyScope, key: str | None = "k", secret: str | None = "s"
) -> dict[str, str | None]:
    """The flat `connect()` keywords for one scope's pair."""
    return {f"{scope.value}_api_key": key, f"{scope.value}_api_secret": secret}


class TestKeyScope:
    def test_param_names_are_spelled_from_the_prefix(self) -> None:
        assert KeyScope.FLINK.param_names == "flink_api_key/flink_api_secret"

    def test_scope_list_matches_the_documented_spelling(self) -> None:
        # Pins the order the mutual-exclusion messages spell out; reordering the enum breaks it.
        assert _API_KEY_SCOPE_LIST == "global/flink/tableflow/connect/cloud"

    def test_every_scope_is_a_connect_kwarg_prefix(self) -> None:
        parameters = inspect.signature(connect).parameters
        for scope in KeyScope:
            assert f"{scope.value}_api_key" in parameters
            assert f"{scope.value}_api_secret" in parameters


class TestKeyPair:
    def test_repr_hides_the_secret(self) -> None:
        assert "hunter2" not in repr(KeyPair("the-key", "hunter2"))

    @pytest.mark.parametrize(
        ("key", "secret", "expected"),
        [("k", "s", ("k", "s")), (None, None, None), ("", "", None)],
    )
    def test_complete_pair_or_nothing(self, key, secret, expected) -> None:
        assert KeyPair(key, secret).complete(KeyScope.CLOUD) == expected

    @pytest.mark.parametrize("scope", list(KeyScope))
    @pytest.mark.parametrize(("key", "secret"), [("k", None), ("k", ""), (None, "s"), ("", "s")])
    def test_half_pair_raises_naming_the_scope(self, scope, key, secret) -> None:
        with pytest.raises(
            InterfaceError,
            match=f"^{scope.value}_api_key and {scope.value}_api_secret must be provided together$",
        ):
            KeyPair(key, secret).complete(scope)


class TestAuthMethodKeys:
    """The key-pair rules, all enforced when the `AuthMethod` is constructed."""

    def test_no_credential_at_all_is_rejected(self) -> None:
        with pytest.raises(InterfaceError, match="global_api_key/global_api_secret or flink_api"):
            AuthMethod()

    def test_empty_strings_count_as_absent(self) -> None:
        with pytest.raises(InterfaceError, match="Either global_api_key"):
            _params(**_scope(KeyScope.GLOBAL, "", ""), **_scope(KeyScope.FLINK, "", ""))
        assert _params(**_scope(KeyScope.GLOBAL, "", ""), **FLINK_KEY).flink_pair() == ("fk", "fs")

    @pytest.mark.parametrize("scope", DEDICATED_SCOPES)
    def test_dedicated_pair_used_when_no_global(self, scope) -> None:
        assert _params(**FLINK_KEY, **_scope(scope)).pair_for(scope) == ("k", "s")
        assert _params(**FLINK_KEY).pair_for(scope) is None

    @pytest.mark.parametrize("scope", DEDICATED_SCOPES)
    def test_complete_global_beats_dedicated_and_ignores_a_half_dedicated_pair(self, scope) -> None:
        params = _params(**GLOBAL_KEY, **_scope(scope, "k", None))  # does not raise

        assert params.pair_for(scope) == ("gk", "gs")

    @pytest.mark.parametrize("scope", DEDICATED_SCOPES)
    def test_half_dedicated_pair_without_global_raises_naming_the_scope(self, scope) -> None:
        with pytest.raises(InterfaceError, match=f"^{scope.value}_api_key and"):
            _params(**FLINK_KEY, **_scope(scope, "k", None))

    @pytest.mark.parametrize(
        ("key", "secret"), [("gk", None), ("gk", ""), (None, "gs"), ("", "gs")]
    )
    def test_half_global_pair_raises_even_with_a_complete_flink_pair(self, key, secret) -> None:
        with pytest.raises(
            InterfaceError, match="^global_api_key and global_api_secret must be provided together$"
        ):
            _params(**_scope(KeyScope.GLOBAL, key, secret), **FLINK_KEY)

    @pytest.mark.parametrize(("key", "secret"), [("fk", None), (None, "fs")])
    def test_half_flink_pair_raises(self, key, secret) -> None:
        with pytest.raises(InterfaceError, match="^flink_api_key and flink_api_secret must be"):
            _params(**_scope(KeyScope.FLINK, key, secret))

    def test_surface_ignores_other_surfaces_dedicated_pairs(self) -> None:
        flat = {**FLINK_KEY, **_scope(KeyScope.TABLEFLOW)}
        assert _params(**flat).pair_for(KeyScope.CLOUD) is None
        assert _params(**GLOBAL_KEY).pair_for(KeyScope.CLOUD) == ("gk", "gs")

    @pytest.mark.parametrize(
        ("flat", "pair"),
        [
            (GLOBAL_KEY, ("gk", "gs")),
            (FLINK_KEY, ("fk", "fs")),
            ({**GLOBAL_KEY, **FLINK_KEY}, ("gk", "gs")),
        ],
    )
    def test_flink_pair_prefers_global(self, flat, pair) -> None:
        assert _params(**flat).flink_pair() == pair


class TestFlinkPairWarning:
    BOTH = {**GLOBAL_KEY, **FLINK_KEY}

    def test_selection_is_pure_and_never_warns(self, caplog) -> None:
        with caplog.at_level("WARNING"):
            params = _params(**self.BOTH)
            assert params.flink_pair() == ("gk", "gs")
            assert params.flink_pair() == ("gk", "gs")
        assert not caplog.records

    @pytest.mark.parametrize(
        ("flat", "shadowed"),
        [
            (BOTH, True),
            (GLOBAL_KEY, False),
            (FLINK_KEY, False),
        ],
    )
    def test_shadowed_only_when_both_pairs_complete(self, flat, shadowed) -> None:
        assert _params(**flat).flink_pair_shadowed() is shadowed

    def test_configuring_warns_exactly_once(self, caplog) -> None:
        with caplog.at_level("WARNING"):
            _api_key_auth(**self.BOTH)
        warnings = [r for r in caplog.records if r.levelname == "WARNING"]
        assert len(warnings) == 1
        assert "ignoring flink_api_key/flink_api_secret" in warnings[0].getMessage()


class TestModeValidation:
    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            ({"reauth": "sometimes"}, "reauth must be 'auto' or 'raise', got 'sometimes'"),
            ({"mode": "saml"}, "auth must be 'api_key' or 'oauth', got 'saml'"),
            ({**FLINK_KEY, "oauth_config": PROD}, "oauth_config may only be supplied when auth="),
            ({**FLINK_KEY, "reauth": "raise"}, "reauth may only be supplied when auth='oauth'"),
        ],
    )
    def test_bad_mode_selection(self, kwargs, message) -> None:
        with pytest.raises(InterfaceError, match=message):
            _params(**kwargs)

    def test_validation_order_reauth_value_before_mode_value(self) -> None:
        with pytest.raises(InterfaceError, match="reauth must be"):
            _params(auth="saml", reauth="sometimes")

    def test_api_key_mode_has_no_oauth_login(self) -> None:
        params = _params(**FLINK_KEY)

        assert not params.is_oauth
        assert params.oauth_login_config is None

    def test_oauth_mode_logs_in_against_prod_by_default(self) -> None:
        params = _params(auth="oauth")

        assert params.is_oauth
        assert params.oauth_login_config is PROD

    def test_oauth_mode_honours_an_explicit_config(self) -> None:
        config = dataclasses.replace(PROD)

        assert _params(auth="oauth", oauth_config=config).oauth_login_config is config

    def test_oauth_reauth_raise_is_accepted(self) -> None:
        assert _params(auth="oauth", reauth="raise").reauth == "raise"

    @pytest.mark.parametrize("scope", list(KeyScope))
    @pytest.mark.parametrize("half", ["key", "secret"])
    def test_oauth_rejects_any_single_api_key_parameter(self, scope, half) -> None:
        flat = {f"{scope.value}_api_{half}": "x"}
        with pytest.raises(
            InterfaceError,
            match=r"auth='oauth' cannot be combined with API key credentials "
            r"\(global/flink/tableflow/connect/cloud\)",
        ):
            _params(auth="oauth", **flat)

    @pytest.mark.parametrize("name", ["external_access_token", "identity_pool_id"])
    def test_oauth_rejects_either_byoidc_parameter(self, name) -> None:
        with pytest.raises(InterfaceError, match="BYOIDC"):
            _params(auth="oauth", **{name: "x"})

    @pytest.mark.parametrize("scope", list(KeyScope))
    def test_byoidc_rejects_any_api_key_parameter(self, scope) -> None:
        with pytest.raises(
            InterfaceError,
            match=r"external_access_token cannot be combined with API key credentials "
            r"\(global/flink/tableflow/connect/cloud\)",
        ):
            _params(**BYOIDC, **_scope(scope, "x", None))

    @pytest.mark.parametrize("name", ["external_access_token", "identity_pool_id"])
    def test_byoidc_halves_must_come_together(self, name) -> None:
        with pytest.raises(
            InterfaceError,
            match="^external_access_token and identity_pool_id must be provided together$",
        ):
            _params(**{name: "x"})

    def test_byoidc_needs_no_api_key(self) -> None:
        params = _params(**BYOIDC)

        assert params.is_byoidc
        assert not params.is_oauth
        assert not _params(**FLINK_KEY).is_byoidc


class TestReaches:
    """`reaches(surface)`: whether connect() can already use a surface, e.g. to list organizations
    (ORGANIZATION) or query CMK for the cluster and its cloud/region."""

    @pytest.mark.parametrize("surface", [ControlPlaneSurface.CMK, ControlPlaneSurface.ORGANIZATION])
    @pytest.mark.parametrize(
        ("flat", "reach"),
        [
            ({"auth": "oauth"}, True),
            (GLOBAL_KEY, True),
            ({**GLOBAL_KEY, **FLINK_KEY}, True),
            ({**FLINK_KEY, **_scope(KeyScope.CLOUD)}, True),
            (FLINK_KEY, False),
            ({**FLINK_KEY, **_scope(KeyScope.TABLEFLOW)}, False),
            (BYOIDC, False),
        ],
    )
    def test_oauth_or_a_global_or_cloud_pair(self, surface, flat, reach) -> None:
        assert _params(**flat).reaches(surface) is reach


class TestAuthMethodValueSemantics:
    def test_repr_never_shows_a_secret_or_the_bearer_token(self) -> None:
        sentinels = ["gsecret-1", "fsecret-2", "tsecret-3", "csecret-4", "asecret-5", "bearer-6"]
        flat: dict[str, Any] = {}
        for scope, sentinel in zip(KeyScope, sentinels[:5], strict=True):
            flat.update(_scope(scope, f"{scope.value}-key", sentinel))

        byoidc = {**BYOIDC, "external_access_token": sentinels[5]}
        text = repr(_params(**flat)) + repr(_params(**byoidc))

        for sentinel in sentinels:
            assert sentinel not in text

    def test_keys_are_immutable_after_construction(self) -> None:
        source = {KeyScope.GLOBAL: KeyPair("gk", "gs")}
        params = AuthMethod(keys=source)

        with pytest.raises(TypeError):
            params.keys[KeyScope.FLINK] = KeyPair("fk", "fs")  # type: ignore[index]
        source[KeyScope.GLOBAL] = KeyPair("other", "other")  # a later change to the caller's dict
        assert params.pair_for(KeyScope.CLOUD) == ("gk", "gs")

    def test_fields_are_frozen(self) -> None:
        with pytest.raises(dataclasses.FrozenInstanceError):
            _params(**GLOBAL_KEY).reauth = "raise"  # type: ignore[misc]


class TestConstructors:
    def test_api_key_accepts_tuples_and_key_pairs(self) -> None:
        params = AuthMethod.api_key(
            {KeyScope.GLOBAL: ("gk", "gs"), KeyScope.TABLEFLOW: KeyPair("tk", "ts")}
        )

        assert params.pair_for(KeyScope.CLOUD) == ("gk", "gs")
        assert params.keys[KeyScope.TABLEFLOW] == KeyPair("tk", "ts")

    def test_api_key_validates(self) -> None:
        with pytest.raises(InterfaceError, match="must be provided"):
            AuthMethod.api_key({})
        with pytest.raises(InterfaceError, match="^global_api_key and global_api_secret"):
            AuthMethod.api_key({KeyScope.GLOBAL: KeyPair("gk", None)})

    def test_byoidc(self) -> None:
        params = AuthMethod.byoidc("tok", "pool-1")

        assert params.is_byoidc
        assert params.identity_pool_id == "pool-1"
        with pytest.raises(InterfaceError, match="must be provided together"):
            AuthMethod.byoidc("tok", "")

    def test_oauth(self) -> None:
        params = AuthMethod.oauth(reauth="raise")

        assert params.is_oauth
        assert params.reauth == "raise"
        assert params.oauth_login_config is PROD


class TestSurfaceCoverage:
    def test_every_surface_gets_a_credential_entry(self) -> None:
        auth = _api_key_auth(**GLOBAL_KEY)

        for surface in ControlPlaneSurface:
            assert auth.for_surface(surface) is not None

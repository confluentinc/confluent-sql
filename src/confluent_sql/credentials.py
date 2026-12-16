"""Credential and authentication wiring for a `Connection` (#290).

A `Connection` authenticates in one of three modes -- API key, BYOIDC bearer token, or interactive
OAuth login -- and the mode decides which `httpx.Auth` the Flink data plane carries, which each
control-plane surface carries (or whether it fails closed), and what to do when an oauth session
can no longer be refreshed. `ConnectionCredentials` resolves that once and answers those
questions, so `Connection` holds one collaborator instead of the half-dozen attributes that used to
encode them.

`AuthMethod` is the pure, network-free intake value: it carries the credential-bearing `connect()`
parameters and validates them all on construction.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from types import MappingProxyType
from typing import Literal

import httpx

from .auth import FlinkBearerAuth
from .exceptions import (
    InterfaceError,
    InternalError,
    ProgrammingError,
    ReauthenticationRequired,
)
from .oauth.config import PROD, CCloudOAuthConfig
from .oauth.holder import ProviderFactory
from .oauth.holder import reauthenticate as oauth_reauthenticate
from .oauth.provider import CCloudOAuth, OAuthMetrics, OAuthProvider

logger = logging.getLogger(__name__)


class KeyScope(Enum):
    """The API key/secret pairs a connection can carry. The value is the `connect()` kwarg prefix
    (`f"{value}_api_key"` / `f"{value}_api_secret"`)."""

    GLOBAL = "global"
    """Reaches every route the driver touches: Flink, Tableflow, Connect, Artifacts, and the
    CMK / organization lookups."""
    FLINK = "flink"
    """Flink data plane only."""
    TABLEFLOW = "tableflow"
    """Tableflow routes only."""
    CONNECT = "connect"
    """Connect (connector) routes only."""
    CLOUD = "cloud"
    """Artifacts routes only."""

    @property
    def param_names(self) -> str:
        """The scope's `connect()` parameter names, e.g. "flink_api_key/flink_api_secret"."""
        return f"{self.value}_api_key/{self.value}_api_secret"


_API_KEY_SCOPE_LIST = "/".join(scope.value for scope in KeyScope)
"""The scope names as spelled in the mutual-exclusion error messages."""


@dataclass(frozen=True)
class KeyPair:
    """One API key and its secret, as supplied (empty strings count as absent)."""

    key: str | None = None
    secret: str | None = field(default=None, repr=False)

    @property
    def any_supplied(self) -> bool:
        """True if either half is non-empty, even a half-supplied pair."""
        return bool(self.key or self.secret)

    def complete(self, scope: KeyScope) -> tuple[str, str] | None:
        """The (key, secret) tuple, or None if neither half is supplied.

        Raises:
            InterfaceError: If only one half is supplied. `scope` names the pair in the message.
        """
        if self.key and self.secret:
            return (self.key, self.secret)
        if self.any_supplied:
            raise InterfaceError(
                f"{scope.value}_api_key and {scope.value}_api_secret must be provided together"
            )
        return None


@dataclass(frozen=True)
class AuthMethod:
    """Everything the caller said about how to authenticate, validated on construction.

    Pure and network-free: every credential rule is checked in `__post_init__`, so an invalid
    combination raises before any network or browser activity, and a constructed `AuthMethod` is
    known-good. Holds no `httpx.Auth` -- `ConnectionCredentials` builds those from it. Empty
    strings count as absent everywhere.

    `connect()` builds one from its flat keywords; direct `Connection()` callers use the `api_key`,
    `byoidc` and `oauth` constructors.
    A new key pair is a new `KeyScope` member, not a new field here.
    """

    mode: Literal["api_key", "oauth"] = "api_key"
    """`"api_key"` covers API-key and BYOIDC authentication; `"oauth"` is the interactive login."""
    keys: Mapping[KeyScope, KeyPair] = field(default_factory=dict)
    """The API key pairs supplied, by scope. Copied into a read-only mapping on construction."""
    external_access_token: str | None = field(default=None, repr=False)
    """BYOIDC bearer token. Supplied together with `identity_pool_id`."""
    identity_pool_id: str | None = None
    oauth_config: CCloudOAuthConfig | None = None
    """Only meaningful under `mode="oauth"`; the environment to log in against (default `PROD`)."""
    oauth_provider_factory: ProviderFactory = CCloudOAuth
    """Internal testing hook for `mode="oauth"`."""
    reauth: Literal["auto", "raise"] = "auto"

    # --- Constructors: one per way of authenticating; all validate like the plain constructor.
    @classmethod
    def api_key(cls, pairs: Mapping[KeyScope, KeyPair | tuple[str, str]]) -> AuthMethod:
        """API-key authentication. `pairs` maps each supplied scope to a `KeyPair` or a plain
        `(key, secret)` tuple, e.g. `AuthMethod.api_key({KeyScope.GLOBAL: (key, secret)})`."""
        return cls(
            keys={
                scope: KeyPair(*pair) if isinstance(pair, tuple) else pair
                for scope, pair in pairs.items()
            }
        )

    @classmethod
    def byoidc(cls, external_access_token: str, identity_pool_id: str) -> AuthMethod:
        """BYOIDC bearer-token authentication (Flink data plane only)."""
        return cls(external_access_token=external_access_token, identity_pool_id=identity_pool_id)

    @classmethod
    def oauth(
        cls,
        *,
        oauth_config: CCloudOAuthConfig | None = None,
        oauth_provider_factory: ProviderFactory = CCloudOAuth,
        reauth: Literal["auto", "raise"] = "auto",
    ) -> AuthMethod:
        """Interactive OAuth login. The arguments are not public API; see `connect()`."""
        return cls(
            mode="oauth",
            oauth_config=oauth_config,
            oauth_provider_factory=oauth_provider_factory,
            reauth=reauth,
        )

    def __post_init__(self) -> None:
        object.__setattr__(self, "keys", MappingProxyType(dict(self.keys)))
        self._validate()

    # --- Validation
    def _validate(self) -> None:
        """Every credential rule, in the order the errors have always been reported.

        Raises:
            InterfaceError: On any malformed or conflicting credential parameters: `reauth` or
                `mode` naming no known value; `oauth_config` or a non-default `reauth` outside
                oauth mode; oauth combined with the BYOIDC pair or any API key; half of the BYOIDC
                pair; BYOIDC combined with any API key; a half-supplied key pair; or neither a
                global nor a Flink pair in API-key mode.
        """
        if self.reauth not in ("auto", "raise"):
            raise InterfaceError(f"reauth must be 'auto' or 'raise', got {self.reauth!r}")
        if self.mode not in ("api_key", "oauth"):
            raise InterfaceError(f"auth must be 'api_key' or 'oauth', got {self.mode!r}")

        if self.mode != "oauth":
            if self.oauth_config is not None:
                raise InterfaceError("oauth_config may only be supplied when auth='oauth'")
            if self.reauth != "auto":
                raise InterfaceError("reauth may only be supplied when auth='oauth'")

        if self.is_oauth:
            # Interactive OAuth supplies its own credentials for every surface.
            if self._byoidc_supplied:
                raise InterfaceError(
                    "auth='oauth' cannot be combined with external_access_token/identity_pool_id; "
                    "interactive OAuth and BYOIDC bearer-token auth are mutually exclusive."
                )
            if self._any_key_supplied:
                raise InterfaceError(
                    "auth='oauth' cannot be combined with API key credentials "
                    f"({_API_KEY_SCOPE_LIST}); interactive OAuth and API-key auth are "
                    "mutually exclusive."
                )
            return

        if bool(self.external_access_token) != bool(self.identity_pool_id):
            raise InterfaceError(
                "external_access_token and identity_pool_id must be provided together"
            )
        if self.is_byoidc:
            if self._any_key_supplied:
                raise InterfaceError(
                    "external_access_token cannot be combined with API key credentials "
                    f"({_API_KEY_SCOPE_LIST}); BYOIDC bearer-token auth and API-key auth "
                    "are mutually exclusive."
                )
            return  # Every key is empty, so the control plane will fail closed.

        # API-key mode: the data plane needs a pair, and every dedicated pair must be well formed
        # (unless a complete global pair makes a stray one harmless). Results are discarded.
        self.flink_pair()
        for surface in ControlPlaneSurface:
            self.pair_for(surface.value.dedicated)

    # --- Mode
    @property
    def is_oauth(self) -> bool:
        return self.mode == "oauth"

    @property
    def is_byoidc(self) -> bool:
        """True for a BYOIDC bearer token (Flink data plane only; the control plane fails
        closed). Validation guarantees the identity pool came with it."""
        return not self.is_oauth and bool(self.external_access_token)

    @property
    def oauth_login_config(self) -> CCloudOAuthConfig | None:
        """The environment to log in against under oauth (`oauth_config` if given, else `PROD`);
        None in every other mode."""
        if not self.is_oauth:
            return None
        return self.oauth_config if self.oauth_config is not None else PROD

    @property
    def has_global_reach(self) -> bool:
        """True under oauth or with a complete global pair: the credential can list organizations
        and query CMK. (A half-supplied global pair never gets here; it raised at construction.)"""
        return self.is_oauth or self.global_pair is not None

    # --- Key pairs
    @property
    def _byoidc_supplied(self) -> bool:
        return bool(self.external_access_token or self.identity_pool_id)

    def _pair(self, scope: KeyScope) -> KeyPair:
        return self.keys.get(scope, KeyPair())

    @property
    def _any_key_supplied(self) -> bool:
        """True if any key or secret is non-empty -- what makes API-key credentials mutually
        exclusive with BYOIDC and oauth."""
        return any(pair.any_supplied for pair in self.keys.values())

    @property
    def global_pair(self) -> tuple[str, str] | None:
        """The complete global (key, secret) pair, or None if either half is missing."""
        pair = self._pair(KeyScope.GLOBAL)
        return (pair.key, pair.secret) if pair.key and pair.secret else None

    def pair_for(self, scope: KeyScope | None) -> tuple[str, str] | None:
        """The (key, secret) a control-plane surface authenticates with.

        A complete global pair covers every surface, so it wins -- and short-circuits validation
        of the dedicated pair, so a usable global pair isn't tripped up by an incidental
        half-supplied dedicated one (e.g. one leaked in from the environment). Otherwise the
        surface's dedicated `scope` pair is used; `scope=None` means the surface takes only the
        global key. Returns None when nothing usable exists, so the error can be deferred to the
        first actual use of the surface rather than raised at connect() time.

        Raises:
            InterfaceError: If no complete global pair is supplied and the dedicated pair is
                half-supplied (key without secret, or vice versa).
        """
        global_pair = self.global_pair
        if global_pair is not None or scope is None:
            return global_pair
        return self._pair(scope).complete(scope)

    def flink_pair_shadowed(self) -> bool:
        """True if a complete global pair makes a complete Flink pair redundant (it is ignored)."""
        flink = self._pair(KeyScope.FLINK)
        return self.global_pair is not None and bool(flink.key and flink.secret)

    def flink_pair(self) -> tuple[str, str]:
        """Pick the (key, secret) pair the Flink data plane authenticates with.

        A 'global' Confluent Cloud API key works against every route this driver touches, whereas
        a Flink-region key only works against Flink, so the global pair wins when both are
        supplied. Pure: the "flink pair ignored" warning is issued by whoever builds the auth
        (see `flink_pair_shadowed`), so validating twice can't warn twice. A half-supplied pair
        (key without secret, or vice versa) is a configuration mistake worth surfacing rather than
        silently treating as absent.

        Raises:
            InterfaceError: If either pair is half-supplied, or if neither pair is fully supplied.
        """
        global_pair = self._pair(KeyScope.GLOBAL).complete(KeyScope.GLOBAL)
        flink_pair = self._pair(KeyScope.FLINK).complete(KeyScope.FLINK)

        if global_pair:
            return global_pair

        if flink_pair:
            return flink_pair

        raise InterfaceError(
            f"Either {KeyScope.GLOBAL.param_names} or {KeyScope.FLINK.param_names} must be provided"
        )


def _flink_auth_for(params: AuthMethod) -> httpx.Auth:
    """Build the Flink data-plane auth for a non-oauth `AuthMethod`: a BYOIDC bearer token, or HTTP
    Basic over `flink_pair()`. Issues the "flink pair ignored" warning, once per call."""
    if params.is_byoidc:
        return FlinkBearerAuth(
            bearer_token=params.external_access_token or "",
            identity_pool_id=params.identity_pool_id or "",
        )
    auth_key, auth_secret = params.flink_pair()
    if params.flink_pair_shadowed():
        logger.warning(
            "Both global and Flink API credentials provided; using the global credentials "
            "and ignoring flink_api_key/flink_api_secret."
        )
    return httpx.BasicAuth(username=auth_key, password=auth_secret)


def _basic_auth(pair: tuple[str, str] | None) -> httpx.BasicAuth | None:
    return httpx.BasicAuth(username=pair[0], password=pair[1]) if pair else None


@dataclass(frozen=True)
class _SurfaceSpec:
    """What distinguishes one control-plane API surface from another: how a missing credential is
    reported, and whether its responses may be DEBUG-logged."""

    subject: str
    """Names the surface in error messages."""
    plural: bool
    """Whether `subject` takes plural verb agreement ("Connectors are", "Tableflow is")."""
    dedicated: KeyScope | None
    """The dedicated key pair that authenticates it when no global key is given; None for routes
    that take only the global key (or an oauth login), never a dedicated one."""
    log_body: bool = True
    """False for responses carrying secrets."""

    @property
    def global_only(self) -> bool:
        return self.dedicated is None

    @property
    def key_params(self) -> str:
        """Parameter names of the pair that authenticates it (global if global-only)."""
        return (self.dedicated or KeyScope.GLOBAL).param_names


class ControlPlaneSurface(Enum):
    """The control-plane API surfaces, which share one host and one `ServiceClient` and differ only
    in the credential each request carries (see `ConnectionCredentials.for_surface`)."""

    TABLEFLOW = _SurfaceSpec("Tableflow", False, KeyScope.TABLEFLOW)
    CONNECT = _SurfaceSpec("Connectors", True, KeyScope.CONNECT)
    ARTIFACTS = _SurfaceSpec("Artifacts", True, KeyScope.CLOUD, log_body=False)
    """Never logs response bodies: the presign response carries a live upload URL."""
    CMK = _SurfaceSpec("Kafka cluster lookups", True, None)
    ORGANIZATION = _SurfaceSpec("Organization lookups", True, None)


class ConnectionCredentials:
    """A `Connection`'s credential mode, resolved once.

    Built early from the `reauth` policy alone (the `ServiceClient`s need its `send_with_policy`
    before any credential exists, and the oauth login callback needs a working one mid-login), then
    given its credentials by exactly one of `configure_api_key_mode` (API key or BYOIDC) or
    `adopt_oauth_provider`. Until then every credential accessor raises `InternalError`.

    Not thread-safe to reconfigure, and doesn't need to be: configuration happens inside
    `Connection.__init__`, before anything else can observe the connection.
    """

    reauth_policy: Literal["auto", "raise"]
    """How to respond when a request raises `ReauthenticationRequired` -- see connect()'s `reauth`
    docstring. Consulted by `send_with_policy` regardless of mode, though it is only ever meaningful
    under auth="oauth", the only mode that can raise that exception."""

    _byoidc: bool
    """True when authenticating with a customer-supplied BYOIDC bearer token (Flink data plane
    only); drives the honest fail-closed messages on the control-plane guards."""
    _oauth_provider: OAuthProvider | None
    """The process-wide shared provider under auth="oauth"; None otherwise. Never closed here --
    other Connections in the process may be using it."""
    _flink_auth: httpx.Auth | None
    """The Flink data-plane authentication: httpx.BasicAuth in API-key mode, FlinkBearerAuth in
    BYOIDC mode, or the shared OAuth provider's data-plane view under auth="oauth". Widened to the
    httpx.Auth base so all three fit the one polymorphic auth= slot. None until configured."""
    _surface_auth: dict[ControlPlaneSurface, httpx.Auth | None]
    """Each control-plane surface's credential: httpx.BasicAuth over a global or dedicated key pair
    in API-key mode, or the one shared control-plane token view under oauth mode (one token reaches
    every surface) -- or None if no usable credential exists for that surface. Empty until
    configured."""

    def __init__(self, reauth: Literal["auto", "raise"] = "auto") -> None:
        self.reauth_policy = reauth
        self._byoidc = False
        self._oauth_provider = None
        self._flink_auth = None
        self._surface_auth = {}

    # --- Mode
    @property
    def is_oauth(self) -> bool:
        """True once an interactive-login OAuth provider has been adopted. Lifts the control-plane
        guards' global-key requirement."""
        return self._oauth_provider is not None

    @property
    def oauth_metrics(self) -> OAuthMetrics | None:
        """The adopted provider's refresh metrics, or None under every other mode."""
        return self._oauth_provider.metrics if self._oauth_provider is not None else None

    # --- Configuration
    def configure_api_key_mode(self, params: AuthMethod) -> None:
        """Resolve the non-oauth modes: BYOIDC if the token pair is given, else API key.

        `params` was fully validated on construction, so this only builds the `httpx.Auth`
        objects. In BYOIDC mode every key is empty, so every surface resolves to None and the
        control plane fails closed -- see `for_surface`'s `_byoidc` branch.

        Raises:
            InternalError: If `params` selects oauth, which is configured by
                `adopt_oauth_provider` instead.
        """
        if params.is_oauth:
            raise InternalError("driver bug: configure_api_key_mode() given oauth AuthMethod")
        self._flink_auth = _flink_auth_for(params)
        self._byoidc = params.is_byoidc
        self._surface_auth = {
            surface: _basic_auth(params.pair_for(surface.value.dedicated))
            for surface in ControlPlaneSurface
        }
        self._oauth_provider = None

    def adopt_oauth_provider(self, provider: OAuthProvider) -> None:
        """Adopt the shared OAuth provider's two `httpx.Auth` views as the credentials: the
        data-plane view for Flink, the control-plane view for every surface."""
        self._oauth_provider = provider
        self._flink_auth = provider.data_plane_auth
        self._byoidc = False
        # One control-plane token reaches Tableflow, Connect, Artifact, and CMK alike -- the
        # capability gain over API-key mode, which needs a separate credential per surface.
        # Safe to share the same httpx.Auth object across every client: it holds no per-client
        # state, only a reference back to the shared, lock-guarded provider.
        self._surface_auth = dict.fromkeys(ControlPlaneSurface, provider.control_plane_auth)

    # --- Credentials
    @property
    def flink_auth(self) -> httpx.Auth:
        """The `httpx.Auth` for the Flink data-plane client."""
        if self._flink_auth is None:
            raise InternalError("driver bug: ConnectionCredentials used before it was configured")
        return self._flink_auth

    def for_surface(self, surface: ControlPlaneSurface) -> httpx.Auth:
        """The credential for one control-plane surface.

        A global key covers every surface; without one each takes only its own dedicated key pair
        (a Tableflow-scoped key isn't valid for artifact routes, and so on). Under oauth mode they
        all share one control-plane token view.

        Raises:
            ProgrammingError: If no usable credential exists for the surface; worded for BYOIDC
                (which the control plane never accepts) or for the missing key pair.
            InternalError: If called before the credentials were configured.
        """
        if self._flink_auth is None:
            raise InternalError("driver bug: ConnectionCredentials used before it was configured")
        auth = self._surface_auth[surface]
        if auth is not None:
            return auth
        spec = surface.value
        accepted = spec.key_params if spec.global_only else f"global or {spec.key_params}"
        if self._byoidc:
            raise ProgrammingError(
                f"{spec.subject} {'are' if spec.plural else 'is'} not reachable with a BYOIDC "
                "bearer token: Confluent's authorization model accepts only API keys on the "
                f"control plane. Use an API-key connection ({accepted}) for {spec.subject}."
            )
        verb = "require" if spec.plural else "requires"
        if spec.global_only:
            raise ProgrammingError(
                f"{spec.subject} {verb} a global API key ({spec.key_params}) or auth='oauth'; "
                "neither was supplied to connect()."
            )
        raise ProgrammingError(
            f"{spec.subject} {verb} a global API key or a {spec.key_params} pair; neither was "
            "supplied to connect()."
        )

    # --- Reauthentication
    def send_with_policy(self, do_request: Callable[[], httpx.Response]) -> httpx.Response:
        """Run one HTTP call, applying `self.reauth_policy` if it raises `ReauthenticationRequired`
        -- the only exception an `auth="oauth"` client's `httpx.Auth` view can raise instead
        of stamping a request, once its session's refresh token can no longer be used.

        `"raise"` lets it propagate untouched. `"auto"` (the default) instead blocks on
        the holder's `reauthenticate()` -- itself single-flighted process-wide, so concurrent
        callers hitting the wall together still cost one browser bounce -- and retries
        `do_request` exactly once; a `reauthenticate()` failure (a denied/timed-out login, a
        failed token exchange) propagates as-is, and is not retried further.

        The sole chokepoint for this: every HTTP call a `Connection` makes, Flink or
        control-plane, funnels through here as every `ServiceClient`'s `send_policy`.
        """
        try:
            return do_request()
        except ReauthenticationRequired:
            if self.reauth_policy == "raise":
                raise
            oauth_reauthenticate()
            return do_request()

    @contextmanager
    def reauth_raises(self) -> Generator[None, None, None]:
        """Force the `"raise"` policy for the duration, then restore the configured one.

        For the oauth login's validation callback, which runs before the holder has published the
        provider: there is no established login to re-authenticate, so under `reauth="auto"`,
        `ReauthenticationRequired` would otherwise be "recovered" into a ProgrammingError about a
        missing login, masking the real authentication failure. Nothing else can observe the
        connection yet, so the temporary swap is safe.
        """
        configured_policy, self.reauth_policy = self.reauth_policy, "raise"
        try:
            yield
        finally:
            self.reauth_policy = configured_policy

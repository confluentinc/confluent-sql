"""The HTTP plumbing of a `Connection`: its two `ServiceClient`s and what they are built from.

`ConnectionTransport` owns the Flink gateway (data plane) and control-plane `ServiceClient`s, the
endpoints they target, the User-Agent they send and the request timeout they apply (#290). It
authenticates through a `ConnectionCredentials` (the data plane's credential, and every client's
send policy) but does not decide *which* credential applies -- that is `credentials.py`.

Both httpx clients are built lazily, on first request, so a connection that never runs a statement
(or never touches the control plane) pays nothing for the one it doesn't use, and so construction
never blocks on the network call organization-id or cloud inference may need. That laziness is also
what lets the Flink endpoint and the data-plane path be settled late in `Connection.__init__`:
`set_flink_endpoint` and the `dataplane_path` callable are only consulted at first build.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any, NamedTuple

import httpx

from .connect_options import Timeouts
from .credentials import ConnectionCredentials
from .exceptions import InterfaceError, InternalError, ProgrammingError
from .service_client import ServiceClient

DEFAULT_CONTROLPLANE_ENDPOINT = "https://api.confluent.cloud"
"""Control-plane host (Tableflow, Connect, Artifacts, RTCE, CMK) -- distinct from the Flink gateway.
Also the host for artifact routes (`/artifact/v1`); `controlplane_endpoint` redirects them."""

_MAX_USER_AGENT_LENGTH = 100


def flink_endpoint_for(cloud_provider: str, cloud_region: str) -> str:
    """The public Flink gateway URL for a cloud provider and region."""
    return f"https://flink.{cloud_region}.{cloud_provider}.confluent.cloud"


class CloudScope(NamedTuple):
    """The cloud and region a scoped control-plane API (artifacts, lightning tables) addresses
    (cloud upper-cased, as those APIs spell it)."""

    cloud: str
    region: str


# Both captured labels are plain DNS labels; hosts are case-insensitive. Always `fullmatch`ed: `$`
# would also accept a trailing newline.
_FLINK_ENDPOINT_CLOUD_RE = re.compile(
    r"https://flink\.([a-z0-9-]+)\.([a-z0-9-]+)\.(?:private\.)?confluent\.cloud",
    re.IGNORECASE,
)


def resolve_cloud_scope(
    cloud_provider: str | None,
    cloud_region: str | None,
    endpoint: str | None,
    *,
    subject: str,
) -> CloudScope:
    """The `CloudScope` for a connection: its `cloud_provider`/`cloud_region` arguments (honored
    even alongside an explicit `endpoint`, e.g. for private-link endpoints), else parsed from a
    standard `https://flink.<region>.<cloud>.confluent.cloud` endpoint. `subject` names the caller
    in the error ("Artifacts", "Lightning tables").

    Raises:
        ProgrammingError: If neither source yields both a cloud and a region.
    """
    cloud, region = cloud_provider, cloud_region
    if not (cloud and region):
        match = _FLINK_ENDPOINT_CLOUD_RE.fullmatch(endpoint or "")
        if match:
            region, cloud = (label.lower() for label in match.groups())
    if not (cloud and region):
        raise ProgrammingError(
            f"{subject} are scoped to a cloud and region, which can't be determined from this "
            "connection's endpoint. Pass cloud_provider and cloud_region to connect() (they're "
            "honored alongside endpoint, e.g. for private-link endpoints), or use a standard "
            "https://flink.<region>.<cloud>.confluent.cloud endpoint."
        )
    return CloudScope(cloud.upper(), region)


CLOUD_INFERENCE_HINT = (
    "; alternatively pass database with a global or cloud API key or auth='oauth' and the missing "
    "cloud settings will be inferred from the database's Kafka cluster"
)
"""Appended to the error for a missing cloud provider or region."""


def resolve_flink_endpoint(
    *,
    endpoint: str | None,
    cloud_provider: str | None,
    cloud_region: str | None,
    can_infer: bool,
) -> str | None:
    """The single source of truth for the endpoint-vs-cloud-info gate (#213): `connect()` does not
    duplicate it, so direct `Connection()` construction and `connect()` report the same errors.

    Precedence: an explicit endpoint (trusted as given; a provider or region beside it only scopes
    artifact and lightning-table calls, #319, so supplying them there is legitimate), then a
    complete provider and region pair (both trusted, no requests), then, if `can_infer`, inference
    from the database's Kafka cluster via CMK (#310), which fills in whichever half is missing and
    checks the half that was supplied. Otherwise the per-field error names the missing half, a more
    specific complaint than one combined message would be.

    Returns:
        The endpoint to use (an explicit one is returned as given, trailing slash and all;
        `ConnectionTransport.set_flink_endpoint` drops it), or None when it must be inferred.

    Raises:
        InterfaceError: If no endpoint can be had and none can be inferred.
    """
    if endpoint:
        return endpoint
    if cloud_provider and cloud_region:
        return flink_endpoint_for(cloud_provider, cloud_region)
    if can_infer:
        return None
    missing = "region" if cloud_provider else "provider"
    raise InterfaceError(
        f"Cloud {missing} is required when endpoint is not provided" + CLOUD_INFERENCE_HINT
    )


def _validate_user_agent(value: object) -> str:
    if not isinstance(value, str):
        raise InterfaceError(f"http_user_agent must be a string, got {type(value).__name__}")
    if not 1 <= len(value) <= _MAX_USER_AGENT_LENGTH:
        raise InterfaceError(
            f"http_user_agent length must be between 1 and {_MAX_USER_AGENT_LENGTH} characters, "
            f"got {len(value)}"
        )
    return value


class ConnectionTransport:
    """The two `ServiceClient`s of one connection, plus their shared endpoint, User-Agent and
    timeout configuration.

    The Flink endpoint is two-phase, like `ConnectionCredentials`' mode: it is empty until
    `set_flink_endpoint` supplies it (immediately when the caller gave an endpoint or a cloud and
    region, or at the end of `Connection.__init__` when it is inferred from the database's Kafka
    cluster, #310), and may be replaced until the data-plane client is first built.
    """

    def __init__(
        self,
        *,
        credentials: ConnectionCredentials,
        timeouts: Timeouts,
        user_agent: str,
        controlplane_endpoint: str | None,
        dataplane_path: Callable[[], str],
    ) -> None:
        """
        Args:
            credentials: Supplies the data plane's `httpx.Auth` (read at first build, by which time
                it must be configured) and the send policy (reauth) of both `ServiceClient`s.
            timeouts: The timeouts of the connection; `httpx_request_timeout_secs` is each httpx
                client's timeout.
            user_agent: The initial User-Agent; validated like later assignments.
            controlplane_endpoint: Control-plane base URL, or None / empty for the public default.
            dataplane_path: Returns the data-plane path under the Flink endpoint
                (`/sql/v1/organizations/<org>/environments/<env>`). Called at first build, not
                construction, because the organization id may be settled after the transport is
                made.

        Raises:
            InterfaceError: If `user_agent` is not a string of 1-100 characters.
        """
        self._credentials = credentials
        self.timeouts = timeouts
        self._user_agent = _validate_user_agent(user_agent)
        self._controlplane_endpoint = (
            controlplane_endpoint or DEFAULT_CONTROLPLANE_ENDPOINT
        ).rstrip("/")
        self._dataplane_path = dataplane_path
        self._flink_endpoint = ""
        self._dataplane_built = False
        self.dataplane = ServiceClient(
            self._build_dataplane_client, send_policy=credentials.send_with_policy
        )
        self.controlplane = ServiceClient(
            self._build_controlplane_client, send_policy=credentials.send_with_policy
        )

    @property
    def _service_clients(self) -> tuple[ServiceClient, ...]:
        return (self.dataplane, self.controlplane)

    # --- Sending
    def dataplane_request(self, *args: Any, **kwargs: Any) -> httpx.Response:
        """Send a request to the Flink gateway. This, not `dataplane`, is what callers use: it
        carries the retry-from-method policy and error translation of `ServiceClient.request`
        without exposing the client; the arguments are `ServiceClient.request`'s, and it satisfies
        `Requester`.

        A method, not a property returning the client's bound `request`, so it is safe to hold on
        to (the statements API does): each call looks up the live client's `request`, where a
        captured bound method would keep calling whatever `request` was current at capture."""
        return self.dataplane.request(*args, **kwargs)

    def controlplane_request(self, *args: Any, **kwargs: Any) -> httpx.Response:
        """Send a request to the control plane. The client carries no credential of its own, so
        pass the calling surface's as `auth=`; `Connection._controlplane_request` does that, along
        with the closed check and the surface's logging rule. Like `dataplane_request`, a method
        that finds the live client's `request` on every call."""
        return self.controlplane.request(*args, **kwargs)

    # --- Endpoint
    @property
    def controlplane_endpoint(self) -> str:
        """The control-plane base URL, without a trailing slash."""
        return self._controlplane_endpoint

    @property
    def flink_endpoint(self) -> str:
        """The Flink gateway base URL, without a trailing slash; empty until settled."""
        return self._flink_endpoint

    def set_flink_endpoint(self, endpoint: str) -> None:
        """Settle (or replace) the Flink gateway base URL; a trailing slash is dropped.

        Raises:
            InternalError: If the data-plane client has already been built against the old value.
        """
        if self._dataplane_built:
            raise InternalError(
                "driver bug: Flink endpoint changed after the data-plane client was already built"
            )
        self._flink_endpoint = endpoint.rstrip("/")

    # --- User-Agent
    @property
    def user_agent(self) -> str:
        """The User-Agent sent with every request."""
        return self._user_agent

    @user_agent.setter
    def user_agent(self, value: str) -> None:
        """Replace the User-Agent, on clients already built and on ones yet to be.

        Raises:
            InterfaceError: If `value` is not a string of 1-100 characters (the old one stays).
        """
        self._user_agent = _validate_user_agent(value)
        for service_client in self._service_clients:
            service_client.set_user_agent(value)

    # --- Lifecycle
    def close(self) -> None:
        """Close every httpx client that was ever built. Safe to call more than once."""
        for service_client in self._service_clients:
            service_client.close()

    # --- Client factories, run by each ServiceClient on first use
    def _build_controlplane_client(self) -> httpx.Client:
        """Build the control-plane httpx client.

        Carries no auth of its own: every surface targets the same host but authenticates with its
        own credential, so each request supplies it (see `Connection._controlplane_request`).
        """
        return httpx.Client(
            base_url=self._controlplane_endpoint,
            headers={"Content-Type": "application/json", "User-Agent": self._user_agent},
            timeout=self.timeouts.httpx_request_timeout_secs,
        )

    def _build_dataplane_client(self) -> httpx.Client:
        """Build the Flink gateway httpx client.

        Raises:
            InternalError: If the Flink endpoint was never settled.
        """
        if not self._flink_endpoint:
            raise InternalError("driver bug: Flink endpoint was never settled before first use")
        client = httpx.Client(
            auth=self._credentials.flink_auth,
            base_url=self._flink_endpoint + self._dataplane_path(),
            headers={"Content-Type": "application/json", "User-Agent": self._user_agent},
            timeout=self.timeouts.httpx_request_timeout_secs,
        )
        self._dataplane_built = True
        return client

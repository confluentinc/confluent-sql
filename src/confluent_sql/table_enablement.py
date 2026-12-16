"""
Shared lifecycle choreography for control-plane features that are enabled on a Flink table (that
is, on the Kafka topic backing it): Tableflow (`tableflow.py`) and lightning tables / RTCE
(`rtce.py`). The server models each as a "topic" resource of its own; here that resource is the
table's *enablement* of the feature, and nothing in this module creates or deletes a Kafka topic.

Both are asynchronous create / read / patch / delete resources addressed the same way (a table
name in the path, `environment` + `spec.kafka_cluster` as the routing query), settling in the same
shape (a ready phase to wait for, FAILED to raise on, a 404 that confirms removal). A subclass
supplies what differs -- the path, a label for messages, the ready and failed phases, the not-found
and already-exists exceptions, how to parse a response -- plus its own public `enable` / `update` /
`disable` signatures, which assemble a payload and hand it to the `_post_enablement` /
`_patch_enablement` / `_delete_enablement` steps here. Waiting is `poll_until` throughout,
forwarding the wait's `Context` to each request.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections.abc import Callable, Sequence
from enum import StrEnum
from typing import ClassVar, Generic, Protocol, TypeVar
from urllib.parse import quote

from .context import Context
from .exceptions import OperationalError, TableEnablementError
from .polling import poll_until
from .service_client import Requester, StatusExceptions
from .types import StrAnyDict

logger = logging.getLogger(__name__)

KAFKA_CLUSTER_PARAM = "spec.kafka_cluster"
"""The query parameter naming the cluster, on the per-table GET/DELETE routes."""


class _Enablement(Protocol):
    @property
    def phase(self) -> StrEnum: ...


EnablementT = TypeVar("EnablementT", bound=_Enablement)


class TableEnablementApi(ABC, Generic[EnablementT]):
    """Base for `TableflowApi` and `RtceApi`. `request` sends to the resource's routes,
    authenticated for them; `resolve_kafka_cluster_id` returns the `lkc-…` id of the Kafka cluster
    backing the connection's database, called per use."""

    RESOURCE_PATH: ClassVar[str]
    """Control-plane base path of the resource."""
    LABEL: ClassVar[str]
    """Names the resource in messages: "<LABEL> is not enabled for table 'x'"."""
    READY_PHASE: ClassVar[StrEnum]
    """The phase a wait settles on."""
    FAILED_PHASE: ClassVar[StrEnum]
    """The phase a wait raises on."""
    NOT_FOUND_ERROR: ClassVar[type[TableEnablementError]]
    ALREADY_EXISTS_ERROR: ClassVar[type[TableEnablementError]]

    def __init__(
        self,
        request: Requester,
        *,
        environment_id: str,
        resolve_kafka_cluster_id: Callable[[], str],
    ) -> None:
        self._request = request
        self._environment_id = environment_id
        self._resolve_kafka_cluster_id = resolve_kafka_cluster_id

    # --- What a subclass supplies
    @abstractmethod
    def _parse_enablement(self, data: StrAnyDict) -> EnablementT:
        """Parse a response body into the feature's resource type (`TableflowTopic`,
        `RtceTopic`)."""

    @staticmethod
    @abstractmethod
    def _status_detail(enablement: EnablementT) -> str:
        """The server's explanation of the enablement's current phase (why it is FAILED, DEGRADED,
        ...), for error messages; empty when the server gives none."""

    # --- Steps
    def _enablement_params(self) -> dict[str, str]:
        """The environment + cluster query params the per-table GET/DELETE routes require."""
        return {
            "environment": self._environment_id,
            KAFKA_CLUSTER_PARAM: self._resolve_kafka_cluster_id(),
        }

    def _path(self, table_name: str) -> str:
        """The item path, with `table_name` percent-encoded so a reserved character (`#`, `?`,
        `/`) can't turn part of it into a fragment, query or another path segment."""
        return f"{self.RESOURCE_PATH}/{quote(table_name, safe='')}"

    def _not_found(self, table_name: str) -> StatusExceptions:
        """The 404 -> `NOT_FOUND_ERROR` mapping shared by the calls that address an existing
        enablement."""
        return {
            404: lambda _response: self.NOT_FOUND_ERROR(
                f"{self.LABEL} is not enabled for table '{table_name}'", table_name=table_name
            )
        }

    def _get_enablement(self, table_name: str, ctx: Context) -> EnablementT:
        """`GET {RESOURCE_PATH}/{table_name}`, bounded by `ctx`: the `Context` of the wait it is
        part of, or `BACKGROUND`."""
        response = self._request(
            self._path(table_name),
            params=self._enablement_params(),
            status_exceptions=self._not_found(table_name),
            error_prefix=f"Error reading {self.LABEL}",
            ctx=ctx,
        )
        return self._parse_enablement(response.json())

    def _post_enablement(
        self, table_name: str, payload: StrAnyDict, *, wait: bool, timeout: float
    ) -> EnablementT:
        """`POST {RESOURCE_PATH}`; 409 raises `ALREADY_EXISTS_ERROR`."""
        logger.info(f"Enabling {self.LABEL} for table '{table_name}'")
        response = self._request(
            self.RESOURCE_PATH,
            method="POST",
            json=payload,
            status_exceptions={
                409: lambda _response: self.ALREADY_EXISTS_ERROR(
                    f"{self.LABEL} is already enabled for table '{table_name}'",
                    table_name=table_name,
                )
            },
            error_prefix=f"Error enabling {self.LABEL}",
        )
        return self._settle(table_name, self._parse_enablement(response.json()), wait, timeout)

    def _patch_enablement(
        self,
        table_name: str,
        payload: StrAnyDict,
        *,
        wait: bool,
        timeout: float,
        settled_phases: Sequence[StrEnum] | None = None,
    ) -> EnablementT:
        """`PATCH {RESOURCE_PATH}/{table_name}`; 404 raises `NOT_FOUND_ERROR`. `settled_phases`
        widens what the wait accepts beyond `READY_PHASE` (see `_wait_for_ready`)."""
        logger.info(f"Updating {self.LABEL} for table '{table_name}'")
        response = self._request(
            self._path(table_name),
            method="PATCH",
            json=payload,
            status_exceptions=self._not_found(table_name),
            error_prefix=f"Error updating {self.LABEL}",
        )
        return self._settle(
            table_name, self._parse_enablement(response.json()), wait, timeout, settled_phases
        )

    def _delete_enablement(
        self, table_name: str, *, wait_for_removal: bool, timeout: float
    ) -> None:
        """`DELETE {RESOURCE_PATH}/{table_name}`; 404 raises `NOT_FOUND_ERROR`. Deletion is
        asynchronous: with `wait_for_removal`, poll `get` until it 404s."""
        logger.info(f"Disabling {self.LABEL} for table '{table_name}'")
        self._request(
            self._path(table_name),
            method="DELETE",
            params=self._enablement_params(),
            status_exceptions=self._not_found(table_name),
            error_prefix=f"Error disabling {self.LABEL}",
        )
        if wait_for_removal:
            self._wait_for_removal(table_name, timeout)

    # --- Waiting
    def _settle(
        self,
        table_name: str,
        enablement: EnablementT,
        wait: bool,
        timeout: float,
        settled_phases: Sequence[StrEnum] | None = None,
    ) -> EnablementT:
        if not wait:
            return enablement
        return self._wait_for_ready(table_name, enablement, timeout, settled_phases)

    def _wait_for_ready(
        self,
        table_name: str,
        enablement: EnablementT,
        timeout: float,
        settled_phases: Sequence[StrEnum] | None = None,
    ) -> EnablementT:
        """Poll until the enablement reaches a settled phase, refreshing via `_get_enablement`.

        `settled_phases` defaults to just `READY_PHASE`; a caller for which another phase also
        means "done" (an RTCE description update on a DEGRADED topic) widens it.

        Raises:
            OperationalError: If the enablement reaches `FAILED_PHASE` (with the server's
                explanation), or if no settled phase is reached within timeout (naming the last
                phase seen, and the server's explanation of it, if any).
        """
        settled = tuple(settled_phases or (self.READY_PHASE,))

        def raise_if_failed(candidate: EnablementT) -> None:
            if candidate.phase is self.FAILED_PHASE:
                raise OperationalError(
                    f"{self.LABEL} for '{table_name}' transitioned to {self.FAILED_PHASE}"
                    f"{self._detail_suffix(candidate)}"
                )

        raise_if_failed(enablement)
        if enablement.phase in settled:
            return enablement

        def poll(ctx: Context) -> EnablementT | None:
            nonlocal enablement
            enablement = self._get_enablement(table_name, ctx)
            raise_if_failed(enablement)
            return enablement if enablement.phase in settled else None

        def timed_out() -> OperationalError:
            targets = " or ".join(str(phase) for phase in settled)
            return OperationalError(
                f"{self.LABEL} for '{table_name}' did not reach {targets} within {timeout} "
                f"seconds; last seen {enablement.phase}{self._detail_suffix(enablement)}"
            )

        return poll_until(poll, timeout=timeout, immediate=False, on_timeout=timed_out)

    def _detail_suffix(self, enablement: EnablementT) -> str:
        """`": <server's explanation>"`, or nothing when there is none, so a message never ends
        in a dangling colon."""
        detail = self._status_detail(enablement).strip()
        return f": {detail}" if detail else ""

    def _wait_for_removal(self, table_name: str, timeout: float) -> None:
        """Poll `_get_enablement` until it 404s, confirming the enablement is gone.

        Raises:
            OperationalError: If the enablement is not removed within timeout.
        """

        def is_removed(ctx: Context) -> bool | None:
            try:
                self._get_enablement(table_name, ctx)
            except self.NOT_FOUND_ERROR:
                return True
            return None

        poll_until(
            is_removed,
            timeout=timeout,
            on_timeout=lambda: OperationalError(
                f"{self.LABEL} for '{table_name}' was not removed within {timeout} seconds"
            ),
        )

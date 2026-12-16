"""
Shared lifecycle choreography for control-plane resources that attach to a Flink table's Kafka
topic: Tableflow topics (`tableflow.py`) and lightning table / RTCE topics (`rtce.py`).

Both are asynchronous create / read / patch / delete resources addressed the same way (a table
name in the path, `environment` + `spec.kafka_cluster` as the routing query), settling in the same
shape (a ready phase to wait for, FAILED to raise on, a 404 that confirms removal). A subclass
supplies what differs -- the path, a label for messages, the ready and failed phases, the not-found
and already-exists exceptions, how to parse a response -- plus its own public `enable` / `update` /
`disable` signatures, which assemble a payload and hand it to the `_create_topic` /
`_update_topic` / `_delete_topic` steps here. Waiting is `poll_until` throughout, forwarding the
wait's `Context` to each request.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections.abc import Callable
from enum import StrEnum
from typing import ClassVar, Generic, Protocol, TypeVar

from .context import Context
from .exceptions import OperationalError, TableTopicError
from .polling import poll_until
from .service_client import Requester, StatusExceptions
from .types import StrAnyDict

logger = logging.getLogger(__name__)

KAFKA_CLUSTER_PARAM = "spec.kafka_cluster"
"""The query parameter naming the cluster, on the per-topic GET/DELETE routes."""


class _Topic(Protocol):
    @property
    def phase(self) -> StrEnum: ...


TopicT = TypeVar("TopicT", bound=_Topic)


class TopicLifecycleApi(ABC, Generic[TopicT]):
    """Base for `TableflowApi` and `RtceApi`. `request` sends to the resource's routes,
    authenticated for them; `resolve_kafka_cluster_id` returns the `lkc-…` id of the Kafka cluster
    backing the connection's database, called per use."""

    TOPICS_PATH: ClassVar[str]
    """Control-plane base path of the resource."""
    LABEL: ClassVar[str]
    """Names the resource in messages: "<LABEL> is not enabled for table 'x'"."""
    READY_PHASE: ClassVar[StrEnum]
    """The phase a wait settles on."""
    FAILED_PHASE: ClassVar[StrEnum]
    """The phase a wait raises on."""
    NOT_FOUND_ERROR: ClassVar[type[TableTopicError]]
    ALREADY_EXISTS_ERROR: ClassVar[type[TableTopicError]]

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
    def _parse_topic(self, data: StrAnyDict) -> TopicT:
        """Parse a response body into the resource's topic type."""

    @staticmethod
    @abstractmethod
    def _name_of(topic: TopicT) -> str:
        """The table / topic name of a parsed topic."""

    @staticmethod
    @abstractmethod
    def _failure_detail(topic: TopicT) -> str:
        """The server's explanation for a topic in the FAILED phase, for the error message."""

    # --- Steps
    def _topic_params(self) -> dict[str, str]:
        """The environment + cluster query params the per-topic GET/DELETE routes require."""
        return {
            "environment": self._environment_id,
            KAFKA_CLUSTER_PARAM: self._resolve_kafka_cluster_id(),
        }

    def _not_found(self, table_name: str) -> StatusExceptions:
        """The 404 -> `NOT_FOUND_ERROR` mapping shared by the calls that address an existing
        topic."""
        return {
            404: lambda _response: self.NOT_FOUND_ERROR(
                f"{self.LABEL} is not enabled for table '{table_name}'", table_name=table_name
            )
        }

    def _get_topic(self, table_name: str, ctx: Context) -> TopicT:
        """`GET {TOPICS_PATH}/{table_name}`, bounded by `ctx`: the `Context` of the wait it is
        part of, or `BACKGROUND`."""
        response = self._request(
            f"{self.TOPICS_PATH}/{table_name}",
            params=self._topic_params(),
            status_exceptions=self._not_found(table_name),
            error_prefix=f"Error reading {self.LABEL}",
            ctx=ctx,
        )
        return self._parse_topic(response.json())

    def _create_topic(
        self, table_name: str, payload: StrAnyDict, *, wait: bool, timeout: float
    ) -> TopicT:
        """`POST {TOPICS_PATH}`; 409 raises `ALREADY_EXISTS_ERROR`."""
        logger.info(f"Enabling {self.LABEL} for table '{table_name}'")
        response = self._request(
            self.TOPICS_PATH,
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
        return self._settle(self._parse_topic(response.json()), wait, timeout)

    def _update_topic(
        self, table_name: str, payload: StrAnyDict, *, wait: bool, timeout: float
    ) -> TopicT:
        """`PATCH {TOPICS_PATH}/{table_name}`; 404 raises `NOT_FOUND_ERROR`."""
        logger.info(f"Updating {self.LABEL} for table '{table_name}'")
        response = self._request(
            f"{self.TOPICS_PATH}/{table_name}",
            method="PATCH",
            json=payload,
            status_exceptions=self._not_found(table_name),
            error_prefix=f"Error updating {self.LABEL}",
        )
        return self._settle(self._parse_topic(response.json()), wait, timeout)

    def _delete_topic(self, table_name: str, *, wait_for_removal: bool, timeout: float) -> None:
        """`DELETE {TOPICS_PATH}/{table_name}`; 404 raises `NOT_FOUND_ERROR`. Deletion is
        asynchronous: with `wait_for_removal`, poll `get` until it 404s."""
        logger.info(f"Disabling {self.LABEL} for table '{table_name}'")
        self._request(
            f"{self.TOPICS_PATH}/{table_name}",
            method="DELETE",
            params=self._topic_params(),
            status_exceptions=self._not_found(table_name),
            error_prefix=f"Error disabling {self.LABEL}",
        )
        if wait_for_removal:
            self._wait_for_removal(table_name, timeout)

    # --- Waiting
    def _settle(self, topic: TopicT, wait: bool, timeout: float) -> TopicT:
        return self._wait_for_ready(topic, timeout) if wait else topic

    def _wait_for_ready(self, topic: TopicT, timeout: float) -> TopicT:
        """Poll until the topic reaches `READY_PHASE`, refreshing via `_get_topic`.

        Raises:
            OperationalError: If the topic reaches `FAILED_PHASE` (with the server's explanation),
                or if `READY_PHASE` is not reached within timeout.
        """

        def raise_if_failed(candidate: TopicT) -> None:
            if candidate.phase is self.FAILED_PHASE:
                raise OperationalError(
                    f"{self.LABEL} for '{self._name_of(candidate)}' transitioned to "
                    f"{self.FAILED_PHASE}: {self._failure_detail(candidate)}".strip()
                )

        raise_if_failed(topic)
        if topic.phase is self.READY_PHASE:
            return topic

        def poll(ctx: Context) -> TopicT | None:
            nonlocal topic
            topic = self._get_topic(self._name_of(topic), ctx)
            raise_if_failed(topic)
            return topic if topic.phase is self.READY_PHASE else None

        return poll_until(
            poll,
            timeout=timeout,
            immediate=False,
            on_timeout=lambda: OperationalError(
                f"{self.LABEL} for '{self._name_of(topic)}' did not reach {self.READY_PHASE} "
                f"within {timeout} seconds"
            ),
        )

    def _wait_for_removal(self, table_name: str, timeout: float) -> None:
        """Poll `_get_topic` until it 404s, confirming the topic is gone.

        Raises:
            OperationalError: If the topic is not removed within timeout.
        """

        def is_removed(ctx: Context) -> bool | None:
            try:
                self._get_topic(table_name, ctx)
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

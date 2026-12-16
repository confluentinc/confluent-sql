"""
Lightning table (RTCE, "real-time context engine") enablement for the Confluent SQL driver.

These model the RTCE Topic API (`/rtce/v1/rtce-topics`), which makes the Kafka topic backing a
Flink table available for low-latency lookups. Only enablement is covered here -- enable, read
status, update the description, disable -- not querying a lightning table. Simpler than Tableflow:
there is no storage configuration, but a `description` is required.

`RtceApi` (from `Connection.get_rtce_api()`) holds the HTTP + poll choreography, peer to
`TableflowApi`. `Connection` hands it a `Requester` for the RTCE surface, so `connection` imports
`rtce` and never the reverse. The response models mirror `TableflowTopic`: parsed spec/status, raw
retained, a `.phase` convenience.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable
from dataclasses import dataclass, field

from .artifacts import resolve_artifact_scope
from .context import BACKGROUND, Context
from .exceptions import (
    InterfaceError,
    OperationalError,
    RtceTopicAlreadyExistsError,
    RtceTopicNotFoundError,
)
from .polling import poll_until
from .service_client import Requester, StatusExceptions
from .types import StrAnyDict
from .utils import ExtensibleEnum

logger = logging.getLogger(__name__)

MAX_DESCRIPTION_LENGTH = 2048
"""The API accepts a description of 1 to this many characters."""

_TOPIC_NAME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9_]*$")
"""`spec.topic_name` as the API validates it; narrower than a general Kafka topic name."""


class Fields:
    """Wire field names for the RTCE Topic API (bare string keys, as in `tableflow.Fields`)."""

    CLOUD = "cloud"
    REGION = "region"
    TOPIC_NAME = "topic_name"
    DESCRIPTION = "description"
    ENVIRONMENT = "environment"
    KAFKA_CLUSTER = "kafka_cluster"
    ID = "id"


class RtcePhase(ExtensibleEnum):
    """Lifecycle phase of an RTCE topic.

    The API marks this an extensible enum, so an unrecognized value parses to `UNKNOWN`.
    `PROVISIONING` is deprecated (newer topics report `PENDING`) but still parsed.
    """

    PENDING = "PENDING"
    PROVISIONING = "PROVISIONING"
    ACTIVE = "ACTIVE"
    DEGRADED = "DEGRADED"
    DELETING = "DELETING"
    FAILED = "FAILED"
    UNAVAILABLE = "UNAVAILABLE"
    UNKNOWN = "UNKNOWN"


@dataclass
class RtceTopicStatus:
    """Parsed server-only status; the raw dict is retained.

    `error_message` / `resolution` are set for FAILED, and for DEGRADED (still queryable, but data
    updates may be delayed).
    """

    phase: RtcePhase
    message: str | None
    error_code: str | None
    error_message: str | None
    resolution: str | None
    raw: StrAnyDict = field(repr=False)

    @classmethod
    def from_response(cls, data: StrAnyDict) -> RtceTopicStatus:
        return cls(
            phase=RtcePhase(data.get("phase", "")),
            message=data.get("message") or None,
            error_code=data.get("error_code") or None,
            error_message=data.get("error_message") or None,
            resolution=data.get("resolution") or None,
            raw=data,
        )


@dataclass
class RtceTopicSpec:
    """Parsed topic spec; the raw dict is retained for anything not modeled here."""

    topic_name: str
    description: str | None
    cloud: str | None
    region: str | None
    environment_id: str | None
    kafka_cluster_id: str | None
    raw: StrAnyDict = field(repr=False)

    @classmethod
    def from_response(cls, data: StrAnyDict) -> RtceTopicSpec:
        return cls(
            topic_name=data[Fields.TOPIC_NAME],
            description=data.get(Fields.DESCRIPTION),
            cloud=data.get(Fields.CLOUD),
            region=data.get(Fields.REGION),
            environment_id=(data.get(Fields.ENVIRONMENT) or {}).get(Fields.ID),
            kafka_cluster_id=(data.get(Fields.KAFKA_CLUSTER) or {}).get(Fields.ID),
            raw=data,
        )


@dataclass
class RtceTopic:
    """An RTCE topic as returned by the create/read/update endpoints. Holds no connection
    back-reference -- refresh via `RtceApi.get`."""

    spec: RtceTopicSpec
    status: RtceTopicStatus
    metadata: StrAnyDict = field(repr=False)

    @property
    def phase(self) -> RtcePhase:
        """The topic's lifecycle phase (convenience for `status.phase`)."""
        return self.status.phase

    @classmethod
    def from_response(cls, response: StrAnyDict) -> RtceTopic:
        """Build an RtceTopic from a `rtce.v1.RtceTopic` JSON response."""
        try:
            spec = RtceTopicSpec.from_response(response["spec"])
            status = RtceTopicStatus.from_response(response["status"])
            metadata = response.get("metadata", {})
        except KeyError as e:
            raise OperationalError(f"Error parsing RTCE topic response, missing {e}.") from e
        return cls(spec=spec, status=status, metadata=metadata)


def build_create_payload(
    *,
    topic_name: str,
    description: str,
    cloud: str,
    region: str,
    environment_id: str,
    kafka_cluster_id: str,
) -> StrAnyDict:
    """Assemble the `POST /rtce/v1/rtce-topics` request body. `topic_name` is the Flink table,
    which is the backing Kafka topic name."""
    return {
        "spec": {
            Fields.CLOUD: cloud,
            Fields.REGION: region,
            Fields.TOPIC_NAME: topic_name,
            Fields.DESCRIPTION: description,
            Fields.ENVIRONMENT: {Fields.ID: environment_id},
            Fields.KAFKA_CLUSTER: {Fields.ID: kafka_cluster_id},
        }
    }


def build_update_payload(
    *, description: str, environment_id: str, kafka_cluster_id: str
) -> StrAnyDict:
    """Assemble the `PATCH /rtce/v1/rtce-topics/{topic_name}` request body.

    Only `description` is mutable (`cloud`, `region` and `topic_name` are immutable).
    `environment` is required by the API spec; `kafka_cluster` is sent as well, since a topic name
    alone isn't unique -- it is the same routing key the GET/DELETE routes take.
    """
    return {
        "spec": {
            Fields.DESCRIPTION: description,
            Fields.ENVIRONMENT: {Fields.ID: environment_id},
            Fields.KAFKA_CLUSTER: {Fields.ID: kafka_cluster_id},
        }
    }


def _validate_table_name(table_name: str) -> None:
    if not isinstance(table_name, str) or not _TOPIC_NAME_RE.match(table_name):
        raise InterfaceError(
            f"Invalid table name {table_name!r} for a lightning table: it must start with a "
            "letter and contain only letters, digits and underscores."
        )


def _validate_description(description: str) -> None:
    if not isinstance(description, str) or not 1 <= len(description) <= MAX_DESCRIPTION_LENGTH:
        raise InterfaceError(
            f"A lightning table description must be 1 to {MAX_DESCRIPTION_LENGTH} characters."
        )


class RtceApi:
    """Lifecycle choreography for lightning tables against the RTCE Topic API.

    Obtained from `Connection.get_rtce_api()`. Covers enable / get / update / disable. Blocks by
    default per the repo's `wait_for_<settled-state>` convention, polling via `poll_until`.

    `request` sends to the RTCE routes, authenticated for RTCE; `resolve_kafka_cluster_id` returns
    the `lkc-…` id of the Kafka cluster backing the connection's database, called per use. The
    cloud and region are resolved (as for artifacts) on each `enable`, so a connection whose scope
    can't be determined still gets its API and fails only when enabling needs it.
    """

    _TOPICS_PATH = "/rtce/v1/rtce-topics"

    def __init__(
        self,
        request: Requester,
        *,
        environment_id: str,
        resolve_kafka_cluster_id: Callable[[], str],
        cloud_provider: str | None,
        cloud_region: str | None,
        endpoint: str | None,
    ) -> None:
        self._request = request
        self._environment_id = environment_id
        self._resolve_kafka_cluster_id = resolve_kafka_cluster_id
        self._cloud_provider = cloud_provider
        self._cloud_region = cloud_region
        self._endpoint = endpoint

    def enable(
        self,
        table_name: str,
        *,
        description: str,
        wait_for_active: bool = True,
        timeout: float = 300,
    ) -> RtceTopic:
        """Enable lightning table (RTCE) support on the Kafka topic backing a Flink table.

        `POST /rtce/v1/rtce-topics`. Created asynchronously; by default this blocks until the
        topic is ACTIVE (a DEGRADED topic keeps being polled).

        Args:
            table_name: The Flink table / Kafka topic name. Must start with a letter and contain
                only letters, digits and underscores.
            description: Human-readable description, 1 to 2048 characters.
            wait_for_active: If True (default), poll until ACTIVE, raising on FAILED. If False,
                return as soon as the create is accepted (typically PENDING).
            timeout: Maximum seconds to wait when wait_for_active is True.

        Raises:
            InterfaceError: If table_name or description is invalid.
            ProgrammingError: If no control-plane credential is available, the cluster id can't be
                resolved, or the connection's cloud and region can't be determined.
            RtceTopicAlreadyExistsError: If already enabled (HTTP 409).
            OperationalError: On other API errors, on FAILED during a wait, or on wait timeout.
        """
        _validate_table_name(table_name)
        _validate_description(description)
        scope = resolve_artifact_scope(
            self._cloud_provider, self._cloud_region, self._endpoint, subject="Lightning tables"
        )
        payload = build_create_payload(
            topic_name=table_name,
            description=description,
            cloud=scope.cloud,
            region=scope.region,
            environment_id=self._environment_id,
            kafka_cluster_id=self._resolve_kafka_cluster_id(),
        )
        logger.info(f"Enabling lightning table for table '{table_name}'")
        response = self._request(
            self._TOPICS_PATH,
            method="POST",
            json=payload,
            status_exceptions={
                409: lambda _response: RtceTopicAlreadyExistsError(
                    f"Lightning table is already enabled for table '{table_name}'",
                    table_name=table_name,
                )
            },
            error_prefix="Error enabling lightning table",
        )
        topic = RtceTopic.from_response(response.json())
        if wait_for_active:
            return self._wait_for_active(topic, timeout)
        return topic

    def get(self, table_name: str) -> RtceTopic:
        """Read the current lightning table state for a table's topic.

        `GET /rtce/v1/rtce-topics/{topic_name}`.

        Raises:
            ProgrammingError: If no control-plane credential is available or the cluster id can't
                be resolved.
            RtceTopicNotFoundError: If not enabled for the topic (HTTP 404).
            OperationalError: On other API errors.
        """
        return self._get_topic(table_name, BACKGROUND)

    def _get_topic(self, table_name: str, ctx: Context) -> RtceTopic:
        """`get`, bounded by `ctx`: the `Context` of the wait it is part of, or `BACKGROUND`."""
        response = self._request(
            f"{self._TOPICS_PATH}/{table_name}",
            params=self._topic_params(),
            status_exceptions=self._not_found(table_name),
            error_prefix="Error reading lightning table",
            ctx=ctx,
        )
        return RtceTopic.from_response(response.json())

    def update(
        self,
        table_name: str,
        *,
        description: str,
        wait_for_active: bool = True,
        timeout: float = 300,
    ) -> RtceTopic:
        """Update an enabled lightning table's description (the only mutable field).

        `PATCH /rtce/v1/rtce-topics/{topic_name}`.

        Raises:
            InterfaceError: If description is invalid.
            ProgrammingError: If no control-plane credential is available or the cluster id can't
                be resolved.
            RtceTopicNotFoundError: If not enabled for the topic (HTTP 404).
            OperationalError: On other API errors, on FAILED during a wait, or on wait timeout.
        """
        _validate_description(description)
        payload = build_update_payload(
            description=description,
            environment_id=self._environment_id,
            kafka_cluster_id=self._resolve_kafka_cluster_id(),
        )
        logger.info(f"Updating lightning table for table '{table_name}'")
        response = self._request(
            f"{self._TOPICS_PATH}/{table_name}",
            method="PATCH",
            json=payload,
            status_exceptions=self._not_found(table_name),
            error_prefix="Error updating lightning table",
        )
        topic = RtceTopic.from_response(response.json())
        if wait_for_active:
            return self._wait_for_active(topic, timeout)
        return topic

    def disable(
        self,
        table_name: str,
        *,
        wait_for_removal: bool = True,
        timeout: float = 300,
    ) -> None:
        """Disable lightning table support on a table's topic.

        `DELETE /rtce/v1/rtce-topics/{topic_name}`. Deletion is asynchronous; by default this
        blocks until the topic is confirmed gone, which keeps a following DROP TABLE from racing it.

        Args:
            table_name: The Flink table / Kafka topic name.
            wait_for_removal: If True (default), poll `get` until it 404s. If False, return as soon
                as the DELETE is accepted.
            timeout: Maximum seconds to wait when wait_for_removal is True.

        Raises:
            ProgrammingError: If no control-plane credential is available or the cluster id can't
                be resolved.
            RtceTopicNotFoundError: If not enabled for the topic (HTTP 404).
            OperationalError: On other API errors, or on wait timeout.
        """
        logger.info(f"Disabling lightning table for table '{table_name}'")
        self._request(
            f"{self._TOPICS_PATH}/{table_name}",
            method="DELETE",
            params=self._topic_params(),
            status_exceptions=self._not_found(table_name),
            error_prefix="Error disabling lightning table",
        )
        if wait_for_removal:
            self._wait_for_removal(table_name, timeout)

    def _topic_params(self) -> dict[str, str]:
        """The environment + cluster query params the per-topic GET/DELETE routes require."""
        return {
            Fields.ENVIRONMENT: self._environment_id,
            f"spec.{Fields.KAFKA_CLUSTER}": self._resolve_kafka_cluster_id(),
        }

    def _wait_for_active(self, topic: RtceTopic, timeout: float) -> RtceTopic:
        """Poll until ACTIVE, refreshing via `get`. DEGRADED is not settled.

        Raises:
            OperationalError: On FAILED (with the error message and resolution), or if ACTIVE is
                not reached within timeout.
        """

        def raise_if_failed(candidate: RtceTopic) -> None:
            if candidate.phase is RtcePhase.FAILED:
                status = candidate.status
                detail = " ".join(p for p in (status.error_message, status.resolution) if p)
                raise OperationalError(
                    f"Lightning table for '{candidate.spec.topic_name}' transitioned to "
                    f"FAILED: {detail}".strip()
                )

        raise_if_failed(topic)
        if topic.phase is RtcePhase.ACTIVE:
            return topic

        def poll(ctx: Context) -> RtceTopic | None:
            nonlocal topic
            topic = self._get_topic(topic.spec.topic_name, ctx)
            raise_if_failed(topic)
            return topic if topic.phase is RtcePhase.ACTIVE else None

        return poll_until(
            poll,
            timeout=timeout,
            immediate=False,
            on_timeout=lambda: OperationalError(
                f"Lightning table for '{topic.spec.topic_name}' did not reach ACTIVE within "
                f"{timeout} seconds (last phase {topic.phase})"
            ),
        )

    def _wait_for_removal(self, table_name: str, timeout: float) -> None:
        """Poll `get` until it 404s.

        Raises:
            OperationalError: If the topic is not removed within timeout.
        """

        def is_removed(ctx: Context) -> bool | None:
            try:
                self._get_topic(table_name, ctx)
            except RtceTopicNotFoundError:
                return True
            return None

        poll_until(
            is_removed,
            timeout=timeout,
            on_timeout=lambda: OperationalError(
                f"Lightning table for '{table_name}' was not removed within {timeout} seconds"
            ),
        )

    @staticmethod
    def _not_found(table_name: str) -> StatusExceptions:
        """The 404 -> `RtceTopicNotFoundError` mapping shared by the calls addressing an existing
        topic."""
        return {
            404: lambda _response: RtceTopicNotFoundError(
                f"Lightning table is not enabled for table '{table_name}'", table_name=table_name
            )
        }

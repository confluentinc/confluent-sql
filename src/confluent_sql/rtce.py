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

from .context import BACKGROUND
from .exceptions import (
    InterfaceError,
    OperationalError,
    RtceTopicAlreadyExistsError,
    RtceTopicNotFoundError,
)
from .service_client import Requester
from .table_enablement import TableEnablementApi
from .transport import CloudScope, resolve_cloud_scope
from .types import StrAnyDict
from .utils import ExtensibleEnum

logger = logging.getLogger(__name__)

MAX_DESCRIPTION_LENGTH = 2048
"""The API accepts a description of 1 to this many characters."""

_TOPIC_NAME_RE = re.compile(r"[a-zA-Z][a-zA-Z0-9_]*")
"""`spec.topic_name` as the API validates it; narrower than a general Kafka topic name. Always
`fullmatch`ed: `$` would also accept a trailing newline."""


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
    The API spec marks `PROVISIONING` deprecated, but the live service still reports it: a create
    answers `PENDING`, then reports `PROVISIONING` for most of the setup before ACTIVE. A wait
    treats both as still in progress.
    """

    PENDING = "PENDING"
    PROVISIONING = "PROVISIONING"
    ACTIVE = "ACTIVE"
    DEGRADED = "DEGRADED"
    DELETING = "DELETING"
    FAILED = "FAILED"
    UNAVAILABLE = "UNAVAILABLE"
    UNKNOWN = "UNKNOWN"


QUERYABLE_PHASES = (RtcePhase.ACTIVE, RtcePhase.DEGRADED)
"""The phases in which a lightning table can be queried (DEGRADED: data updates may be delayed).
What `RtceApi.enable` and `RtceApi.update` wait for (`wait_for_queryable=True`)."""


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


def validate_table_name(table_name: str) -> None:
    """Check that `table_name` is acceptable as a lightning table's topic name.

    The RTCE Topic API accepts a `topic_name` that starts with an ASCII letter followed only by
    ASCII letters, digits and underscores (`[a-zA-Z][a-zA-Z0-9_]*`, matched against the whole
    string, so a trailing newline is rejected too). That is narrower than a general Kafka topic
    name. `RtceApi.enable`, `get`, `update` and `disable` all call this before sending any request
    (the name goes into the request URL), so a caller such as an adapter can call it up front to
    reject a table before running any DDL against it.

    Raises:
        InterfaceError: If `table_name` is not a `str` or does not match the rule above.
    """
    if not isinstance(table_name, str) or not _TOPIC_NAME_RE.fullmatch(table_name):
        raise InterfaceError(
            f"Invalid table name {table_name!r} for a lightning table: it must start with a "
            "letter and contain only letters, digits and underscores."
        )


def validate_description(description: str) -> None:
    """Check that `description` is acceptable as a lightning table's description.

    The RTCE Topic API requires a description of 1 to `MAX_DESCRIPTION_LENGTH` (2048) characters.
    `RtceApi.enable` and `update` call this before sending any request, so a caller such as an
    adapter can call it up front to reject a description before running any DDL.

    Raises:
        InterfaceError: If `description` is not a `str`, is empty, or is longer than
            `MAX_DESCRIPTION_LENGTH` characters.
    """
    if not isinstance(description, str) or not 1 <= len(description) <= MAX_DESCRIPTION_LENGTH:
        raise InterfaceError(
            f"A lightning table description must be 1 to {MAX_DESCRIPTION_LENGTH} characters."
        )


class RtceApi(TableEnablementApi[RtceTopic]):
    """Lifecycle choreography for lightning tables against the RTCE Topic API.

    Obtained from `Connection.get_rtce_api()`. Covers enable / get / update / disable, with the
    HTTP + polling work shared with Tableflow (`TableEnablementApi`). Blocks by default per the
    repo's `wait_for_<settled-state>` convention.

    `request` sends to the RTCE routes, authenticated for RTCE. The cloud and region are resolved
    (as for artifacts) on each `enable`, so a connection whose scope can't be determined still gets
    its API and fails only when enabling needs it. Waits settle once the topic is queryable,
    ACTIVE or DEGRADED: a degradation is about the data feed, which neither creating the topic nor
    changing its description repairs, so waiting one out would only fail a call that succeeded.
    """

    RESOURCE_PATH = "/rtce/v1/rtce-topics"
    LABEL = "Lightning table"
    SETTLED_PHASES = QUERYABLE_PHASES
    FAILED_PHASE = RtcePhase.FAILED
    NOT_FOUND_ERROR = RtceTopicNotFoundError
    ALREADY_EXISTS_ERROR = RtceTopicAlreadyExistsError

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
        super().__init__(
            request,
            environment_id=environment_id,
            resolve_kafka_cluster_id=resolve_kafka_cluster_id,
        )
        self._cloud_provider = cloud_provider
        self._cloud_region = cloud_region
        self._endpoint = endpoint

    def _parse_enablement(self, data: StrAnyDict) -> RtceTopic:
        return RtceTopic.from_response(data)

    @staticmethod
    def _status_detail(enablement: RtceTopic) -> str:
        status = enablement.status
        return " ".join(p for p in (status.error_message, status.resolution) if p)

    def cloud_scope(self) -> CloudScope:
        """The cloud and region `enable` will address: `cloud_provider`/`cloud_region` if both are
        known (supplied or inferred), else parsed from a standard Flink endpoint. Makes no request,
        so a caller can check up front that `enable` will be able to resolve it.

        Raises:
            ProgrammingError: If neither source yields both (the same error `enable` raises).
        """
        return resolve_cloud_scope(
            self._cloud_provider, self._cloud_region, self._endpoint, subject="Lightning tables"
        )

    def enable(
        self,
        table_name: str,
        *,
        description: str,
        wait_for_queryable: bool = True,
        timeout: float = 300,
    ) -> RtceTopic:
        """Enable lightning table (RTCE) support on the Kafka topic backing a Flink table.

        `POST /rtce/v1/rtce-topics`. Created asynchronously; by default this blocks until the
        topic is queryable: ACTIVE or DEGRADED (`QUERYABLE_PHASES`). A DEGRADED topic exists and
        can be queried, but its data updates may be delayed; check the returned topic's `phase`
        to tell the two apart.

        Args:
            table_name: The Flink table / Kafka topic name. Must start with a letter and contain
                only letters, digits and underscores.
            description: Human-readable description, 1 to 2048 characters.
            wait_for_queryable: If True (default), poll until ACTIVE or DEGRADED, raising on
                FAILED. If False, return as soon as the create is accepted (typically PENDING).
            timeout: Maximum seconds to wait when wait_for_queryable is True.

        Raises:
            InterfaceError: If table_name or description is invalid.
            ProgrammingError: If no control-plane credential is available, the cluster id can't be
                resolved, or the connection's cloud and region can't be determined.
            RtceTopicAlreadyExistsError: If already enabled (HTTP 409).
            OperationalError: On other API errors, on FAILED during a wait, or on wait timeout.
        """
        validate_table_name(table_name)
        validate_description(description)
        scope = self.cloud_scope()
        payload = build_create_payload(
            topic_name=table_name,
            description=description,
            cloud=scope.cloud,
            region=scope.region,
            environment_id=self._environment_id,
            kafka_cluster_id=self._resolve_kafka_cluster_id(),
        )
        return self._post_enablement(table_name, payload, wait=wait_for_queryable, timeout=timeout)

    def get(self, table_name: str) -> RtceTopic:
        """Read the current lightning table state for a table's topic.

        `GET /rtce/v1/rtce-topics/{topic_name}`.

        Raises:
            InterfaceError: If table_name is invalid.
            ProgrammingError: If no control-plane credential is available or the cluster id can't
                be resolved.
            RtceTopicNotFoundError: If not enabled for the topic (HTTP 404).
            OperationalError: On other API errors.
        """
        validate_table_name(table_name)
        return self._get_enablement(table_name, BACKGROUND)

    def update(
        self,
        table_name: str,
        *,
        description: str,
        wait_for_queryable: bool = True,
        timeout: float = 300,
    ) -> RtceTopic:
        """Update an enabled lightning table's description (the only mutable field).

        `PATCH /rtce/v1/rtce-topics/{topic_name}`. By default this blocks until the topic is
        queryable: ACTIVE or DEGRADED (`QUERYABLE_PHASES`), as `enable` does. A degradation is a
        property of the data feed that a description change neither causes nor fixes, so waiting
        it out would only time out an update that was applied.

        Args:
            table_name: The Flink table / Kafka topic name.
            description: The new description, 1 to 2048 characters.
            wait_for_queryable: If True (default), poll until ACTIVE or DEGRADED, raising on
                FAILED. If False, return as soon as the PATCH is accepted.
            timeout: Maximum seconds to wait when wait_for_queryable is True.

        Raises:
            InterfaceError: If table_name or description is invalid.
            ProgrammingError: If no control-plane credential is available or the cluster id can't
                be resolved.
            RtceTopicNotFoundError: If not enabled for the topic (HTTP 404).
            OperationalError: On other API errors, on FAILED during a wait, or on wait timeout.
        """
        validate_table_name(table_name)
        validate_description(description)
        payload = build_update_payload(
            description=description,
            environment_id=self._environment_id,
            kafka_cluster_id=self._resolve_kafka_cluster_id(),
        )
        return self._patch_enablement(table_name, payload, wait=wait_for_queryable, timeout=timeout)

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
            InterfaceError: If table_name is invalid.
            ProgrammingError: If no control-plane credential is available or the cluster id can't
                be resolved.
            RtceTopicNotFoundError: If not enabled for the topic (HTTP 404).
            OperationalError: On other API errors, or on wait timeout.
        """
        validate_table_name(table_name)
        self._delete_enablement(table_name, wait_for_removal=wait_for_removal, timeout=timeout)

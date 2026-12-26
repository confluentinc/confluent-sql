"""
Exception classes for Confluent SQL DB-API driver.

This module defines the standard DB-API v2 exception hierarchy for the
Confluent SQL driver.
"""

from __future__ import annotations

from enum import Enum
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .statement import Phase, Statement


class Warning(Exception):
    """
    Exception raised for important warnings like data truncations.

    This exception is raised when the database issues a warning that
    should be brought to the user's attention.
    """

    pass


class Error(Exception):
    """
    Exception that is the base class of all other error exceptions.

    This is the base class for all database-related exceptions in the
    DB-API specification.
    """

    pass


class InterfaceError(Error):
    """
    Exception raised for errors related to the database interface.

    This exception is raised when there are problems with the database
    interface rather than the database itself.
    """

    pass


class TypeMismatchError(InterfaceError):
    """Raised when a TypeConverter is being driven with the wrong type, either when
    converting parameter values to SQL literals or when processing Flink statement
    results.

    Subclass of InterfaceError.

    Generally indicates a programming error in the driver."""

    def __init__(self, converter_name: str, method_name: str, expected_type: str, bad_value: Any):
        super().__init__(
            f"Expected {expected_type} value for {converter_name}::{method_name}"
            f" but got {type(bad_value).__name__}"
        )


class DatabaseError(Error):
    """
    Exception raised for errors related to the database.

    This exception is raised when there are problems with the database
    itself, such as connection failures or database-specific errors.
    """

    pass


class DataError(DatabaseError):
    """
    Exception raised for errors due to problems with the processed data.

    This exception is raised when there are problems with the data being
    processed, such as division by zero, numeric value out of range, etc.
    """

    pass


class OperationalError(DatabaseError):
    """
    Exception raised for errors related to the database's operation.

    This exception is raised when there are errors that are not under
    the control of the programmer, such as unexpected disconnection,
    the data source name not found, a transaction could not be processed,
    a memory allocation error occurred during processing, etc.

    Attributes:
        http_status_code: Optional HTTP status code associated with the error,
            if the error originated from an HTTP API call.
    """

    def __init__(self, message: str, http_status_code: int | None = None):
        super().__init__(message)
        self.http_status_code = http_status_code


class RequestTimeoutError(OperationalError):
    """
    Exception raised when a single HTTP request to Confluent Cloud timed out (connect, read, write
    or connection-pool wait) before any response arrived.

    This is a subclass of OperationalError. It says nothing about the server-side resource the
    request was about -- only that this one request got no answer in time -- so loops that poll a
    resource within their own deadline (e.g. waiting for a statement to become ready) treat it as
    "no news yet" and poll again rather than failing.

    Caution for mutating requests (POST/PATCH/DELETE): a timeout does NOT imply the server did not
    receive and act on the request -- especially a read timeout, where the request was fully sent
    and only the response was missed. Never treat it as proof the request had no effect or as
    permission to blindly re-issue it.
    """


class ComputePoolExhaustedError(OperationalError):
    """
    Exception raised when a statement cannot be executed due to compute pool exhaustion.

    This is a subclass of OperationalError.

    Attributes:
        statement_name: The name of the statement that could not be executed.
        statement_deleted: Whether the statement was successfully deleted.
    """

    def __init__(self, message: str, statement_name: str, statement_deleted: bool):
        super().__init__(message)
        self.statement_name = statement_name
        self.statement_deleted = statement_deleted


class StatementStoppedError(OperationalError):
    """
    Exception raised when a statement stops unexpectedly.

    It's raised in two places:

    - `Cursor.execute()`, when the statement reaches STOPPED while execute() is still waiting for
      it to be ready. That's before RUNNING for a streaming query or an append-only snapshot
      query, and before COMPLETED for a snapshot statement that must finish, like CTAS or INSERT.
      A requested stop (Console, REST call, or another thread) raises it. So does a snapshot
      statement that fails at run time: a Confluent Cloud bug (FCP-5061) reports it STOPPED
      instead of FAILED, with the misleading detail "This statement was stopped manually."
    - `ChangelogCompressor.snapshots()`, when the streaming statement it reads has ended
      (`cursor.may_have_results` turns False). Streaming queries run until they're stopped or
      deleted, so any end is unexpected there.

    This is a subclass of OperationalError.

    Attributes:
        statement_name: The name of the statement that stopped.
        statement: The Statement object (if available for inspection).
        phase: The terminal phase (STOPPED, FAILED, COMPLETED, etc.) if available.
    """

    def __init__(
        self,
        message: str,
        statement_name: str,
        statement: Statement | None = None,
        phase: Phase | None = None,
    ):
        super().__init__(message)
        self.statement_name = statement_name
        self.statement = statement
        self.phase = phase


class StatementDeletedError(StatementStoppedError):
    """
    Exception raised when attempting to access a statement that has been deleted.

    This is a subclass of StatementStoppedError raised specifically when the server
    returns a 404 status code for a statement that previously existed but has
    since been deleted (either explicitly or by the server).

    Attributes:
        statement_name: The name of the statement that was deleted.
        statement: Always None (deleted statements have no state).
        phase: Always None (deleted statements have no phase).
    """

    def __init__(self, message: str, statement_name: str):
        super().__init__(message, statement_name, statement=None, phase=None)


class ResultsNotReadyError(OperationalError):
    """
    Exception raised when a statement's results can't be read yet.

    `/results` answers this way in two situations:

    - With a 409 "not ready", for about the first second after submission.
    - With a 200 carrying no data. A statement failing at run time answers like this, sometimes
      seconds before its status says FAILED, and so does a statement for a moment after it is
      deleted.

    Only the statement's status can tell those apart, so the result readers treat this as "nothing
    yet": they check the status (raising if the statement failed, stopped or was deleted) and ask
    again. It reaches a caller only when a blocking read's window runs out first.

    This is a subclass of OperationalError.

    Attributes:
        statement_name: The name of the statement whose results were asked for.
    """

    def __init__(self, message: str, statement_name: str, http_status_code: int | None = None):
        super().__init__(message, http_status_code=http_status_code)
        self.statement_name = statement_name


class StatementNotFoundError(OperationalError):
    """
    Exception raised when attempting to retrieve a statement that does not exist.

    This exception is raised when calling connection.get_statement() with a statement
    name that does not exist in the server, indicated by an HTTP 404 response from
    the GET /statements/{name} endpoint.

    This differs from StatementDeletedError, which is raised when a statement existed
    and results were being fetched, but the statement was deleted while consuming results.

    Attributes:
        statement_name: The name of the statement that was not found.

    Example:
        try:
            stmt = connection.get_statement("non-existent-statement")
        except StatementNotFoundError as e:
            print(f"Statement '{e.statement_name}' not found")
    """

    def __init__(self, message: str, statement_name: str):
        """
        Initialize StatementNotFoundError.

        Args:
            message: Human-readable error message
            statement_name: The name of the statement that was not found
        """
        super().__init__(message)
        self.statement_name = statement_name


class AmbiguousOrganizationError(OperationalError):
    """
    Exception raised when `organization_id` was omitted and more than one organization is
    reachable with the connection's credential, so the driver cannot tell which one is meant.

    Whether it is ever raised depends on the account. It can only happen when `organization_id`
    was omitted, and only for a credential that reaches more than one organization: with exactly
    one, that one is used and nothing is raised. Under either credential path (`auth="oauth"` or a
    global API key) it surfaces from `connect()` itself. Pass `organization_id` to `connect()` to
    choose one of the candidates.

    Attributes:
        organizations: The candidate organizations, as `(organization_id, display_name)` pairs.
            `display_name` is None when Confluent Cloud did not report one.
    """

    def __init__(self, organizations: list[tuple[str, str | None]]):
        self.organizations = list(organizations)
        candidates = ", ".join(
            f'{org_id} ("{name}")' if name else org_id for org_id, name in self.organizations
        )
        super().__init__(
            "Cannot determine which organization to use: multiple organizations are visible to "
            f"this credential ({candidates}). Pass organization_id to connect() to choose one."
        )

    @property
    def organization_ids(self) -> list[str]:
        """Just the candidate organization ids, in the order Confluent Cloud listed them."""
        return [org_id for org_id, _ in self.organizations]


class AmbiguousClusterError(OperationalError):
    """
    Exception raised when more than one Kafka cluster in the environment has the connection's
    `database` as its display name, so the driver cannot tell which one is meant.

    Raised wherever the driver resolves the database's cluster from its name via CMK: from
    `connect()` itself when cloud provider and region are being inferred, else on first use of a
    Tableflow or Connect method. Pass `database_kafka_cluster_id` to `connect()` to choose one of
    the candidates.

    Attributes:
        clusters: The candidate clusters, as `(cluster_id, cloud, region)` triples, with the
            cloud lowercased as it appears in a Flink endpoint ("aws", "gcp", "azure").
    """

    def __init__(self, database: str, environment_id: str, clusters: list[tuple[str, str, str]]):
        self.clusters = list(clusters)
        super().__init__(
            f"Multiple Kafka clusters named '{database}' found in environment "
            f"'{environment_id}': {', '.join(self.cluster_ids)}. Pass database_kafka_cluster_id "
            "to connect() to disambiguate."
        )

    @property
    def cluster_ids(self) -> list[str]:
        """Just the candidate `lkc-…` ids, in the order Confluent Cloud listed them."""
        return [cluster_id for cluster_id, _, _ in self.clusters]


class ClusterMismatchError(OperationalError):
    """
    Exception raised when connection parameters disagree with the Kafka cluster the driver
    resolved for the connection, so at least one of them is wrong.

    Raised from `connect()` while cloud provider and region are being inferred from the
    database's cluster (the cluster fetched by `database_kafka_cluster_id`, or found by
    `database`). It checks only what that lookup already has in hand: a supplied `database` name
    against the cluster's display name, and a supplied one of `cloud_provider` / `cloud_region`
    (the other is then filled in from the cluster) against the cluster's. Nothing is checked on
    paths that make no lookup, such as an explicit `endpoint` or a complete provider+region pair,
    which are trusted. Correct the named parameters, or omit them to take the cluster's values.

    Attributes:
        cluster_id: The `lkc-…` id of the cluster the parameters were checked against.
        mismatches: Each disagreement as a `(parameter, supplied, actual)` triple, where
            `parameter` is "database", "cloud_provider" or "cloud_region".
    """

    def __init__(self, cluster_id: str, mismatches: list[tuple[str, str, str]]):
        self.cluster_id = cluster_id
        self.mismatches = list(mismatches)
        details = "; ".join(
            f"{parameter} '{supplied}' (the cluster's is '{actual}')"
            for parameter, supplied, actual in self.mismatches
        )
        super().__init__(
            f"Kafka cluster '{cluster_id}' does not match the supplied connection parameters: "
            f"{details}. Correct them, or omit them to use the cluster's values."
        )

    @property
    def parameters(self) -> list[str]:
        """Just the names of the mismatched parameters, in the order they were checked."""
        return [parameter for parameter, _, _ in self.mismatches]


class TableEnablementError(OperationalError):
    """
    Base for errors about a control-plane feature enabled on one table's Kafka topic (Tableflow,
    lightning tables): it is not enabled, or already is.

    Attributes:
        table_name: The Flink table / Kafka topic name the error is about.
    """

    def __init__(self, message: str, table_name: str):
        super().__init__(message)
        self.table_name = table_name


class TableflowTopicNotFoundError(TableEnablementError):
    """
    Exception raised when a Tableflow topic does not exist for a table's Kafka topic.

    Raised on an HTTP 404 from TableflowApi.get() or disable() -- i.e. Tableflow was
    never enabled (or has already been removed) for the named table. TableflowApi.disable(
    wait_for_removal=True) polls against this 404 to confirm teardown.

    Attributes:
        table_name: The Flink table / Kafka topic name that had no Tableflow topic.
    """


class TableflowTopicAlreadyExistsError(TableEnablementError):
    """
    Exception raised when enabling Tableflow on a topic that already has it enabled.

    Raised on an HTTP 409 from TableflowApi.enable().

    Attributes:
        table_name: The Flink table / Kafka topic name that already had Tableflow enabled.
    """


class RtceTopicNotFoundError(TableEnablementError):
    """
    Exception raised when a lightning table (RTCE topic) does not exist for a table's Kafka topic.

    Raised on an HTTP 404 from RtceApi.get(), update() or disable() -- i.e. lightning table
    enablement was never requested (or has already been removed) for the named table.
    RtceApi.disable(wait_for_removal=True) polls against this 404 to confirm teardown.

    Attributes:
        table_name: The Flink table / Kafka topic name that had no RTCE topic.
    """


class RtceTopicAlreadyExistsError(TableEnablementError):
    """
    Exception raised when enabling lightning tables on a topic that already has them enabled.

    Raised on an HTTP 409 from RtceApi.enable().

    Attributes:
        table_name: The Flink table / Kafka topic name that already had an RTCE topic.
    """


class ConnectorNotFoundError(OperationalError):
    """
    Exception raised when a connector does not exist.

    Raised on an HTTP 404 from `ConnectorApi.get()` or `.delete()` -- i.e. the connector was
    never created (or has already been removed). `.delete(wait_for_removal=True)` polls
    against this 404 to confirm teardown.

    Attributes:
        connector_name: The name of the connector that was not found.
    """

    def __init__(self, message: str, connector_name: str):
        super().__init__(message)
        self.connector_name = connector_name


class ConnectorAlreadyExistsError(OperationalError):
    """
    Exception raised when creating a connector whose name is already taken.

    Raised on an HTTP 409 from `ConnectorApi.create()`.

    Attributes:
        connector_name: The name of the connector that already existed.
    """

    def __init__(self, message: str, connector_name: str):
        super().__init__(message)
        self.connector_name = connector_name


class OAuthLoginFailure(Enum):
    """Why an interactive OAuth browser login could not complete.

    The callback server raises the first four here; `USER_MISMATCH` comes from the provider's
    reauthentication.
    """

    TIMED_OUT = "timed_out"
    """The user never completed the browser login within the allotted time."""

    PORT_IN_USE = "port_in_use"
    """The fixed loopback callback port was already bound. Because the port is baked into the
    auth service client's whitelisted redirect_uri, there is no alternate port to fall back to."""

    AUTHORIZATION_DENIED = "authorization_denied"
    """The auth service redirected back with an `error` -- the user declined consent, or the
    authorization request itself was rejected."""

    SERVER_ERROR = "server_error"
    """The local callback listener could not be established, or died after binding."""

    USER_MISMATCH = "user_mismatch"
    """A reauthentication logged in as a different user than the session's original login. The
    session is left as it was (still needing reauthentication), so the caller can retry as the
    original user."""


class OAuthLoginError(OperationalError):
    """
    Exception raised when an interactive OAuth browser login cannot complete.

    This is a subclass of OperationalError.

    Attributes:
        reason: An `OAuthLoginFailure` naming the cause, for callers that need to react to it
            (e.g. re-prompting on a timeout but not on a denied authorization) rather than
            matching on message text.
    """

    def __init__(self, message: str, reason: OAuthLoginFailure):
        super().__init__(message)
        self.reason = reason


class OAuthTokenEndpointError(OperationalError):
    """
    Exception raised when the authentication service's token endpoint rejects a request.

    Covers both grants this driver sends to `/oauth/token`: the initial `authorization_code`
    exchange and every subsequent `refresh_token` exchange.

    This is a subclass of OperationalError.

    Attributes:
        error_code: The machine-readable `error` field from the token endpoint's OAuth 2.0
            error response (RFC 6749 section 5.2) -- most importantly `"invalid_grant"`, which
            is how the service reports a refresh token that is expired, revoked, or already
            spent. None when the response carried no such field (a non-JSON body, an HTML error
            page from an intermediary, etc.).

    The code is surfaced as an attribute rather than left buried in the message because the
    refresh path has to *act* on it: `invalid_grant` means only a fresh interactive login can
    recover, while a 429 or a 5xx is a blip worth retrying on the next request. Matching that
    distinction on message text would be a guess; matching it on this field is not.
    """

    def __init__(
        self, message: str, error_code: str | None = None, http_status_code: int | None = None
    ):
        super().__init__(message, http_status_code=http_status_code)
        self.error_code = error_code


class ReauthenticationReason(Enum):
    """Why a fresh interactive login is the only way forward.

    Both members mean the same thing operationally -- the refresh token can no longer mint
    tokens -- but they are reached differently, and a caller re-prompting a human benefits from
    knowing which.
    """

    ABSOLUTE_EXPIRY = "absolute_expiry"
    """The refresh token's ~8h absolute lifetime elapsed. Known locally from the token set's own
    expiry, so this is detected *without* spending a doomed request on the token endpoint."""

    REFRESH_REJECTED = "refresh_rejected"
    """The token endpoint refused the refresh token (`invalid_grant`). Covers idle expiry, an
    administrator revoking the session, and a token already spent by someone else -- the service
    reports all three identically, so this driver does not pretend to tell them apart."""


class ReauthenticationRequired(OperationalError):
    """
    Exception raised when an OAuth session can no longer be refreshed and only a fresh
    interactive browser login can recover.

    This is a subclass of OperationalError, raised from the request path once the driver knows
    that no further token refresh can succeed.

    Attributes:
        reason: A `ReauthenticationReason` naming which wall was hit.
    """

    def __init__(self, message: str, reason: ReauthenticationReason):
        super().__init__(message)
        self.reason = reason


class ArtifactNotFoundError(OperationalError):
    """
    Exception raised when a Flink artifact does not exist.

    Raised on an HTTP 404 from get() or delete() on the ArtifactsApi -- i.e. the
    artifact was never created (or has already been removed). delete(wait_for_removal=True)
    polls against this 404 to confirm teardown.

    Attributes:
        artifact_id: The id of the artifact that was not found.
    """

    def __init__(self, message: str, artifact_id: str, http_status_code: int | None = None):
        super().__init__(message, http_status_code=http_status_code)
        self.artifact_id = artifact_id


class ArtifactAlreadyExistsError(OperationalError):
    """
    Exception raised when creating a Flink artifact whose display name is already taken.

    Raised on an HTTP 409, or an HTTP 400 "name should be unique", from create() (display
    names are unique per cloud, region and environment).

    Attributes:
        display_name: The display name of the artifact that already existed.
    """

    def __init__(self, message: str, display_name: str, http_status_code: int | None = None):
        super().__init__(message, http_status_code=http_status_code)
        self.display_name = display_name


class IntegrityError(DatabaseError):
    """
    Exception raised when the relational integrity of the database is affected.

    This exception is raised when the relational integrity of the database
    is affected, e.g. a foreign key check fails, duplicate key, etc.
    """

    pass


class InternalError(DatabaseError):
    """
    Exception raised when the database encounters an internal error.

    This exception is raised when the database encounters an internal
    error, e.g. the cursor is not valid anymore, the transaction is
    out of sync, etc.
    """

    pass


class ProgrammingError(DatabaseError):
    """
    Exception raised for programming errors.

    This exception is raised for programming errors, such as table not
    found or already exists, syntax error in the SQL statement, wrong
    number of parameters specified, etc.
    """

    pass


class NotSupportedError(DatabaseError):
    """
    Exception raised when a method or database API is not supported.

    This exception is raised when a method or database API was used
    which is not supported by the database, e.g. requesting a
    .rollback() on a connection that does not support transaction
    or has transactions turned off.
    """

    pass

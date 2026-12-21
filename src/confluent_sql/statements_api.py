"""The Flink gateway's statements resource (`/sql/v1/.../statements`), as a collaborator.

`StatementsApi` holds the REST calls and the stop-wait choreography for statements: submit, get,
list, delete, stop, and fetching a page of a statement's results. It is the data-plane peer of
`TableflowApi` / `ConnectorApi` / `ArtifactsApi`: handed a `Requester` (here, one bound to the Flink
gateway) and a few values, it imports nothing from `Connection`, so it is testable without one.

What it deliberately does *not* own is the connection's session state. The caller hands `execute`
the final, merged statement properties (the connection's time zone, catalog and database defaults
are the connection's to apply). The one live-tunable default it does need, the connection's compute
pool, is a callable read on each use, since `Connection.compute_pool_id` is a public mutable
attribute.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Callable
from typing import Any

import httpx

from .context import BACKGROUND, Context
from .exceptions import (
    InterfaceError,
    OperationalError,
    ResultsNotReadyError,
    StatementDeletedError,
    StatementNotFoundError,
)
from .polling import poll_until
from .service_client import Requester, raise_for_status_as_operational_error
from .statement import LABEL_PREFIX, ChangelogRow, Statement
from .types import PropertiesDict, RowTypeRegistry, StrAnyDict
from .utils import extract_error_detail, next_page_token

logger = logging.getLogger(__name__)


def build_statement_payload(  # noqa: PLR0913
    *,
    name: str,
    organization_id: str,
    environment_id: str,
    statement: str,
    properties: PropertiesDict,
    compute_pool_id: str | None,
    labels: list[str] | None,
) -> dict[str, Any]:
    """The create-statement request body. Pure: nothing here talks to the server or a connection.

    `properties` is the complete `spec.properties` (copied, so the body never aliases the
    caller's dict). `compute_pool_id` is the already-resolved pool: None or "" omits the key
    entirely, letting Confluent Cloud Flink fall back to the environment+region default pool.
    `labels` are end-user labels, to which the mandatory `user.confluent.io/` prefix is added where
    missing; None or an empty list means no `metadata` at all.

    Raises:
        InterfaceError: If `labels` is not a list of strings.
    """
    spec: dict[str, Any] = {
        "statement": statement,
        "properties": dict(properties),
        "stopped": False,
    }
    if compute_pool_id:
        spec["compute_pool_id"] = compute_pool_id

    payload: dict[str, Any] = {
        "name": name,
        "organization_id": organization_id,
        "environment_id": environment_id,
        "spec": spec,
    }

    labels_dict = _labels_payload(labels)
    if labels_dict:
        payload["metadata"] = {"labels": labels_dict}
    return payload


def _labels_payload(labels: list[str] | None) -> dict[str, str]:
    """The `metadata.labels` mapping for end-user `labels`, empty if there are none."""
    if labels is None:
        return {}
    if not isinstance(labels, list):
        raise InterfaceError(
            f"statement_labels must be a list of strings, got {type(labels).__name__}"
        )

    labels_dict: dict[str, str] = {}
    for label in labels:
        if not isinstance(label, str):
            raise InterfaceError(
                f"All statement labels must be strings, got {type(label).__name__}"
            )
        # Guard against the user already including the mandatory prefix.
        key = label if label.startswith(LABEL_PREFIX) else f"{LABEL_PREFIX}{label}"
        labels_dict[key] = "true"
    return labels_dict


class StatementsApi:
    """Submit, inspect, list, stop and delete statements, and page through their results.

    `request` sends to the Flink gateway, authenticated for it. `organization_id` and
    `environment_id` identify the scope of every submitted statement. `default_compute_pool_id` is
    called on each submit for the connection's default pool (None when it has none). Each
    `Statement` returned carries `row_type_registry`, which its ROW-typed columns convert through.
    """

    _STATEMENTS_PATH = "/statements"

    def __init__(
        self,
        request: Requester,
        *,
        organization_id: str,
        environment_id: str,
        default_compute_pool_id: Callable[[], str | None],
        row_type_registry: RowTypeRegistry,
    ) -> None:
        self._request = request
        self._organization_id = organization_id
        self._environment_id = environment_id
        self._default_compute_pool_id = default_compute_pool_id
        self._row_type_registry = row_type_registry

    # --- Submit

    def execute(
        self,
        statement: str,
        properties: PropertiesDict,
        *,
        name: str | None = None,
        labels: list[str] | None = None,
        compute_pool_id: str | None = None,
    ) -> Statement:
        """Submit a SQL statement and return it as the server first reports it.

        Any parameters must already be interpolated into `statement`: the create-statement
        endpoint has no separate parameter passing. `properties` is sent as given, so it is the
        caller's to have validated and overlaid with the system properties.

        Args:
            statement: The SQL text.
            properties: The complete `spec.properties` to send.
            name: The statement's name; defaults to `dbapi-{uuid4}`.
            labels: End-user labels. The mandatory `user.confluent.io/` prefix is added where
                missing. None or an empty list means no labels.
            compute_pool_id: The pool to run in, overriding the connection's default. A falsy
                value (None or "") means unspecified and defers to the default; with neither, the
                key is omitted and Confluent Cloud Flink uses the environment+region default pool.

        Raises:
            InterfaceError: If `labels` is not a list of strings or `compute_pool_id` is not a
                string.
            OperationalError: If the submission fails.
        """
        return Statement.from_response(
            self._row_type_registry,
            self.execute_raw(
                statement,
                properties,
                name=name,
                labels=labels,
                compute_pool_id=compute_pool_id,
            ),
        )

    def execute_raw(
        self,
        statement: str,
        properties: PropertiesDict,
        *,
        name: str | None = None,
        labels: list[str] | None = None,
        compute_pool_id: str | None = None,
    ) -> StrAnyDict:
        """`execute`, returning the response JSON unparsed, for a caller that parses it itself."""
        if name is None:
            name = f"dbapi-{uuid.uuid4()}"

        if compute_pool_id is not None and not isinstance(compute_pool_id, str):
            raise InterfaceError(
                f"compute_pool_id must be a string, got {type(compute_pool_id).__name__}"
            )

        # Prefer the per-call compute pool over the connection default; either may be absent.
        default_pool_id = self._default_compute_pool_id()
        if compute_pool_id and default_pool_id and compute_pool_id != default_pool_id:
            # Replacing an actual connection default -- make the swap visible to the caller.
            logger.info(
                f"execute_statement(): Overriding connection compute_pool_id"
                f" '{default_pool_id}' with provided compute_pool_id '{compute_pool_id}'"
            )

        payload = build_statement_payload(
            name=name,
            organization_id=self._organization_id,
            environment_id=self._environment_id,
            statement=statement,
            properties=properties,
            compute_pool_id=compute_pool_id or default_pool_id,
            labels=labels,
        )
        return self._request(self._STATEMENTS_PATH, method="POST", json=payload).json()

    # --- Read

    def get(self, statement: str | Statement, *, ctx: Context = BACKGROUND) -> Statement:
        """The current server state of a statement, by name or `Statement` (whose own, possibly
        stale, state is ignored). `ctx` is the `Context` of the wait this read is part of.

        Raises:
            TypeError: If `statement` is neither a string nor a `Statement`.
            StatementNotFoundError: If the statement does not exist (HTTP 404).
            OperationalError: On other API errors.
        """
        name = self._name_of(statement, "Statement")
        logger.info(f"Getting statement '{name}'")
        return Statement.from_response(self._row_type_registry, self.get_raw(name, ctx=ctx))

    def get_raw(self, statement_name: str, *, ctx: Context = BACKGROUND) -> StrAnyDict:
        """`get`, by name only and returning the response JSON unparsed."""
        return self._request(
            f"{self._STATEMENTS_PATH}/{statement_name}",
            ctx=ctx,
            status_exceptions={
                404: lambda response: StatementNotFoundError(
                    f"Statement '{statement_name}' not found: {extract_error_detail(response)}",
                    statement_name=statement_name,
                )
            },
        ).json()

    def list(
        self,
        *,
        label: str | None = None,
        compute_pool_id: str | None = None,
        name_contains: str | None = None,
        page_size: int = 100,
    ) -> list[Statement]:
        """Every statement in the environment matching the filters, paging through all results.

        The filters combine with AND and are applied server-side. `label` may be the bare label or
        carry the `user.confluent.io/` prefix. `name_contains` is a case-sensitive substring match
        and forces the result set to be time-ordered.

        Raises:
            OperationalError: If a request fails.
        """
        parameters: dict[str, str | int] = {"page_size": page_size}
        if label is not None:
            # The API wants the full label key, prefix included, but callers may give just the
            # end-user portion.
            key = label if label.startswith(LABEL_PREFIX) else f"{LABEL_PREFIX}{label}"
            parameters["label_selector"] = f"{key}=true"

        if compute_pool_id is not None:
            parameters["spec.compute_pool_id"] = compute_pool_id

        if name_contains is not None:
            parameters["statement_name_search_query"] = name_contains
            # The server only honors statement_name_search_query when time_ordered=true is also
            # present; without it the search term is silently ignored and every statement is
            # returned. Verified empirically against /sql/v1.
            parameters["time_ordered"] = "true"

        statements: list[Statement] = []
        while True:
            body = self._request(self._STATEMENTS_PATH, params=parameters).json()
            statements.extend(
                Statement.from_response(self._row_type_registry, s) for s in body.get("data", [])
            )
            # The 'next' value is an entire URL; only its page token is needed for the next
            # request.
            token = next_page_token(body.get("metadata", {}).get("next"))
            if token is None:
                return statements
            parameters["page_token"] = token

    def get_results_page(
        self, statement_name: str, next_url: str | None, *, ctx: Context = BACKGROUND
    ) -> tuple[list[ChangelogRow], str | None]:
        """Try to get a page of a statement's results.

        Args:
            statement_name: The statement's name.
            next_url: The full URL of the next page, from the previous page's response; None for
                the first page.
            ctx: The `Context` bounding the request (a blocking read's current window).

        Returns:
            A 2-tuple: the page's rows in changelog form (empty if none are available yet), and the
            URL of the next page, or None if there is none.

        Raises:
            ResultsNotReadyError: If the results can't be read yet: a 409 "not ready" (just after
                submission), or a 200 with no data (a statement failing at run time answers so even
                before its status says FAILED, and a just-deleted one does for a moment). Only the
                statement's status can tell which.
            StatementDeletedError: If the statement has been deleted (404, or a 200 whose body says
                so).
            OperationalError: If the fetch fails for any other reason, an unrelated 409 included.
        """

        def deleted() -> StatementDeletedError:
            return StatementDeletedError(
                f"Statement '{statement_name}' has been deleted", statement_name
            )

        def not_ready(why: str, http_status_code: int | None = None) -> ResultsNotReadyError:
            return ResultsNotReadyError(
                f"Results for statement '{statement_name}' are not ready ({why})",
                statement_name,
                http_status_code=http_status_code,
            )

        def conflict(response: httpx.Response) -> OperationalError:
            # The live "not ready" 409 says so in its detail; any other 409 is a real error, given
            # the standard translation's message.
            detail = extract_error_detail(response)
            if "not ready" in detail.lower():
                return not_ready("409", http_status_code=409)
            return OperationalError(f"error sending request '409' - {detail}", http_status_code=409)

        if next_url is None:
            next_url = f"{self._STATEMENTS_PATH}/{statement_name}/results"

        response = self._request(
            next_url,
            ctx=ctx,
            status_exceptions={404: lambda _response: deleted(), 409: conflict},
        ).json()

        # Some responses are a 200 carrying an error (or nothing) instead of a proper status.
        if response is None:
            raise deleted()

        data_list = (response.get("results") or {}).get("data")
        if data_list is None:
            error = response.get("error")
            if error:
                if error.get("code") == 404 or "not found" in str(error).lower():
                    raise deleted()
                raise OperationalError(f"Error fetching results: {error}")
            # No error but no data either: what a failing (or just-deleted) statement answers.
            raise not_ready("no data")

        # 'op' may be omitted, in which case the row is an INSERT (0).
        results = [ChangelogRow(r.get("op", 0), r["row"]) for r in data_list]

        logger.info(f"got {len(results)} changelog rows for statement {statement_name}")
        return (results, response.get("metadata", {}).get("next") or None)

    def latest_exception_message(
        self, statement_name: str, *, ctx: Context = BACKGROUND
    ) -> str | None:
        """The message of the latest entry in the statement's `/exceptions` list, or None if the
        list is empty or can't be read. A run-time failure's status detail only paraphrases its
        cause ("a value could not be converted to a numeric"); this names it ("Failed to parse
        number: Invalid character found."). Best effort: it only decorates a failure being
        reported, so it never raises."""
        try:
            entries = (
                self._request(f"{self._STATEMENTS_PATH}/{statement_name}/exceptions", ctx=ctx)
                .json()
                .get("data")
            ) or []
        except (OperationalError, ValueError, AttributeError) as e:
            logger.info(f"Couldn't read the exceptions of statement '{statement_name}': {e}")
            return None
        messages = [e for e in entries if isinstance(e, dict) and e.get("message")]
        if not messages:
            return None
        latest = max(messages, key=lambda e: str(e.get("timestamp", "")))
        return str(latest["message"])

    # --- Delete and stop

    def delete(self, statement: str | Statement, *, ctx: Context = BACKGROUND) -> None:
        """Delete a statement by name or `Statement`, stopping it first if it is running.

        A `Statement` already known to be deleted is ignored without contacting the server, and a
        statement the server no longer has (404) is likewise success. A passed `Statement` is
        marked deleted afterwards, for a caller still holding the reference. `ctx` bounds the
        request (`Cursor.close()` passes one refusing an interactive OAuth login).

        Raises:
            TypeError: If `statement` is neither a string nor a `Statement`.
            OperationalError: If the deletion fails.
        """
        if isinstance(statement, Statement) and statement.is_deleted:
            logger.info(f"Statement {statement.name} is already deleted, ignoring")
            return
        name = self._name_of(statement, "Statement to delete")

        logger.info(f"Deleting statement {name}")
        response = self._request(
            f"{self._STATEMENTS_PATH}/{name}", method="DELETE", raise_for_status=False, ctx=ctx
        )
        if response.status_code == 404:
            # The statement is already gone, so there is nothing to delete.
            logger.info(f"Statement '{name}' not found while deleting, ignoring")
        else:
            raise_for_status_as_operational_error(response, prefix="Error deleting statement")

        if isinstance(statement, Statement):
            statement.set_deleted()

    def stop(
        self,
        statement: str | Statement,
        *,
        wait_for_stopped: bool = True,
        timeout: int = 300,
    ) -> Statement:
        """Stop a statement without deleting it, leaving it around for inspection.

        Unlike `delete`, which stops *and* destroys the statement and its results, this halts a
        running statement (e.g. a long-lived streaming query) while keeping it gettable. The stop
        is an RFC 6902 JSON Patch flipping `spec.stopped` to true. The server accepts it at once
        but moves the phase through STOPPING to STOPPED asynchronously, so the PATCH response may
        still report RUNNING.

        Args:
            statement: The name, or a `Statement`. A `Statement` already in a terminal phase
                (STOPPED/COMPLETED/FAILED, or the client-only DELETED) is returned unchanged
                without contacting the server. A name is always PATCHed: the server accepts that
                unconditionally, even for an already-terminal statement, and the terminal state
                its response reflects is returned as success. (A *name* whose statement was
                deleted raises `StatementNotFoundError`.)
            wait_for_stopped: If True (default), block until a terminal phase -- normally STOPPED,
                but COMPLETED if a bounded query finished before the stop landed. If False, return
                as soon as the stop is accepted; `stop_requested` is true even though the phase
                may still be RUNNING.
            timeout: Maximum seconds to wait when `wait_for_stopped` is True.

        Raises:
            TypeError: If `statement` is neither a string nor a `Statement`.
            StatementNotFoundError: If the statement does not exist (HTTP 404).
            OperationalError: On other API errors, on timeout, or if the statement transitions to
                FAILED while waiting.
        """
        if isinstance(statement, Statement) and statement.phase.is_terminal:
            logger.info(
                f"Statement {statement.name} is already in terminal phase "
                f"{statement.phase.value}, nothing to stop"
            )
            return statement
        name = self._name_of(statement, "Statement to stop")

        logger.info(f"Stopping statement {name}")
        patch_ops = [{"op": "replace", "path": "/spec/stopped", "value": True}]
        response = self._request(
            f"{self._STATEMENTS_PATH}/{name}",
            method="PATCH",
            content=json.dumps(patch_ops),
            headers={"Content-Type": "application/json-patch+json"},
            status_exceptions={
                404: lambda _response: StatementNotFoundError(
                    f"Statement '{name}' not found while stopping", statement_name=name
                )
            },
            error_prefix="Error stopping statement",
        )

        pending_stopped = Statement.from_response(self._row_type_registry, response.json())
        if wait_for_stopped:
            return self._wait_for_stopped(pending_stopped, timeout)
        return pending_stopped

    def _wait_for_stopped(self, statement: Statement, timeout: int) -> Statement:
        """Refresh-loop until `statement` reaches STOPPED (or another terminal phase).

        The passed-in statement -- typically the PATCH response that accepted the stop -- is
        evaluated before any re-fetch. The stop transitions the phase server-side asynchronously,
        so a GET issued immediately would almost certainly report the same non-terminal phase we
        already hold; we therefore wait *first* and only fetch once time has passed and the server
        state can actually have advanced. A statement that ends in any terminal phase, including
        one already FAILED before this stop was ever requested (confirmed live, #203: the stop
        PATCH is accepted unconditionally, echoing back whatever phase the statement already has),
        is returned as success, since the caller's intent -- the statement is no longer running --
        is satisfied either way. Only a transition *into* FAILED partway through the wait is a
        genuine failure to stop cleanly, and raises.

        Raises:
            OperationalError: If the statement transitions to FAILED partway through waiting, or
                if STOPPED is not reached within the timeout.
        """
        # Any terminal phase already in hand, FAILED included, needs no fetch and is not an error
        # here: it mirrors the Statement-object short-circuit's "nothing to stop" success.
        if statement.phase.is_terminal:
            return statement

        def poll(ctx: Context) -> Statement | None:
            nonlocal statement
            statement = self.get(statement.name, ctx=ctx)
            if statement.is_failed:
                raise OperationalError(
                    f"Statement '{statement.name}' transitioned to FAILED while stopping: "
                    f"{statement.status.get('detail', '')}"
                )
            return statement if statement.phase.is_terminal else None

        return poll_until(
            poll,
            timeout=timeout,
            immediate=False,
            on_timeout=lambda: OperationalError(
                f"Statement '{statement.name}' did not reach STOPPED within {timeout} seconds"
            ),
        )

    @staticmethod
    def _name_of(statement: str | Statement, what: str) -> str:
        """The name a caller identified a statement by. `what` leads the error message."""
        if isinstance(statement, Statement):
            return statement.name
        if not isinstance(statement, str):
            raise TypeError(
                f"{what} must be specified by name or Statement object, got {type(statement)}"
            )
        return statement

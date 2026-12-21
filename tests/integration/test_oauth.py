"""Integration tests for OAuth-authenticated (interactive human login) connections.

These tests pop the system browser for a one-time Confluent Cloud sign-in, which a human must
complete, so they are opt-in: they skip unless RUN_OAUTH_TESTS is set. They also need
CONFLUENT_ENV_ID, CONFLUENT_CLOUD_PROVIDER, and CONFLUENT_CLOUD_REGION; the routes that need a
Kafka cluster id (CMK, Tableflow, Connectors) also need CONFLUENT_TEST_DBNAME. Only production is
targeted.

Beyond the query round trip, each route family gets one minimal, read-only, side-effect-free
probe proving the OAuth control-plane token is accepted. Not-found probes assert the specific
*NotFoundError subclass: a 401/403 raises a plain OperationalError and so fails the test.

The login is shared by every test in this module (module-scoped fixture), so there is a single
browser bounce per run. Run with `-n0` to keep the login easy to watch:

    RUN_OAUTH_TESTS=1 uv run pytest -n0 tests/integration/test_oauth.py

Every OAuth integration module (this one included) carries the `oauth` marker, so all of them run
in a single invocation (`-n0` is mandatory: the callback port is fixed, and parallel workers would
fight over it and open several browsers at once):

    RUN_OAUTH_TESTS=1 uv run pytest -n0 -m "oauth and integration"
"""

import dataclasses
import logging
import os
import uuid
from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

import confluent_sql.credentials
from confluent_sql import (
    Connection,
    ConnectorNotFoundError,
    OperationalError,
    TableflowTopicNotFoundError,
    connect,
    oauth_discard_login,
)
from confluent_sql.oauth.holder import ProcessOAuthHolder
from confluent_sql.oauth.provider import CCloudOAuth
from confluent_sql.polling import poll_until
from confluent_sql.statement import Phase

pytestmark = pytest.mark.oauth


@pytest.fixture(scope="module")
def oauth_connect_args(
    oauth_base_connect_args: dict[str, str], oauth_organization_args: dict[str, str]
) -> dict[str, str]:
    """Return the connection arguments for an OAuth-authenticated connection, adding the
    database (needed to resolve the Kafka cluster id) to the shared base arguments, plus the
    organization when CONFLUENT_ORG_ID names one (required for a multi-organization account)."""
    if not os.getenv("CONFLUENT_TEST_DBNAME"):
        pytest.skip(
            "Missing required environment variable(s) for OAuth tests: CONFLUENT_TEST_DBNAME"
        )

    return {
        **oauth_base_connect_args,
        **oauth_organization_args,
        "database": os.environ["CONFLUENT_TEST_DBNAME"],
    }


@pytest.fixture(scope="module")
def oauth_connection(oauth_connect_args: dict[str, str]) -> Generator[Connection, Any, None]:
    """A real Connection authenticated via interactive OAuth login against production.

    Skips unless the shared OAuth gating passes (see `oauth_base_connect_args`) and
    CONFLUENT_TEST_DBNAME is set. organization_id is supplied only when CONFLUENT_ORG_ID is set
    (needed by an account in several organizations); otherwise it is resolved by listing the
    account's one organization.
    """
    conn = connect(**oauth_connect_args)  # type: ignore

    yield conn

    conn.close()
    oauth_discard_login()


class TestOauth:
    """Client functionality exercised over an OAuth-authenticated connection."""

    def test_oauth_infers_organization_id(
        self, oauth_connection: Connection, oauth_connect_args: dict[str, str]
    ):
        """An OAuth-authenticated connection knows its organization_id: the named one when
        CONFLUENT_ORG_ID is set, else the account's one organization, resolved at connect()."""
        assert oauth_connection.organization_id
        assert isinstance(oauth_connection.organization_id, str)
        if "organization_id" in oauth_connect_args:
            assert oauth_connection.organization_id == oauth_connect_args["organization_id"]

    def test_query_round_trip(self, oauth_connection: Connection):
        """A simple snapshot query submitted over an OAuth login returns its row."""
        with oauth_connection.closing_cursor() as cursor:
            cursor.execute("SELECT 1 AS test_value_1, 2 AS test_value_2, 3 AS test_value_3")
            assert cursor.fetchall() == [(1, 2, 3)]

    def test_cmk_cluster_resolution(self, oauth_connection: Connection):
        """The CMK cluster lookup (Tableflow/CMK control-plane client) resolves the database."""
        assert oauth_connection._resolve_kafka_cluster_id().startswith("lkc-")

    def test_tableflow_route_authenticated(self, oauth_connection: Connection):
        """A Tableflow read of a nonexistent topic is a 404, not an auth failure."""
        with pytest.raises(TableflowTopicNotFoundError):
            oauth_connection.get_tableflow_api().get(f"no_such_table_{uuid.uuid4().hex}")

    def test_connector_route_authenticated(self, oauth_connection: Connection):
        """A Connect read of a nonexistent connector is a 404, not an auth failure."""
        with pytest.raises(ConnectorNotFoundError):
            oauth_connection.get_connector_api().get(f"no-such-connector-{uuid.uuid4().hex}")

    def test_artifact_route_authenticated(self, oauth_connection: Connection):
        """Listing artifacts (cloud/artifact control-plane client) succeeds, empty or not."""
        assert isinstance(oauth_connection.get_artifacts_api().list(), list)

    @pytest.mark.integration_with_mocks
    def test_close_never_waits_on_a_login(self, oauth_connection: Connection, monkeypatch, caplog):
        """close() refreshes an unsettled statement before deciding whether to delete it, and
        that refresh must not pop a browser from a `with` exit or a `finally` (#373). Expire the
        real session, so the refresh hits the absolute-expiry wall under `reauth="auto"`: close()
        logs the failure and returns without reauthenticating, leaving the statement alone. The
        live session is then put back, so the rest of the module keeps its one login."""
        provider = ProcessOAuthHolder.instance()._provider
        assert isinstance(provider, CCloudOAuth)

        def no_login(**_kwargs):
            # pytest.fail raises a BaseException, so close()'s `except Exception` can't eat it.
            pytest.fail("close() tried an interactive reauthentication")

        monkeypatch.setattr(confluent_sql.credentials, "oauth_reauthenticate", no_login)

        cursor = oauth_connection.cursor()
        cursor.execute("SELECT 1 AS test_value_1")
        name = cursor.statement.name
        try:
            assert cursor.fetchall() == [(1,)]
            poll_until(
                lambda _ctx: oauth_connection.get_statement(name).phase is Phase.COMPLETED or None,
                timeout=60,
                on_timeout=lambda: OperationalError(f"Statement {name} not COMPLETED in 60s"),
            )
            # As in test_cursor's close test: make the cursor's copy unsettled, so close() must
            # ask the server (rather than delete the COMPLETED statement without asking).
            cursor.statement._phase = Phase.RUNNING

            live = provider.token_set
            assert live is not None
            past = datetime.now(UTC) - timedelta(minutes=1)
            with provider._token_lock:
                provider._token_set = dataclasses.replace(
                    live,
                    refresh_token_expires_at=past,
                    cp_token_expires_at=past,
                    dp_token_expires_at=past,
                )
            try:
                with caplog.at_level(logging.WARNING, logger="confluent_sql.cursor"):
                    cursor.close()
            finally:
                with provider._token_lock:
                    provider._token_set = live
                    provider._failure = None  # hitting the wall latched it

            assert f"Could not refresh statement {name} during close" in caplog.text
            assert not cursor.statement.is_deleted
            # The refresh really failed rather than quietly succeeding: the COMPLETED statement
            # close() would otherwise have deleted is still on the server.
            assert oauth_connection.get_statement(name).phase is Phase.COMPLETED
        finally:
            oauth_connection.delete_statement(name)

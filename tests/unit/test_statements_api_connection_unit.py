"""How `Connection` composes `StatementsApi`, and that its public statement methods delegate."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from confluent_sql import Connection, connect
from confluent_sql.service_client import ServiceClient
from confluent_sql.statements_api import StatementsApi


@pytest.fixture
def conn() -> Connection:
    return connect(
        environment_id="env-1",
        organization_id="org-1",
        compute_pool_id="lfcp-default",
        cloud_provider="aws",
        cloud_region="us-east-1",
        flink_api_key="k",
        flink_api_secret="s",
    )


class TestStatementsComposition:
    def test_api_is_composed_lazily_and_once(self, conn: Connection) -> None:
        assert conn._statements_api is None

        api = conn._statements

        assert isinstance(api, StatementsApi)
        assert conn._statements is api

    def test_api_carries_the_connections_row_type_registry(self, conn: Connection) -> None:
        assert conn._statements._row_type_registry is conn._row_type_registry

    def test_api_scope_is_the_connections_organization_and_environment(
        self, conn: Connection
    ) -> None:
        assert conn._statements._organization_id == "org-1"
        assert conn._statements._environment_id == "env-1"

    def test_compute_pool_default_is_read_live(self, conn: Connection) -> None:
        """`Connection.compute_pool_id` is a public mutable attribute: reassigning it after the
        API was composed must change what the next submission uses."""
        api = conn._statements
        assert api._default_compute_pool_id() == "lfcp-default"

        conn.compute_pool_id = "lfcp-changed"

        assert api._default_compute_pool_id() == "lfcp-changed"

    def test_api_sends_through_the_live_dataplane_client(self, conn: Connection) -> None:
        """Composed before a patch of `ServiceClient.request`, yet it sees the patch (and, after
        `stopall`, the real method again): it holds no stale bound `request`."""
        api = conn._statements

        with patch.object(ServiceClient, "request") as patched:
            api.get_raw("s1")

        patched.assert_called_once()
        assert patched.call_args.args[0] == "/statements/s1"


class TestConnectionDelegates:
    @pytest.mark.parametrize(
        ("method", "args", "kwargs", "api_method"),
        [
            ("get_statement", ("s1",), {}, "get"),
            ("delete_statement", ("s1",), {}, "delete"),
            (
                "stop_statement",
                ("s1",),
                {"wait_for_stopped": False, "timeout": 7},
                "stop",
            ),
            (
                "list_statements",
                (),
                {"label": "l", "compute_pool_id": "p", "name_contains": "n", "page_size": 5},
                "list",
            ),
        ],
    )
    def test_public_method_delegates_to_the_api(
        self, conn: Connection, method: str, args: tuple, kwargs: dict, api_method: str
    ) -> None:
        with patch.object(StatementsApi, api_method) as api_call:
            result = getattr(conn, method)(*args, **kwargs)

        api_call.assert_called_once_with(*args, **kwargs)
        # delete_statement returns nothing; the others hand back the API's answer untouched.
        assert result is (None if method == "delete_statement" else api_call.return_value)

"""Integration tests for lightning table (RTCE) enablement, as a matrix over how the connection
authenticates: a global API key, the Cloud resource management key (`cloud_api_key`, the pair
Artifacts uses), or an interactive OAuth login. Every test body is the same across the matrix;
only the `rtce_connection` fixture differs, so a credential flavor that can't reach RTCE shows up
as that one param failing (a 401/403 instead of the expected 404).

Each flavor skips unless its environment is present. All need CONFLUENT_ENV_ID,
CONFLUENT_CLOUD_PROVIDER, CONFLUENT_CLOUD_REGION, CONFLUENT_TEST_DBNAME and
CONFLUENT_COMPUTE_POOL_ID (for the table DDL), plus an account/region with lightning tables
enabled. In addition:

- `global_key`: CONFLUENT_GLOBAL_API_KEY/SECRET (organization and cluster id are inferred).
- `cloud_key`: CONFLUENT_CLOUD_API_KEY/SECRET as the only control-plane credential, plus a Flink
  pair (CONFLUENT_FLINK_API_KEY/SECRET) for the data plane. The organization and Kafka cluster id
  are looked up with the cloud key itself (the same lookups a global key does).
- `oauth`: opt-in like `test_oauth.py` (RUN_OAUTH_TESTS, one human browser login, `-n0`):

      RUN_OAUTH_TESTS=1 uv run pytest -n0 tests/integration/test_rtce.py

Set CONFLUENT_ORG_ID with either key if it sees several organizations.
"""

from __future__ import annotations

import contextlib
import os
import uuid
from collections.abc import Generator
from datetime import datetime
from typing import Any

import pytest

from confluent_sql import (
    Connection,
    RtceTopicAlreadyExistsError,
    RtceTopicNotFoundError,
    connect,
    oauth_discard_login,
)
from confluent_sql.rtce import QUERYABLE_PHASES

BASE_VARS = {
    "environment_id": "CONFLUENT_ENV_ID",
    "cloud_provider": "CONFLUENT_CLOUD_PROVIDER",
    "cloud_region": "CONFLUENT_CLOUD_REGION",
    "database": "CONFLUENT_TEST_DBNAME",
    "compute_pool_id": "CONFLUENT_COMPUTE_POOL_ID",
}
"""`connect()` argument -> the environment variable supplying it, for every flavor."""

CLOUD_KEY_VARS = {
    "flink_api_key": "CONFLUENT_FLINK_API_KEY",
    "flink_api_secret": "CONFLUENT_FLINK_API_SECRET",
    "cloud_api_key": "CONFLUENT_CLOUD_API_KEY",
    "cloud_api_secret": "CONFLUENT_CLOUD_API_SECRET",
}
GLOBAL_KEY_VARS = {
    "global_api_key": "CONFLUENT_GLOBAL_API_KEY",
    "global_api_secret": "CONFLUENT_GLOBAL_API_SECRET",
}


def _args_from_env(names: dict[str, str]) -> dict[str, str]:
    """The `connect()` arguments for `names`, or skip if any variable is unset."""
    if missing := [var for var in names.values() if not os.getenv(var)]:
        pytest.skip(f"Missing environment variable(s) for this RTCE connection: {missing}")
    return {arg: os.environ[var] for arg, var in names.items()}


@pytest.fixture(
    scope="module",
    params=["global_key", "cloud_key", pytest.param("oauth", marks=pytest.mark.oauth)],
)
def rtce_connection(
    request: pytest.FixtureRequest, load_env_file
) -> Generator[Connection, Any, None]:
    """A connection authenticated by the param's flavor, shared by the module's tests (so OAuth
    costs one browser bounce)."""
    flavor: str = request.param
    if flavor == "oauth":
        # Gating (RUN_OAUTH_TESTS, base vars) lives in the shared fixtures.
        args: dict[str, Any] = {
            **request.getfixturevalue("oauth_base_connect_args"),
            **request.getfixturevalue("oauth_organization_args"),
            **_args_from_env({"database": "CONFLUENT_TEST_DBNAME"}),
            **_args_from_env({"compute_pool_id": "CONFLUENT_COMPUTE_POOL_ID"}),
        }
    else:
        key_vars = GLOBAL_KEY_VARS if flavor == "global_key" else CLOUD_KEY_VARS
        args = _args_from_env({**BASE_VARS, **key_vars})
        if os.getenv("CONFLUENT_ORG_ID"):
            # Optional with either key (the organization is listed), but required when the
            # credential sees several organizations.
            args["organization_id"] = os.environ["CONFLUENT_ORG_ID"]
    conn = connect(**args)
    yield conn
    conn.close()
    if flavor == "oauth":
        oauth_discard_login()


@pytest.fixture()
def rtce_table_name(filtered_username: str, worker_id: str) -> str:
    """A unique table name valid under the RTCE name rule (a letter, then letters, digits and
    underscores)."""
    return (
        f"confluentsql_pytest_{filtered_username}_{worker_id}_rtce_{datetime.now():%Y%m%d_%H%M%S}"
    )


def test_route_authenticated(rtce_connection: Connection) -> None:
    """Reading a nonexistent lightning table is a 404, not a 401/403."""
    with pytest.raises(RtceTopicNotFoundError):
        rtce_connection.get_rtce_api().get(f"no_such_table_{uuid.uuid4().hex}")


@pytest.mark.slow
def test_enable_update_disable_arc(rtce_connection: Connection, rtce_table_name: str) -> None:
    """create table -> enable -> get -> duplicate enable -> update -> disable -> get 404 -> drop.

    "Green" is the control plane's own word (a queryable phase, ACTIVE or DEGRADED, as the waits
    promise; the description round-tripped), not a lookup against the lightning table, which this
    driver does not query. The table is dropped after confirmed RTCE removal: dropping it drops the
    backing topic, which would otherwise race an active lightning table.
    """
    conn, table = rtce_connection, rtce_table_name
    rtce = conn.get_rtce_api()
    try:
        # Inside the try: the CREATE can succeed server-side and still raise here (its completion
        # wait failing), and the table must not outlive the test.
        conn.execute_snapshot_ddl(f"CREATE TABLE `{table}` (id INT, description STRING)")
        topic = rtce.enable(table, description="confluent-sql integration test")
        assert topic.phase in QUERYABLE_PHASES
        assert topic.spec.topic_name == table

        assert rtce.get(table).phase in QUERYABLE_PHASES

        with pytest.raises(RtceTopicAlreadyExistsError):
            rtce.enable(table, description="a duplicate")

        updated = rtce.update(table, description="updated by the integration test")
        assert updated.phase in QUERYABLE_PHASES
        assert rtce.get(table).spec.description == "updated by the integration test"

        rtce.disable(table)  # blocks until gone
        with pytest.raises(RtceTopicNotFoundError):
            rtce.get(table)
    finally:
        # Always try to disable, even if enable() raised: it may have been accepted and then timed
        # out or gone FAILED. A 404 means nothing is left to remove. Any other failure propagates
        # and skips the DROP, since dropping the table drops its backing topic, which must not
        # race an RTCE that may still be active.
        with contextlib.suppress(RtceTopicNotFoundError):
            rtce.disable(table)
        with conn.closing_cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS `{table}`")

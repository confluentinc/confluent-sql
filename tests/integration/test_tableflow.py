"""Integration test for the Tableflow lifecycle: enable -> insert -> disable, end to end.

Runs only when a Tableflow-capable configuration is present in the environment. "Green" here is a
health check (phase RUNNING with no failing formats), not a materialization read-back: confirming
rows landed in the Iceberg/Delta table would need an external catalog + query engine this driver
does not ship.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Generator
from datetime import datetime

import pytest

import confluent_sql
from confluent_sql import ManagedStorage, TableflowPhase, TableFormat
from confluent_sql.connection import Connection


def _tableflow_connection_from_env() -> Connection:
    """Build a Tableflow-capable Connection from env, or skip if the configuration is incomplete.

    Beyond the standard Flink/environment vars, Tableflow needs a control-plane credential (a global
    key covers it, else CONFLUENT_TABLEFLOW_API_KEY/SECRET) and a way to know the cluster id (a
    global key resolves it via CMK, else CONFLUENT_DATABASE_KAFKA_CLUSTER_ID supplies it directly).
    A compute pool is required to run the DDL/DML in the arc.
    """
    global_api_key = os.getenv("CONFLUENT_GLOBAL_API_KEY", "")
    global_api_secret = os.getenv("CONFLUENT_GLOBAL_API_SECRET", "")
    flink_api_key = os.getenv("CONFLUENT_FLINK_API_KEY", "")
    flink_api_secret = os.getenv("CONFLUENT_FLINK_API_SECRET", "")
    tableflow_api_key = os.getenv("CONFLUENT_TABLEFLOW_API_KEY", "")
    tableflow_api_secret = os.getenv("CONFLUENT_TABLEFLOW_API_SECRET", "")
    environment_id = os.getenv("CONFLUENT_ENV_ID", "")
    organization_id = os.getenv("CONFLUENT_ORG_ID", "")
    cloud_provider = os.getenv("CONFLUENT_CLOUD_PROVIDER", "")
    cloud_region = os.getenv("CONFLUENT_CLOUD_REGION", "")
    database = os.getenv("CONFLUENT_TEST_DBNAME", "")
    database_kafka_cluster_id = os.getenv("CONFLUENT_DATABASE_KAFKA_CLUSTER_ID", "")
    compute_pool_id = os.getenv("CONFLUENT_COMPUTE_POOL_ID", "")

    has_global = bool(global_api_key) and bool(global_api_secret)
    has_flink = bool(flink_api_key) and bool(flink_api_secret)
    has_tableflow = bool(tableflow_api_key) and bool(tableflow_api_secret)
    # A half-supplied pair (key without secret, or vice versa) would make connect() raise
    # InterfaceError; treat that as "not configured" and skip rather than erroring at setup.
    no_half_pairs = not (
        bool(global_api_key) != bool(global_api_secret)
        or bool(flink_api_key) != bool(flink_api_secret)
        or bool(tableflow_api_key) != bool(tableflow_api_secret)
    )
    # The connection's own (Flink) client needs a global or Flink-region pair.
    flink_auth_ok = has_global or has_flink
    # Control-plane credential: a global key, or a dedicated tableflow pair.
    controlplane_ok = has_global or has_tableflow
    # Cluster id obtainable: a global key (CMK lookup), or a directly-supplied id.
    cluster_ok = has_global or bool(database_kafka_cluster_id)
    # organization_id is inferable from a global key (#132), so it's only required outright when
    # no global key is configured.
    org_ok = has_global or bool(organization_id)
    base_ok = all([environment_id, org_ok, cloud_provider, cloud_region, database, compute_pool_id])
    if not (no_half_pairs and flink_auth_ok and controlplane_ok and cluster_ok and base_ok):
        pytest.skip("Missing environment variables for a Tableflow-capable integration connection")

    return confluent_sql.connect(
        global_api_key=global_api_key,
        global_api_secret=global_api_secret,
        flink_api_key=flink_api_key,
        flink_api_secret=flink_api_secret,
        tableflow_api_key=tableflow_api_key,
        tableflow_api_secret=tableflow_api_secret,
        environment_id=environment_id,
        organization_id=organization_id,
        compute_pool_id=compute_pool_id,
        cloud_provider=cloud_provider,
        cloud_region=cloud_region,
        database=database,
        database_kafka_cluster_id=database_kafka_cluster_id or None,
    )


@pytest.fixture()
def tableflow_connection(load_env_file) -> Generator[Connection, None, None]:
    """A Tableflow-capable connection for the arc test, closed at the end of the test."""
    conn = _tableflow_connection_from_env()
    yield conn
    conn.close()


@pytest.fixture()
def tableflow_table_name(filtered_username: str, worker_id: str) -> str:
    """A unique table name. Not dropped here: the arc test owns the table, so it can gate the DROP
    on confirmed Tableflow removal."""
    stamp = f"{datetime.now():%Y%m%d_%H%M%S}"
    return f"confluentsql_pytest_{filtered_username}_{worker_id}_tableflow_{stamp}"


@pytest.mark.slow
class TestTableflowLifecycle:
    """End-to-end arc: create table -> enable -> insert -> assert healthy -> disable -> drop."""

    def test_enable_insert_disable_arc(
        self,
        tableflow_connection: Connection,
        tableflow_table_name: str,
    ) -> None:
        conn = tableflow_connection
        table = tableflow_table_name

        tableflow = conn.get_tableflow_api()
        try:
            # Create the Flink table (and its backing Kafka topic) Tableflow will materialize.
            # Inside the try: the CREATE can succeed server-side and still raise here (its
            # completion wait failing), and the table must not outlive the test.
            conn.execute_snapshot_ddl(f"CREATE TABLE `{table}` (id INT, description STRING)")
            topic = tableflow.enable(
                table,
                table_formats=TableFormat.ICEBERG,
                storage=ManagedStorage(),
                wait_for_running=True,
            )
            assert topic.phase is TableflowPhase.RUNNING

            # Push data through, then re-check health: Tableflow stayed RUNNING with no failing
            # formats *through* the insert. (We can't verify rows materialized -- see docstring.)
            # INSERT is DML, not DDL -- run it through a regular cursor, not execute_snapshot_ddl.
            with conn.closing_cursor() as cursor:
                cursor.execute(f"INSERT INTO `{table}` VALUES (1, 'one'), (2, 'two')")
            refreshed = tableflow.get(table)
            assert refreshed.phase is TableflowPhase.RUNNING
            assert refreshed.status.failing_table_formats == []

            tableflow.disable(table, wait_for_removal=True)
            with pytest.raises(confluent_sql.TableflowTopicNotFoundError):
                tableflow.get(table)
        finally:
            # Always try to disable, even if enable() raised: it may have been accepted and then
            # timed out or gone FAILED. A 404 means nothing is left to remove. Any other failure
            # propagates and skips the DROP, since dropping the table drops its backing topic,
            # which must not race an active materialization.
            with contextlib.suppress(confluent_sql.TableflowTopicNotFoundError):
                tableflow.disable(table, wait_for_removal=True)
            with conn.closing_cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}`")

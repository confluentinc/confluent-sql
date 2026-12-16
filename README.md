# confluent-sql

A DB-API v2 compliant Python driver for Confluent Cloud Flink SQL services.

## Overview

The `confluent-sql` library provides a standard DB-API v2 interface for connecting to and
executing SQL queries against Confluent Cloud Flink SQL services. This allows you to use
familiar database programming patterns with Confluent's streaming SQL capabilities.

## Status

This is pre-production code mainly developed as the lower level portion of a `dbt` adaptor for Confluent Cloud Flink, but is aimed to also be a reasonable standalone dbapi+ driver for python programs to interact with Confluent Flink SQL.

The behavior of snapshot-mode cursors, complying with dbapi semantics, are well stable. The streaming query extensions are more of a work in progress at this time. Feedback and suggestions are welcome!

The driver defaults to [snapshot mode](https://docs.confluent.io/cloud/current/flink/concepts/snapshot-queries.html) for all queries unless streaming mode is explicitly requested.

## Prerequisites

- **Confluent Cloud account** with Flink environment
- **Existing Flink Database** (Confluent Cloud Kafka cluster)
- **API credentials**, one of:
  - an **interactive browser login**, with `auth="oauth"` (see [Interactive login](#interactive-browser-login) below), or
  - a **"Global" Confluent Cloud API key** and secret, passed as `global_api_key` / `global_api_secret`, or
  - a **Flink Region API key** and secret, passed as `flink_api_key` / `flink_api_secret`, or
  - a **"Cloud resource management" API key** and secret, passed as `cloud_api_key` / `cloud_api_secret` alongside a Flink Region key (it reaches Artifacts, Lightning tables, and the organization and Kafka cluster lookups, but not Flink SQL itself), or
  - a **BYOIDC bearer token** minted by your own OAuth/OIDC identity provider, passed as `external_access_token` / `identity_pool_id` (see [BYOIDC bearer-token authentication](#byoidc-bearer-token-authentication) below).

  The interactive browser login is the simplest way to get started, at the cost of one browser sign-in per process. A Global key works against every route this driver touches. A Flink Region key only works against the core Flink SQL routes (the main DB-API functionality), not other features such as Tableflow, Lightning tables, Connectors, or Artifacts.
- **Organization ID** — required with a Flink Region API key or a BYOIDC bearer token, neither of which can discover it. With a Global API key, a Cloud resource management key or `auth="oauth"` it can usually be omitted: see [Inferred connection parameters](#inferred-connection-parameters).

### How to Obtain a Flink Region API Key

A **Flink Region API key** (also called a Flink SQL API key) is specific to your Flink region/environment (the environment + cloud provider + cloud region triplet) and provides access to the regional Flink SQL API endpoints. This is distinct from a Confluent Cloud control-plane API key. (A "Global" Confluent Cloud API key is the alternative — see above — and is created the same way but without scoping to a single Flink region.)

To create or find a Flink Region API key:

1. Go to [https://confluent.cloud/settings/api-keys](https://confluent.cloud/settings/api-keys)
2. Filter by resource **'Flink Region'**
3. Find an existing key, or follow the **'+ Add API Key'** path to create a new one
4. When creating a new key, select either:
   - **My account** - for development/testing
   - **Service account** - for production applications (recommended)
     and then:
   - **The Environment, Cloud Provider and Cloud Region** matching the Flink database(s) / Kafka cluster(s) you intend to use this driver against.
5. Save both the **API key** and **API secret** securely (the secret cannot be retrieved later)
6. Use these credentials as the `flink_api_key` and `flink_api_secret` parameters in the `connect()` function

API keys may also be generated using the Confluent CLI or by API access, outside the scope of this document.

### Interactive browser login

Instead of API keys, sign in once through your browser:

```python
conn = confluent_sql.connect(
    auth="oauth",
    environment_id="env-...",
    database="my_cluster",
)
```

Only `environment_id` and `database` are needed: the organization, the cluster id, and the cloud provider and region are all inferred (see [Inferred connection parameters](#inferred-connection-parameters)).

The browser opens once per process; the login is shared by every connection the process opens. See [examples/interactive_oauth_login.py](examples/interactive_oauth_login.py). The resulting login can reach everything your user account can, so all of the driver's functionality, including Tableflow, Lightning tables, Connectors, and Artifacts, is available.

**Callback port.** To catch the browser's redirect after you sign in, the driver listens on `127.0.0.1:26642` (path `/callback-confluent-sql-docs`) while the login is in progress. This port is fixed by the driver's registered OAuth client and cannot be changed, so it must be free; if something else holds it, `connect()` raises `OAuthLoginError` with reason `PORT_IN_USE`. Only one login can be in progress per machine at a time. If you don't finish signing in within five minutes, it raises `OAuthLoginError` with reason `TIMED_OUT`.

**Login lifetime and signing out.** The login is held for the life of the process: closing a `Connection` does not sign you out, and a later `connect(auth="oauth", ...)` in the same process reuses it without another browser bounce. To explicitly discard the login (and its tokens), for example in a long-lived notebook kernel or server, call `confluent_sql.oauth_discard_login()`. The next `connect(auth="oauth", ...)` will then open the browser again. `oauth_discard_login()` closes the shared login's HTTP client immediately, so it must only be called once nothing is using the login: stop any OAuth activity and close every OAuth `Connection` first. A connection left open will fail at its next token refresh (including one triggered by a 401), and a refresh already in progress can be interrupted, even if the refresh token is still valid.

**Session lifetime and re-authentication.** A login's refresh token has a hard ~8 hour absolute lifetime (and expires sooner if idle for too long or revoked), after which the session can no longer be silently refreshed. What happens next is controlled by the `reauth` argument to `connect()`:

- `reauth="auto"` (the default): the driver opens the browser for a fresh sign-in and retries the failed request. Every connection in the process shares the new login. This suits interactive use such as notebooks and scripts run by a person.
- `reauth="raise"`: the request raises `confluent_sql.ReauthenticationRequired` instead. Use this for unattended runs (a long batch job or dbt run started and left running), where nobody would be at the browser. Its `reason` is `ABSOLUTE_EXPIRY` (the ~8 hour wall) or `REFRESH_REJECTED` (idle expiry or revocation); catch it to abort or restart the job cleanly.

Re-authentication must be completed as the same user who originally signed in. If a different user signs in, even within the same organization, the driver raises `OAuthLoginError` with reason `OAuthLoginFailure.USER_MISMATCH` and the session stays unauthenticated, so you can sign in again as the original user.

This check relies on the user identity claims in the login's token, and is strict: a re-authentication whose token carries no identity comparable to the original's is refused the same way, as is one that names a user when the original login's token named none. The only case let through unchecked is a login whose token never named a user at all, where the driver logs a warning at login and has nothing to compare.

### BYOIDC bearer-token authentication

If your Confluent Cloud organization is configured with your own registered OAuth/OIDC identity provider, you can authenticate to the **Flink data plane** with a bearer token you mint yourself (an "external" token in Confluent's authorization vocabulary) rather than a Confluent API key. Pass the token and the identity-pool id that scopes it:

```python
import os
import confluent_sql

connection = confluent_sql.connect(
    external_access_token=os.environ["MY_IDP_BEARER_TOKEN"],
    identity_pool_id="pool-abc123",
    environment_id="env-...",
    organization_id="org-...",   # required under BYOIDC (see below)
    cloud_provider="aws",
    cloud_region="us-east-2",
    database="your-database-name",   # optional, and works under BYOIDC: it only sets the default
                                     # database, which needs no CMK cluster-id lookup
)
```

The driver stamps `Authorization: Bearer <external_access_token>` and `Confluent-Identity-Pool-Id: <identity_pool_id>` on every Flink request. The parameter name mirrors the Confluent Flink Table API plugin's `client.oauth.external-access-token` option. A runnable example is in [examples/byoidc_bearer_token_example.py](examples/byoidc_bearer_token_example.py).

Things to know:

- **`external_access_token` and `identity_pool_id` are a pair** and are **mutually exclusive** with every API-key parameter (`global_*`, `flink_*`, `tableflow_*`, `connect_*`, `cloud_*`). Supplying a bearer token alongside any API key is rejected.
- **Flink data plane only.** Confluent's authorization model does not accept a raw external token on any control-plane route this driver calls. So under BYOIDC the control-plane surfaces — Tableflow (`TableflowApi`), Lightning tables (`RtceApi`), Connectors, Artifacts, and the CMK cluster-id lookup that resolves a `database` name to its `lkc-…` id — fail closed with a clear error. Use an API-key connection for those, and pass `database_kafka_cluster_id` to `connect()` if you need the driver to know the cluster id without the CMK lookup.
- **`organization_id` is required** under BYOIDC. Inferring it needs a control-plane call an external token can't make, so it must be supplied explicitly.
- **No token refresh.** The token is used verbatim on every request. When it expires, requests begin failing (surfaced as `OperationalError`) and the connection is effectively dead — open a fresh connection with a fresh token.

## Inferred connection parameters

With a credential that can reach the Confluent Cloud control plane -- a **Global API key** (`global_api_key` / `global_api_secret`), a **Cloud resource management key** (`cloud_api_key` / `cloud_api_secret`, next to a Flink key for the data plane) or **`auth="oauth"`** -- most of what `connect()` needs can be looked up for you. The only non-credential inputs required are `environment_id` and `database` (the database's display name):

```python
# Interactive browser login
conn = confluent_sql.connect(auth="oauth", environment_id="env-...", database="my_cluster")

# Global API key
conn = confluent_sql.connect(
    global_api_key="...", global_api_secret="...", environment_id="env-...", database="my_cluster"
)
```

| Parameter | Inferred from | When |
|---|---|---|
| `organization_id` | The organizations the credential can reach (`GET /org/v2/organizations`; under OAuth, as part of the login) | During `connect()`. Exactly one is used; none raises `OperationalError`; several raise `AmbiguousOrganizationError` (its `.organizations` lists them), so pass `organization_id` to choose. |
| `cloud_provider`, `cloud_region` | The cloud and region of the Kafka cluster named by `database` (CMK cluster list) | During `connect()`, which then builds the public Flink endpoint from them. Either may be supplied and the other is filled in. Also used to scope Artifacts and Lightning table calls. |
| `database_kafka_cluster_id` | The `lkc-…` id of the cluster named by `database` (CMK cluster list) | During `connect()` when cloud and region are being inferred (the same single lookup serves both), otherwise on first use of Tableflow or Connectors. You normally never pass it; see below. |

Because inference happens during `connect()`, an unknown or ambiguous organization or database name fails there, not on the first statement.

**Precedence.** An explicit `endpoint` always wins, then an explicit `cloud_provider` *and* `cloud_region` pair, then inference, and anything you pass explicitly costs no extra requests. Supplying only one of `cloud_provider` / `cloud_region` makes the driver fill in the other from the cluster, and check the one you gave against it: a wrong one raises `ClusterMismatchError` (its `.mismatches` lists each parameter with what you supplied and what the cluster has), so a typo fails at `connect()`. A complete pair is trusted as given, with no lookup and no check.

**Reading the result.** The resolved values are available on the connection as `conn.cloud_provider` and `conn.cloud_region` (both `str | None`, read-only): as you supplied them, or as inferred (the provider lowercased). Both are `None` when you connected with only an `endpoint`, since neither is parsed back out of it.

**`database_kafka_cluster_id` is optional and rarely needed.** Pass it only to disambiguate, when several clusters share the `database` name (`AmbiguousClusterError`, whose `.clusters` lists the candidates), or to skip the lookup, e.g. to use Tableflow or Connectors with only their dedicated key pair. When you do pass it, the cluster is fetched directly by id, which is cheaper and means `database` is not needed to infer cloud and region. If you pass `database` too, it must match that cluster's name, or `ClusterMismatchError` is raised; that check only happens when the driver looks the cluster up anyway (the cloud/region inference above), never on paths that trust what you gave.

**What is never inferred.**

- `environment_id` is always required.
- `database` is required for cloud and region inference (an environment can span regions, so there is nothing else to go on); without it, pass `endpoint` or `cloud_provider` and `cloud_region`.
- **Private networking.** Inference only yields the public Flink endpoint. If your cluster needs private networking, pass `endpoint` (see [Private Networking Considerations](#private-networking-considerations)). When the cluster looks private-only (attached to a network, with no public access point), the driver logs a warning at `connect()` telling you so; it still connects with the public endpoint.
- **Flink Region API keys and BYOIDC** have no control-plane reach, so they keep their usual requirements: `organization_id`, plus `cloud_provider` and `cloud_region` (or `endpoint`).

## Installation

```bash
# Using pip
pip install confluent-sql

# Using uv (recommended)
uv add confluent-sql
```

## Quick Start

Setup the connection:

```python
import confluent_sql

# Connect to Confluent Cloud Flink SQL
connection = confluent_sql.connect(
    organization_id="your-org-uuid",  # optional with a Global key -- see "Inferred connection parameters"
    environment_id="env-123456",
    cloud_provider="aws",
    cloud_region="us-east-2",
    flink_api_key="your-flink-api-key",  # or global_api_key=... for a "Global" Confluent Cloud key
    flink_api_secret="your-flink-api-secret",  # or global_api_secret=...
    database="your-database-name",
    compute_pool_id="lfcp-789012"  # optional; omit to use the environment's default compute pool
)
```

Create a cursor and run a point-in-time `SNAPSHOT` query:

```python
cursor = connection.cursor()
cursor.execute("SELECT customer_id, name FROM customers")
```

Fetch results using `fetchone()`, `fetchmany()` and `fetchall()`:

```python
print(cursor.fetchone())
print(cursor.fetchmany(2))
print(cursor.fetchall())
```

Fetch results using the cursor as an iterator:

```python
for row in cursor:
    print(row)
```

Clean up:

```python
cursor.close()
connection.close()
```

**Dictionary Result Rows:**

```python

...
cursor = connection.cursor(as_dict=True)
cursor.execute("SELECT customer_id, name, email FROM customers WHERE customer_id = %s", (123,))
row = cursor.fetchone()
print(row["customer_id"])  # Access by column name
```

**Streaming Queries:**

```python
import time

...

# Execute a streaming statement, runs and produces results indefinitely until
# we stop consuming its results or the statement is stopped or deleted via API ...
cursor = connection.streaming_cursor()
cursor.execute("SELECT * FROM orders_stream WHERE total > %s", (1000,))

while cursor.may_have_results:
    rows = cursor.fetchmany(10)
    if rows:
        for row in rows:
            print(row)
    else:
        time.sleep(0.1)
```

## Parameterized Statement and Flink to Python Value Support

This driver supports all Flink types, some with caveats. Please consult [the type support documentation](https://github.com/confluentinc/confluent-sql/blob/main/TYPES.md) for more details.

## DB-API Extensions

This driver extends the standard DB-API v2 interface with additional features:

- **Dictionary result rows** - Access columns by name instead of position
- **Streaming cursors** - Non-blocking result consumption from continuous queries
- **Changelog compression** - Automatic state management for aggregations and joins
- **Statement lifecycle management** - Named statements, labels, and resource management
- **Statement properties** - Execution controls not expressible inline within the SQL statement
- **Type system** - Full support for all Flink SQL types including streaming-specific types
- **Performance monitoring** - Built-in fetch metrics and introspection

## Architecture & How It Works

The `confluent-sql` driver communicates with Confluent Cloud Flink SQL through HTTP-based APIs. Unlike in traditional databases, statements are **first-class entities** on the server with their own lifecycle,
allowing features like:

- **Named statements** - Identify and recover queries across connections
- **Persistent execution** - Statements survive connection close and can be resumed
- **Batch management** - Label related statements for group operations

For an in-depth explanation of the HTTP architecture and statement lifecycle,
see **[ARCHITECTURE.md](https://github.com/confluentinc/confluent-sql/blob/main/ARCHITECTURE.md)**.

### Complete Documentation

For comprehensive documentation of all DB-API extensions, see **[DBAPI_EXTENSIONS.md](https://github.com/confluentinc/confluent-sql/blob/main/DBAPI_EXTENSIONS.md)**.

For detailed streaming query guidance, see **[STREAMING.md](https://github.com/confluentinc/confluent-sql/blob/main/STREAMING.md)**.

For type support and examples, see **[TYPES.md](https://github.com/confluentinc/confluent-sql/blob/main/TYPES.md)**.

## Private Networking Considerations

By default, this driver uses the public Confluent Cloud API networking endpoint for the provided (or [inferred](#inferred-connection-parameters)) cloud provider and region; inference only ever yields the public endpoint. However, if the Flink database / Kafka cluster you intend to query requires private networking connectivity, then provide the appropriate Flink private networking base URL as the `endpoint` parameter
to `connect()` or `Connection.__init__()`. Refer to the Confluent Cloud [Flink private networking documentation](https://docs.confluent.io/cloud/current/flink/concepts/flink-private-networking.html) for more information on composing your endpoint URL.

Symptoms of using the public endpoint when private networking is required include:

- HTTP 429-related exceptions raised when submitting statements querying tables whose backing Kafka topics / clusters are configured for private networking only.
- Empty or surprisingly missing results when querying `INFORMATION_SCHEMA` or `SHOW TABLES`, due to silent filtering of private-networking-only tables/topics when querying the system catalog.

## Development

### Setup

```bash
# Clone repository
git clone <repository-url>
cd confluent-sql

# Install uv if needed
pip install uv

# Install dependencies
uv sync

# Install in development mode
uv pip install -e .
```

### Running Tests

Set required environment variables for integration tests.
If any of the variables is not set, integration tests will be skipped.

```bash
export CONFLUENT_ORG_ID="org-123456" # Optional if using a Global key that can see exactly one org.
export CONFLUENT_ENV_ID="env-123456"
export CONFLUENT_CLOUD_PROVIDER="aws"
export CONFLUENT_CLOUD_REGION="us-east-2"
export CONFLUENT_FLINK_API_KEY="your-key" # Flink Region API key for the above cloud/region ...
export CONFLUENT_FLINK_API_SECRET="your-secret" # and associated secret.
# Alternatively, a "Global" Confluent Cloud API key (used in preference to the Flink pair if both
# are set): export CONFLUENT_GLOBAL_API_KEY / CONFLUENT_GLOBAL_API_SECRET instead. With a Global
# key, CONFLUENT_ORG_ID may be omitted -- the integration suite infers it, same as connect() does.
export CONFLUENT_TEST_DBNAME="test-db" # A database/kafka cluster name within the above cloud/region.
export CONFLUENT_COMPUTE_POOL_ID="lfcp-789012" # Optional. If set, the integration suite runs against this pool; if unset, the suite runs against the environment's default pool. The driver treats it as optional at connect() either way.
```

Run tests:

```bash
uv run pytest
```

#### OAuth tests

Every OAuth test (unit and integration) carries the `oauth` pytest marker. The OAuth *integration* tests open your browser for a real Confluent Cloud sign-in, so they are opt-in: they skip unless `RUN_OAUTH_TESTS` is set (they also need `CONFLUENT_ENV_ID`, `CONFLUENT_CLOUD_PROVIDER` and `CONFLUENT_CLOUD_REGION`; some need `CONFLUENT_TEST_DBNAME`). A plain `uv run pytest` therefore runs the OAuth unit tests only.

```bash
# Fast, browser-free OAuth unit tests only
uv run pytest -m "oauth and unit"

# The browser-driven OAuth integration tests only
RUN_OAUTH_TESTS=1 uv run pytest -n0 -m "oauth and integration"

# Every OAuth test, unit and integration
RUN_OAUTH_TESTS=1 uv run pytest -n0 -m oauth tests
```

`-n0` is required for any run that includes the integration tests: the loopback callback port is fixed, so parallel workers would collide (and open several browsers at once).

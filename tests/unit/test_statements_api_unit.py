"""Unit tests for `StatementsApi`: the Flink gateway's statements resource, with no `Connection`.

The API is driven through a fake `Requester` that serves canned `httpx.Response`s and runs the real
status mapping (`apply_status_policy`), so the 404-to-exception wiring is exercised, not mocked.
"""

from __future__ import annotations

import json
from collections import deque
from typing import Any

import httpx
import pytest

from confluent_sql import (
    InterfaceError,
    OperationalError,
    ResultsNotReadyError,
    StatementDeletedError,
    StatementNotFoundError,
)
from confluent_sql.context import BACKGROUND, Context
from confluent_sql.exceptions import RequestTimeoutError
from confluent_sql.service_client import apply_status_policy
from confluent_sql.statement import Op, Statement
from confluent_sql.statements_api import StatementsApi, build_statement_payload
from confluent_sql.types import RowTypeRegistry
from tests.unit.conftest import StatementResponseFactory

ORG_ID = "org-1"
ENV_ID = "env-1"
POOL_ID = "lfcp-default"


def _response(status: int = 200, body: Any = None) -> httpx.Response:
    return httpx.Response(
        status, json=body if body is not None else {}, request=httpx.Request("GET", "https://x/y")
    )


class FakeRequester:
    """A `Requester` serving queued responses in order and recording what it was asked."""

    def __init__(self, *responses: httpx.Response) -> None:
        self.responses = deque(responses)
        self.calls: list[dict[str, Any]] = []

    def __call__(
        self,
        url: str,
        method: str = "GET",
        raise_for_status: bool = True,
        *,
        status_exceptions=None,
        error_prefix=None,
        ctx: Context = BACKGROUND,
        **kwargs: Any,
    ) -> httpx.Response:
        # `params` is copied: a paging caller mutates one dict across requests.
        if "params" in kwargs:
            kwargs["params"] = dict(kwargs["params"])
        self.calls.append({"url": url, "method": method, "ctx": ctx, **kwargs})
        response = self.responses.popleft()
        if raise_for_status:
            apply_status_policy(response, status_exceptions, error_prefix)
        return response

    @property
    def last(self) -> dict[str, Any]:
        return self.calls[-1]


def _api(
    request: FakeRequester,
    *,
    default_pool: str | None = POOL_ID,
    registry: RowTypeRegistry | None = None,
) -> StatementsApi:
    return StatementsApi(
        request,
        organization_id=ORG_ID,
        environment_id=ENV_ID,
        default_compute_pool_id=lambda: default_pool,
        row_type_registry=registry or RowTypeRegistry(),
    )


class TestBuildStatementPayload:
    """The create-statement body is built by a pure function: no requester, no connection."""

    @staticmethod
    def _build(**overrides: Any) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "name": "my-stmt",
            "organization_id": ORG_ID,
            "environment_id": ENV_ID,
            "statement": "SELECT 1",
            "properties": {"sql.k": "v"},
            "compute_pool_id": POOL_ID,
            "labels": None,
        }
        kwargs.update(overrides)
        return build_statement_payload(**kwargs)

    def test_full_payload(self):
        assert self._build(labels=["daily"]) == {
            "name": "my-stmt",
            "organization_id": ORG_ID,
            "environment_id": ENV_ID,
            "spec": {
                "statement": "SELECT 1",
                "properties": {"sql.k": "v"},
                "stopped": False,
                "compute_pool_id": POOL_ID,
            },
            "metadata": {"labels": {"user.confluent.io/daily": "true"}},
        }

    def test_no_pool_omits_the_key(self):
        assert "compute_pool_id" not in self._build(compute_pool_id=None)["spec"]

    @pytest.mark.parametrize("labels", [None, []])
    def test_no_labels_omits_metadata(self, labels: list[str] | None):
        assert "metadata" not in self._build(labels=labels)

    @pytest.mark.parametrize(
        ("labels", "match"),
        [
            ("not-a-list", "statement_labels must be a list of strings"),
            (["ok", 3], "All statement labels must be strings"),
        ],
    )
    def test_bad_labels_raise(self, labels: Any, match: str):
        with pytest.raises(InterfaceError, match=match):
            self._build(labels=labels)

    def test_does_not_alias_the_callers_properties(self):
        properties = {"sql.k": "v"}
        payload = self._build(properties=properties)
        payload["spec"]["properties"]["sql.other"] = "x"

        assert properties == {"sql.k": "v"}


class TestExecute:
    def test_posts_the_expected_payload(self, statement_response_factory: StatementResponseFactory):
        request = FakeRequester(_response(201, statement_response_factory()))
        statement = _api(request).execute(
            "SELECT 1", {"sql.k": "v"}, name="my-stmt", labels=["daily"]
        )

        assert isinstance(statement, Statement)
        assert (request.last["url"], request.last["method"]) == ("/statements", "POST")
        assert request.last["json"] == {
            "name": "my-stmt",
            "organization_id": ORG_ID,
            "environment_id": ENV_ID,
            "spec": {
                "statement": "SELECT 1",
                "properties": {"sql.k": "v"},
                "stopped": False,
                "compute_pool_id": POOL_ID,
            },
            "metadata": {"labels": {"user.confluent.io/daily": "true"}},
        }

    def test_generates_a_name_and_omits_metadata_without_labels(
        self, statement_response_factory: StatementResponseFactory
    ):
        request = FakeRequester(_response(201, statement_response_factory()))
        _api(request).execute("SELECT 1", {})

        payload = request.last["json"]
        assert payload["name"].startswith("dbapi-")
        assert "metadata" not in payload

    @pytest.mark.parametrize(
        ("default_pool", "per_call", "expected"),
        [
            (POOL_ID, None, POOL_ID),
            (POOL_ID, "lfcp-other", "lfcp-other"),
            # "" means "unspecified", matching connect()'s treatment of ""
            (POOL_ID, "", POOL_ID),
            (None, "lfcp-other", "lfcp-other"),
            (None, None, None),
        ],
    )
    def test_compute_pool_resolution(
        self,
        statement_response_factory: StatementResponseFactory,
        default_pool: str | None,
        per_call: str | None,
        expected: str | None,
    ):
        request = FakeRequester(_response(201, statement_response_factory()))
        _api(request, default_pool=default_pool).execute("SELECT 1", {}, compute_pool_id=per_call)

        spec = request.last["json"]["spec"]
        if expected is None:
            assert "compute_pool_id" not in spec  # Flink picks the env+region default pool
        else:
            assert spec["compute_pool_id"] == expected

    def test_default_pool_is_read_on_each_call(
        self, statement_response_factory: StatementResponseFactory
    ):
        """`Connection.compute_pool_id` is a public mutable attribute; a later change must show."""
        pools = ["lfcp-a", "lfcp-b"]
        request = FakeRequester(
            _response(201, statement_response_factory()),
            _response(201, statement_response_factory()),
        )
        api = StatementsApi(
            request,
            organization_id=ORG_ID,
            environment_id=ENV_ID,
            default_compute_pool_id=lambda: pools.pop(0),
            row_type_registry=RowTypeRegistry(),
        )
        api.execute("SELECT 1", {})
        api.execute("SELECT 1", {})

        assert [c["json"]["spec"]["compute_pool_id"] for c in request.calls] == ["lfcp-a", "lfcp-b"]

    @pytest.mark.parametrize(
        ("labels", "expected"),
        [
            (["a"], {"user.confluent.io/a": "true"}),
            (["user.confluent.io/a"], {"user.confluent.io/a": "true"}),  # prefix not doubled
            (["a", "b"], {"user.confluent.io/a": "true", "user.confluent.io/b": "true"}),
        ],
    )
    def test_labels_get_the_mandatory_prefix(
        self,
        statement_response_factory: StatementResponseFactory,
        labels: list[str],
        expected: dict[str, str],
    ):
        request = FakeRequester(_response(201, statement_response_factory()))
        _api(request).execute("SELECT 1", {}, labels=labels)

        assert request.last["json"]["metadata"] == {"labels": expected}

    def test_empty_label_list_means_no_labels(
        self, statement_response_factory: StatementResponseFactory
    ):
        request = FakeRequester(_response(201, statement_response_factory()))
        _api(request).execute("SELECT 1", {}, labels=[])

        assert "metadata" not in request.last["json"]

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({"labels": "not-a-list"}, "statement_labels must be a list of strings"),
            ({"labels": ["ok", 3]}, "All statement labels must be strings"),
            ({"compute_pool_id": 7}, "compute_pool_id must be a string"),
        ],
    )
    def test_invalid_arguments_raise_before_any_request(self, kwargs: dict, match: str):
        request = FakeRequester()
        with pytest.raises(InterfaceError, match=match):
            _api(request).execute("SELECT 1", {}, **kwargs)
        assert request.calls == []

    def test_statement_carries_the_given_row_type_registry(
        self, statement_response_factory: StatementResponseFactory
    ):
        registry = RowTypeRegistry()
        request = FakeRequester(_response(201, statement_response_factory()))

        assert (
            _api(request, registry=registry).execute("SELECT 1", {}).row_type_registry is registry
        )


class TestGet:
    def test_gets_and_parses_the_statement(
        self, statement_response_factory: StatementResponseFactory
    ):
        request = FakeRequester(_response(200, statement_response_factory(name="s1")))
        statement = _api(request).get("s1")

        assert statement.name == "s1"
        assert (request.last["url"], request.last["method"]) == ("/statements/s1", "GET")

    def test_accepts_a_statement_object(self, statement_response_factory: StatementResponseFactory):
        body = statement_response_factory(name="s1")
        request = FakeRequester(_response(200, body))
        api = _api(request)
        existing = Statement.from_response(RowTypeRegistry(), body)

        assert api.get(existing).name == "s1"
        assert request.last["url"] == "/statements/s1"

    def test_forwards_the_waits_context(self, statement_response_factory: StatementResponseFactory):
        request = FakeRequester(_response(200, statement_response_factory()))
        ctx = BACKGROUND.with_timeout(5)
        _api(request).get("s1", ctx=ctx)

        assert request.last["ctx"] is ctx

    def test_404_raises_statement_not_found_naming_the_statement(self):
        request = FakeRequester(_response(404, {"errors": [{"detail": "nope"}]}))

        with pytest.raises(StatementNotFoundError) as exc_info:
            _api(request).get("ghost")

        assert exc_info.value.statement_name == "ghost"
        assert "ghost" in str(exc_info.value)
        assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    def test_other_errors_are_operational_not_not_found(self):
        request = FakeRequester(_response(500, {"errors": [{"detail": "boom"}]}))

        with pytest.raises(OperationalError, match="500") as exc_info:
            _api(request).get("s1")

        assert not isinstance(exc_info.value, StatementNotFoundError)

    def test_rejects_other_types(self):
        with pytest.raises(TypeError, match="by name or Statement object"):
            _api(FakeRequester()).get(42)  # type: ignore[arg-type]


class TestDelete:
    def test_sends_a_delete(self):
        request = FakeRequester(_response(202))
        _api(request).delete("s1")

        assert (request.last["url"], request.last["method"]) == ("/statements/s1", "DELETE")

    def test_forwards_the_callers_context(self):
        request = FakeRequester(_response(202))
        ctx = BACKGROUND.without_interactive_reauth()
        _api(request).delete("s1", ctx=ctx)

        assert request.last["ctx"] is ctx

    def test_404_is_success(self):
        _api(FakeRequester(_response(404))).delete("already-gone")

    def test_other_errors_raise(self):
        with pytest.raises(OperationalError, match="Error deleting statement"):
            _api(FakeRequester(_response(500, {"errors": [{"detail": "boom"}]}))).delete("s1")

    def test_marks_a_statement_object_deleted(
        self, statement_response_factory: StatementResponseFactory
    ):
        statement = Statement.from_response(RowTypeRegistry(), statement_response_factory())
        _api(FakeRequester(_response(202))).delete(statement)

        assert statement.is_deleted

    def test_an_already_deleted_statement_object_sends_nothing(
        self, statement_response_factory: StatementResponseFactory
    ):
        statement = Statement.from_response(RowTypeRegistry(), statement_response_factory())
        statement.set_deleted()
        request = FakeRequester()
        _api(request).delete(statement)

        assert request.calls == []

    def test_rejects_other_types(self):
        with pytest.raises(TypeError, match="Statement to delete must be specified"):
            _api(FakeRequester()).delete(42)  # type: ignore[arg-type]


class TestStop:
    def test_patches_spec_stopped_as_a_json_patch(
        self, statement_response_factory: StatementResponseFactory
    ):
        request = FakeRequester(_response(200, statement_response_factory(stopped=True)))
        _api(request).stop("s1", wait_for_stopped=False)

        assert (request.last["url"], request.last["method"]) == ("/statements/s1", "PATCH")
        assert json.loads(request.last["content"]) == [
            {"op": "replace", "path": "/spec/stopped", "value": True}
        ]
        assert request.last["headers"] == {"Content-Type": "application/json-patch+json"}

    def test_no_wait_returns_the_accepted_statement(
        self, statement_response_factory: StatementResponseFactory
    ):
        request = FakeRequester(
            _response(200, statement_response_factory(phase="RUNNING", stopped=True))
        )
        statement = _api(request).stop("s1", wait_for_stopped=False)

        assert statement.stop_requested
        assert statement.phase.value == "RUNNING"
        assert len(request.calls) == 1

    def test_404_raises_statement_not_found(self):
        with pytest.raises(StatementNotFoundError) as exc_info:
            _api(FakeRequester(_response(404))).stop("ghost", wait_for_stopped=False)

        assert exc_info.value.statement_name == "ghost"
        assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    def test_a_terminal_statement_object_sends_nothing(
        self, statement_response_factory: StatementResponseFactory
    ):
        statement = Statement.from_response(
            RowTypeRegistry(), statement_response_factory(phase="COMPLETED")
        )
        request = FakeRequester()

        assert _api(request).stop(statement) is statement
        assert request.calls == []

    def test_blocking_returns_at_once_when_the_patch_response_is_already_terminal(
        self, statement_response_factory: StatementResponseFactory
    ):
        request = FakeRequester(
            _response(200, statement_response_factory(phase="STOPPED", stopped=True))
        )

        assert _api(request).stop("s1").phase.value == "STOPPED"
        assert len(request.calls) == 1  # no polling GET

    def test_blocking_polls_until_terminal(
        self, mocker, statement_response_factory: StatementResponseFactory
    ):
        mocker.patch("confluent_sql.polling.sleep_with_backoff", return_value=iter([None] * 3))
        request = FakeRequester(
            _response(200, statement_response_factory(phase="RUNNING", stopped=True)),
            _response(200, statement_response_factory(phase="STOPPING", stopped=True)),
            _response(200, statement_response_factory(phase="STOPPED", stopped=True)),
        )

        assert _api(request).stop("s1").phase.value == "STOPPED"
        assert [c["method"] for c in request.calls] == ["PATCH", "GET", "GET"]

    def test_blocking_survives_a_timed_out_poll(
        self, mocker, statement_response_factory: StatementResponseFactory
    ):
        """One slow poll is 'no news yet' (#236), not a failure."""
        mocker.patch("confluent_sql.polling.sleep_with_backoff", return_value=iter([None] * 3))
        stopped = statement_response_factory(phase="STOPPED", stopped=True)
        request = FakeRequester(
            _response(200, statement_response_factory(phase="RUNNING", stopped=True)),
            _response(200, stopped),
        )
        real_call = request.__call__
        timeouts = deque([RequestTimeoutError("error sending request: ReadTimeout: slow")])

        def flaky(url, method="GET", *args, **kwargs):
            if method == "GET" and timeouts:
                raise timeouts.popleft()
            return real_call(url, method, *args, **kwargs)

        api = StatementsApi(
            flaky,  # type: ignore[arg-type]
            organization_id=ORG_ID,
            environment_id=ENV_ID,
            default_compute_pool_id=lambda: None,
            row_type_registry=RowTypeRegistry(),
        )

        assert api.stop("s1").phase.value == "STOPPED"

    def test_blocking_raises_when_the_statement_fails_while_stopping(
        self, mocker, statement_response_factory: StatementResponseFactory
    ):
        mocker.patch("confluent_sql.polling.sleep_with_backoff", return_value=iter([None] * 2))
        request = FakeRequester(
            _response(200, statement_response_factory(phase="RUNNING", stopped=True)),
            _response(
                200,
                statement_response_factory(phase="FAILED", status_detail="kaboom", stopped=True),
            ),
        )

        with pytest.raises(OperationalError, match="transitioned to FAILED while stopping: kaboom"):
            _api(request).stop("s1")

    def test_blocking_times_out(self, mocker, statement_response_factory: StatementResponseFactory):
        mocker.patch("confluent_sql.polling.sleep_with_backoff", return_value=iter([]))
        request = FakeRequester(
            _response(200, statement_response_factory(phase="RUNNING", stopped=True))
        )

        with pytest.raises(OperationalError, match="did not reach STOPPED within 1 seconds"):
            _api(request).stop("s1", timeout=1)

    def test_rejects_other_types(self):
        with pytest.raises(TypeError, match="Statement to stop must be specified"):
            _api(FakeRequester()).stop(42)  # type: ignore[arg-type]


class TestList:
    @staticmethod
    def _page(
        factory: StatementResponseFactory, *names: str, next_url: str | None = None
    ) -> httpx.Response:
        body: dict[str, Any] = {"data": [factory(name=n) for n in names], "metadata": {}}
        if next_url:
            body["metadata"]["next"] = next_url
        return _response(200, body)

    def test_unfiltered_list_sends_only_the_page_size(
        self, statement_response_factory: StatementResponseFactory
    ):
        request = FakeRequester(self._page(statement_response_factory, "a", "b"))
        statements = _api(request).list()

        assert [s.name for s in statements] == ["a", "b"]
        assert request.last["params"] == {"page_size": 100}

    @pytest.mark.parametrize("label", ["batch", "user.confluent.io/batch"])
    def test_label_filter_becomes_a_full_key_selector(
        self, statement_response_factory: StatementResponseFactory, label: str
    ):
        request = FakeRequester(self._page(statement_response_factory))
        _api(request).list(label=label)

        assert request.last["params"]["label_selector"] == "user.confluent.io/batch=true"

    def test_name_filter_forces_time_ordering(
        self, statement_response_factory: StatementResponseFactory
    ):
        request = FakeRequester(self._page(statement_response_factory))
        _api(request).list(compute_pool_id="lfcp-1", name_contains="dbapi-", page_size=10)

        assert request.last["params"] == {
            "page_size": 10,
            "spec.compute_pool_id": "lfcp-1",
            "statement_name_search_query": "dbapi-",
            "time_ordered": "true",
        }

    def test_follows_next_page_tokens(self, statement_response_factory: StatementResponseFactory):
        request = FakeRequester(
            self._page(
                statement_response_factory,
                "a",
                next_url="https://flink/sql/v1/statements?page_token=tok2",
            ),
            self._page(statement_response_factory, "b"),
        )
        statements = _api(request).list()

        assert [s.name for s in statements] == ["a", "b"]
        assert [c["params"].get("page_token") for c in request.calls] == [None, "tok2"]


class TestLatestExceptionMessage:
    """The cause a FAILED statement's error names (#357): best effort, never raising."""

    @staticmethod
    def _exceptions(*entries: dict) -> httpx.Response:
        return _response(200, {"kind": "StatementExceptionList", "data": list(entries)})

    def test_reads_the_statements_exceptions_list(self):
        request = FakeRequester(
            self._exceptions(
                {"message": "Failed to parse number: Invalid character found.", "timestamp": "t"}
            )
        )
        message = _api(request).latest_exception_message("s1")

        assert request.last["url"] == "/statements/s1/exceptions"
        assert message == "Failed to parse number: Invalid character found."

    def test_picks_the_latest_by_timestamp(self):
        request = FakeRequester(
            self._exceptions(
                {"message": "older", "timestamp": "2026-12-21T17:27:50.401Z"},
                {"message": "newer", "timestamp": "2026-12-21T17:27:56.038Z"},
                {"message": "oldest", "timestamp": "2026-12-21T17:27:01.000Z"},
            )
        )

        assert _api(request).latest_exception_message("s1") == "newer"

    @pytest.mark.parametrize(
        "response",
        [
            _response(200, {"data": []}),  # live: validation and group-offsets failures
            _response(200, {"data": [{"name": "x"}]}),  # an entry without a message
            _response(200, {}),
            _response(500, {"errors": [{"detail": "kaboom"}]}),
            _response(404),
        ],
    )
    def test_none_when_there_is_nothing_to_say_or_the_read_fails(self, response):
        assert _api(FakeRequester(response)).latest_exception_message("s1") is None

    def test_forwards_the_context(self):
        request = FakeRequester(self._exceptions())
        _api(request).latest_exception_message("s1", ctx=BACKGROUND)

        assert request.last["ctx"] is BACKGROUND


class TestGetResultsPage:
    @staticmethod
    def _results(rows: list[dict], next_url: str | None = None) -> httpx.Response:
        body: dict[str, Any] = {"results": {"data": rows}, "metadata": {}}
        if next_url:
            body["metadata"]["next"] = next_url
        return _response(200, body)

    def test_fetches_the_statements_results_endpoint_by_default(self):
        request = FakeRequester(self._results([{"op": 0, "row": ["1"]}, {"row": ["2"]}]))
        rows, next_url = _api(request).get_results_page("s1", None)

        assert request.last["url"] == "/statements/s1/results"
        # 'op' may be omitted, in which case the row is an INSERT (0)
        assert [(r.op, r.row) for r in rows] == [(Op.INSERT, ["1"]), (Op.INSERT, ["2"])]
        assert next_url is None

    def test_follows_a_next_url_and_reports_the_one_after(self):
        request = FakeRequester(self._results([], next_url="https://flink/page3"))
        _, next_url = _api(request).get_results_page("s1", "https://flink/page2")

        assert request.last["url"] == "https://flink/page2"
        assert next_url == "https://flink/page3"

    def test_forwards_the_reads_context(self):
        request = FakeRequester(self._results([]))
        ctx = BACKGROUND
        _api(request).get_results_page("s1", None, ctx=ctx)

        assert request.last["ctx"] is ctx

    def test_404_means_the_statement_was_deleted(self):
        with pytest.raises(StatementDeletedError) as exc_info:
            _api(FakeRequester(_response(404))).get_results_page("s1", None)

        assert exc_info.value.statement_name == "s1"
        assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    @pytest.mark.parametrize(
        "body",
        [
            {"error": {"code": 404, "message": "gone"}},
            {"error": {"code": 400, "message": "statement not found"}},
        ],
    )
    def test_a_200_carrying_a_gone_payload_means_deleted(self, body: dict):
        with pytest.raises(StatementDeletedError):
            _api(FakeRequester(_response(200, body))).get_results_page("s1", None)

    @pytest.mark.parametrize(
        "body",
        [
            # What a statement failing at run time answers, live, even while its status still
            # says RUNNING; and what a just-deleted one answers for a moment (#357).
            {"results": {"data": None}, "metadata": {"next": "https://flink/p2"}},
            {"results": {}},  # no data at all
            {"results": None},  # a null results object is "no data" too, not a crash
        ],
    )
    def test_a_200_without_data_is_not_ready_not_deleted(self, body: dict):
        """Only the statement's status can say whether it failed, was deleted or is still on its
        way, so this is "not ready", for the reader to look into."""
        with pytest.raises(ResultsNotReadyError) as exc_info:
            _api(FakeRequester(_response(200, body))).get_results_page("s1", None)

        assert not isinstance(exc_info.value, StatementDeletedError)
        assert exc_info.value.statement_name == "s1"

    def test_a_409_not_ready_is_results_not_ready(self):
        """The live 409 for about the first second after submission (#357)."""
        body = {
            "errors": [
                {"id": "5ba4", "status": "409", "detail": "Results for Statement=s1 not ready"}
            ]
        }
        with pytest.raises(ResultsNotReadyError) as exc_info:
            _api(FakeRequester(_response(409, body))).get_results_page("s1", None)

        assert exc_info.value.statement_name == "s1"
        assert exc_info.value.http_status_code == 409
        assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    def test_an_unrelated_409_is_operational(self):
        body = {"errors": [{"status": "409", "detail": "Conflict: something else entirely"}]}
        with pytest.raises(OperationalError, match="something else entirely") as exc_info:
            _api(FakeRequester(_response(409, body))).get_results_page("s1", None)

        assert not isinstance(exc_info.value, ResultsNotReadyError)
        assert exc_info.value.http_status_code == 409

    def test_a_200_carrying_another_error_is_operational(self):
        body = {"error": {"code": 500, "message": "kaboom"}}
        with pytest.raises(OperationalError, match="Error fetching results"):
            _api(FakeRequester(_response(200, body))).get_results_page("s1", None)

    def test_other_http_errors_are_operational(self):
        with pytest.raises(OperationalError) as exc_info:
            _api(FakeRequester(_response(500, {"errors": [{"detail": "x"}]}))).get_results_page(
                "s1", None
            )

        assert not isinstance(exc_info.value, StatementDeletedError)

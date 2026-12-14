import asyncio
import base64
import json
import time
from collections.abc import Callable
from typing import Any

import httpx
import pyarrow as pa
import pytest
from pydantic import SecretStr

from ecoscope_earthranger_io_core.client import (
    _ERROR_BODY_MAX_CHARS,
    ERWarehouseClient,
)
from ecoscope_earthranger_io_core.query import (
    EventsQuery,
    PatrolTypeSchemaQuery,
    SubjectSubtypeSchemasQuery,
    SubjectTypesQuery,
)

DAS_PREFIX = "/api/datasets/v1.0"
STATUS_PATH = "/api/v1.0/status"
DWH_API_URL = "https://warehouse-api-dev-123.europe-west3.run.app"
# The only query params das forwards to the warehouse; it drops every other one.
DAS_FORWARDED_PARAMS = {
    "store_type",
    "schema",
    "batchsize",
    "format",
    "parse_detail_datetimes",
}
SINCE = "2024-01-01T00:00:00"
UNTIL = "2024-01-31T00:00:00"


def _stream_of(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def _arrow_stream() -> bytes:
    return _stream_of(pa.table({"id": pa.array(["a"], type=pa.string())}))


def _arrow_schema(name: str) -> bytes:
    struct = pa.struct([("weather", pa.string())])
    return pa.schema([(name, struct)]).serialize().to_pybytes()


def _ok_response(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if path.endswith("/subject_subtypes/search/schemas"):
        return httpx.Response(200, json=[])
    if request.url.params.get("format") == "json":
        return httpx.Response(200, json={"weather": "string"})
    if path.endswith("/search/segments/schema"):
        return httpx.Response(200, content=_arrow_schema("segment_details"))
    if path.endswith("/patrols/search/schema") or path.endswith(
        "/subject_subtypes/search/schema"
    ):
        return httpx.Response(200, content=_arrow_schema("type_details"))
    if path.endswith("/events/search/schema"):
        return httpx.Response(200, content=_arrow_schema("event_details"))
    return httpx.Response(200, content=_arrow_stream())


def _status_payload(
    datasets_api: bool | None, api_url: str | None = DWH_API_URL
) -> dict[str, Any]:
    data: dict[str, Any] = {}
    if datasets_api is not None:
        data["preview_features"] = {"datasets_api": datasets_api}
    if api_url is not None:
        data["dwh_settings"] = {"api_url": api_url}
    return {"data": data, "status": {"code": 200, "message": "OK"}}


class _Recorder:
    """Records warehouse reads and status calls apart, so read tests stay simple."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.status_requests: list[httpx.Request] = []
        self._respond: Callable[[httpx.Request], httpx.Response] = _ok_response
        self._status: Callable[[httpx.Request], httpx.Response] = (
            lambda request: httpx.Response(200, json=_status_payload(True))
        )

    def respond_with(self, fn: Callable[[httpx.Request], httpx.Response]) -> None:
        self._respond = fn

    def status_with(self, fn: Callable[[httpx.Request], httpx.Response]) -> None:
        self._status = fn

    def flag(self, datasets_api: bool | None, **kwargs: Any) -> None:
        payload = _status_payload(datasets_api, **kwargs)
        self.status_with(lambda request: httpx.Response(200, json=payload))

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == STATUS_PATH:
            self.status_requests.append(request)
            return self._status(request)
        self.requests.append(request)
        return self._respond(request)


@pytest.fixture
def id_tokens(monkeypatch) -> list[str]:
    """Stand in for google-auth so no Google credentials are needed."""
    audiences: list[str] = []

    def _fetch(self: ERWarehouseClient, audience: str) -> SecretStr:
        audiences.append(audience)
        return SecretStr("google-id-token")

    monkeypatch.setattr(ERWarehouseClient, "_get_id_token", _fetch)
    return audiences


@pytest.fixture
def wire(monkeypatch, id_tokens) -> _Recorder:
    """Route every httpx.AsyncClient the client builds through a mock transport.

    The status endpoint turns the das path on unless a test says otherwise.
    """
    recorder = _Recorder()
    real_async_client = httpx.AsyncClient

    def _factory(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        transport = httpx.MockTransport(recorder.handle)
        return real_async_client(*args, transport=transport, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", _factory)
    return recorder


def _client(server: str = "site-a.pamdas.org", **kwargs: Any) -> ERWarehouseClient:
    return ERWarehouseClient(server=server, token="er-token", **kwargs)


def _body(request: httpx.Request) -> dict[str, Any]:
    return json.loads(request.content)


# -------------------------------------------------------------------------
# Base URL
# -------------------------------------------------------------------------


@pytest.mark.parametrize("server", ["site-a.pamdas.org", "site-b.pamdas.org"])
def test_requests_go_to_the_das_proxy_of_the_clients_own_site(
    wire, server: str
) -> None:
    _client(server).get_event_types()

    (request,) = wire.requests
    assert request.url.scheme == "https"
    assert request.url.host == server
    assert request.url.path == f"{DAS_PREFIX}/event_types/search"


def test_warehouse_base_url_overrides_the_das_url_as_is(wire) -> None:
    _client(warehouse_base_url="http://localhost:8000/custom").get_event_types()

    (request,) = wire.requests
    assert str(request.url.copy_with(query=None)) == (
        "http://localhost:8000/custom/event_types/search"
    )


# -------------------------------------------------------------------------
# Auth
# -------------------------------------------------------------------------


def test_sends_the_er_token_as_bearer_and_nothing_else(wire, id_tokens) -> None:
    _client().get_subjectgroup_observations("Elephants", since=SINCE, until=UNTIL)

    (request,) = wire.requests
    assert request.headers["Authorization"] == "Bearer er-token"
    assert "X-EarthRanger-API-Token" not in request.headers
    assert id_tokens == []


def test_reads_the_status_once_per_query_without_auth(wire) -> None:
    client = _client()
    client.get_event_types()
    client.get_patrol_types()

    assert len(wire.requests) == 2
    for request in wire.requests:
        assert request.url.path.startswith(f"{DAS_PREFIX}/")
    assert len(wire.status_requests) == 2
    for request in wire.status_requests:
        assert request.method == "GET"
        assert str(request.url) == f"https://site-a.pamdas.org{STATUS_PATH}"
        assert "Authorization" not in request.headers
        assert "X-EarthRanger-API-Token" not in request.headers


# -------------------------------------------------------------------------
# The das routes
# -------------------------------------------------------------------------

_ROUTE_CALLS: dict[str, tuple[Callable[[ERWarehouseClient], Any], dict[str, Any]]] = {
    "observations/search/stream/arrow": (
        lambda c: c.get_subjectgroup_observations(
            "Elephants", since=SINCE, until=UNTIL
        ),
        {"subject_group_name": "Elephants", "range_start": SINCE},
    ),
    "patrols/search/stream/arrow": (
        lambda c: c.get_patrols_minimal(
            since=SINCE, until=UNTIL, patrol_type_value=["routine_patrol"]
        ),
        {"patrol_type_value": ["routine_patrol"], "include_events": False},
    ),
    "events/search/stream/arrow": (
        lambda c: c.get_events(since=SINCE, until=UNTIL, event_type=["fire"]),
        {"event_type": ["fire"], "range_end": UNTIL},
    ),
    "event_types/search": (lambda c: c.get_event_types(), {}),
    "patrol_types/search": (lambda c: c.get_patrol_types(), {}),
    "events/search/schema": (
        lambda c: c.get_event_schema("fire"),
        {"event_type": "fire"},
    ),
    "patrols/search/schema": (
        lambda c: c.get_patrol_schema("routine_patrol"),
        {"patrol_type_value": "routine_patrol"},
    ),
    "patrols/search/segments/schema": (lambda c: c.get_segment_schema(), {}),
    "subject_types/search": (
        lambda c: c.get_subject_types(),
        {"include_inactive": False, "include_subtypes": False},
    ),
    "subject_subtypes/search": (
        lambda c: c.get_subject_subtypes(subject_type=["wildlife"]),
        {"subject_type": ["wildlife"], "include_inactive": False},
    ),
    "subject_subtypes/search/schema": (
        lambda c: c.get_subject_subtype_schema("elephant"),
        {"subject_subtype": "elephant"},
    ),
    "subject_subtypes/search/schemas": (
        lambda c: c.get_subject_subtype_schemas(subject_type=["wildlife"]),
        {"subject_type": ["wildlife"], "include_inactive": False},
    ),
}


@pytest.mark.parametrize("route", list(_ROUTE_CALLS))
def test_each_read_posts_a_json_body_to_its_das_route(wire, route) -> None:
    call, expected_body = _ROUTE_CALLS[route]
    call(_client())

    (request,) = wire.requests
    assert request.method == "POST"
    assert request.url.path == f"{DAS_PREFIX}/{route}"
    assert request.headers["content-type"] == "application/json"
    body = _body(request)
    assert isinstance(body, dict)
    assert body.items() >= expected_body.items()
    assert "tenant_domain" not in body
    assert request.url.params.get("store_type") == "auto"
    assert set(request.url.params) <= DAS_FORWARDED_PARAMS


def test_tenant_domain_set_on_the_query_is_never_sent(wire) -> None:
    client = _client()
    asyncio.run(
        client._fetch_events_arrow(EventsQuery(tenant_domain="x", event_type=["fire"]))
    )
    asyncio.run(
        client._fetch_patrol_schema(
            PatrolTypeSchemaQuery(tenant_domain="x", patrol_type_value="p"),
            parse_detail_datetimes=False,
            fmt="arrow",
        )
    )
    asyncio.run(
        client._fetch_subject_subtype_schemas(
            SubjectSubtypeSchemasQuery(tenant_domain="x"),
            parse_detail_datetimes=False,
        )
    )

    assert len(wire.requests) == 3
    for request in wire.requests:
        body = _body(request)
        assert "tenant_domain" not in body
        assert body


def test_schema_options_travel_in_forwarded_query_params(wire) -> None:
    _client().get_patrol_schema(
        "routine_patrol",
        parse_detail_datetimes=True,
        format="json",
        query_engine="iceberg-dd",
    )

    (request,) = wire.requests
    assert dict(request.url.params) == {
        "store_type": "iceberg-dd",
        "format": "json",
        "parse_detail_datetimes": "true",
    }
    assert _body(request) == {"patrol_type_value": "routine_patrol"}


def test_patrol_ids_travel_in_the_body(wire) -> None:
    patrols = pa.table({"id": pa.array(["p1"], type=pa.string())})
    _client().get_patrol_observations(patrols)

    (request,) = wire.requests
    assert _body(request)["patrol_ids"] == ["p1"]
    assert set(request.url.params) <= DAS_FORWARDED_PARAMS


def test_reads_the_schema_route_responses(wire) -> None:
    schema = _client().get_segment_schema()

    assert schema.field("segment_details").type == pa.struct([("weather", pa.string())])


# -------------------------------------------------------------------------
# Error detail from das and from the warehouse
# -------------------------------------------------------------------------

_DAS_ERROR = {
    "status": {
        "code": 403,
        "message": "Forbidden",
        "detail": "You do not have permission to read this data.",
    }
}


@pytest.mark.parametrize(
    "status, payload, expected",
    [
        (403, _DAS_ERROR, "You do not have permission to read this data."),
        (
            404,
            {"status": {"code": 404, "message": "Not found", "detail": None}},
            "Not found",
        ),
        (422, {"detail": "Subject group 'x' not found."}, "Subject group 'x'"),
        (
            422,
            {"detail": [{"loc": ["body", "range_start"], "msg": "bad date"}]},
            "body.range_start: bad date",
        ),
    ],
)
def test_error_message_shows_the_detail(
    wire, status: int, payload: dict, expected: str
) -> None:
    wire.respond_with(lambda request: httpx.Response(status, json=payload))

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        _client().get_events(since=SINCE, until=UNTIL)

    assert exc_info.value.response.status_code == status
    assert expected in str(exc_info.value).splitlines()[0]


def test_schema_404_from_the_warehouse_raises_value_error(wire) -> None:
    wire.respond_with(
        lambda request: httpx.Response(
            404, json={"detail": "Patrol type 'x' not found for this tenant."}
        )
    )

    with pytest.raises(ValueError, match="Patrol type 'x' not found"):
        _client().get_patrol_schema("x")


@pytest.mark.parametrize("payload", [{"detail": None}, {"status": "error"}])
def test_error_message_falls_back_to_the_body_text(wire, payload: dict) -> None:
    wire.respond_with(lambda request: httpx.Response(400, json=payload))

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        _client().get_events(since=SINCE, until=UNTIL)

    response = exc_info.value.response
    assert response.status_code == 400
    assert response.text in str(exc_info.value).splitlines()[0]


def test_5xx_text_body_is_shown_truncated(wire) -> None:
    html = "<html><body>" + "x" * (2 * _ERROR_BODY_MAX_CHARS) + "</body></html>"
    wire.respond_with(
        lambda request: httpx.Response(
            502, text=html, headers={"content-type": "text/html"}
        )
    )

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        _client().get_events(since=SINCE, until=UNTIL)

    assert exc_info.value.response.status_code == 502
    first_line = str(exc_info.value).splitlines()[0]
    assert html[:_ERROR_BODY_MAX_CHARS] + "..." in first_line
    assert html[: _ERROR_BODY_MAX_CHARS + 1] not in first_line


def test_schema_404_for_a_missing_warehouse_route_raises_http_status_error(
    wire,
) -> None:
    wire.respond_with(lambda request: httpx.Response(404, json={"detail": "Not Found"}))

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        _client().get_patrol_schema("x")

    assert exc_info.value.response.status_code == 404


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.get_event_schema("x"),
        lambda c: c.get_segment_schema(),
    ],
    ids=["event_schema", "segment_schema"],
)
def test_schema_404_without_a_not_found_hint_raises_http_status_error(
    wire, call: Callable[[ERWarehouseClient], Any]
) -> None:
    wire.respond_with(
        lambda request: httpx.Response(
            404, json={"detail": "Event type 'x' not found for this tenant."}
        )
    )

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        call(_client())

    assert exc_info.value.response.status_code == 404
    assert "not found for this tenant" in str(exc_info.value).splitlines()[0]


def test_schema_404_from_das_raises_http_status_error(wire) -> None:
    wire.respond_with(
        lambda request: httpx.Response(
            404,
            json={"status": {"code": 404, "message": "Not found", "detail": None}},
        )
    )

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        _client().get_patrol_schema("x")

    assert exc_info.value.response.status_code == 404


def test_token_stays_out_of_repr_and_errors(wire) -> None:
    client = _client()
    wire.respond_with(
        lambda request: httpx.Response(403, json={"detail": "Forbidden."})
    )

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        client.get_events(since=SINCE, until=UNTIL)

    assert "er-token" not in repr(client)
    assert "er-token" not in str(exc_info.value)


# -------------------------------------------------------------------------
# Subject types, sub-types and sub-type schemas
# -------------------------------------------------------------------------


def test_get_subject_types_sends_filters_and_returns_every_column(wire) -> None:
    subtype = pa.struct([("value", pa.string()), ("display", pa.string())])
    table = pa.table(
        {
            "id": pa.array(["t1"], type=pa.string()),
            "value": pa.array(["wildlife"], type=pa.string()),
            "subtypes": pa.array(
                [[{"value": "elephant", "display": "Elephant"}]],
                type=pa.list_(subtype),
            ),
            "future_column": pa.array([1], type=pa.int64()),
        }
    )
    wire.respond_with(lambda request: httpx.Response(200, content=_stream_of(table)))

    result = _client().get_subject_types(
        include_inactive=True, include_subtypes=True, query_engine="iceberg-dd"
    )

    (request,) = wire.requests
    assert request.url.path == f"{DAS_PREFIX}/subject_types/search"
    assert _body(request) == {"include_inactive": True, "include_subtypes": True}
    assert dict(request.url.params) == {"store_type": "iceberg-dd"}
    assert request.headers["Authorization"] == "Bearer er-token"
    assert result.equals(table)
    assert result.column("subtypes").to_pylist() == [
        [{"value": "elephant", "display": "Elephant"}]
    ]


def test_get_subject_subtypes_sends_filters_and_returns_every_column(wire) -> None:
    table = pa.table(
        {
            "value": pa.array(["elephant"], type=pa.string()),
            "subject_type": pa.array(["wildlife"], type=pa.string()),
            "future_column": pa.array(["x"], type=pa.string()),
        }
    )
    wire.respond_with(lambda request: httpx.Response(200, content=_stream_of(table)))

    result = _client().get_subject_subtypes(
        subject_type=["wildlife", "person"], include_inactive=True
    )

    (request,) = wire.requests
    assert request.url.path == f"{DAS_PREFIX}/subject_subtypes/search"
    assert _body(request) == {
        "subject_type": ["wildlife", "person"],
        "include_inactive": True,
    }
    assert dict(request.url.params) == {"store_type": "auto"}
    assert request.headers["Authorization"] == "Bearer er-token"
    assert result.equals(table)


def test_get_subject_subtypes_omits_an_unset_type_filter(wire) -> None:
    _client().get_subject_subtypes()

    (request,) = wire.requests
    assert _body(request) == {"include_inactive": False}


def test_get_subject_subtype_schema_arrow(wire) -> None:
    schema = _client().get_subject_subtype_schema("elephant")

    (request,) = wire.requests
    assert request.url.path == f"{DAS_PREFIX}/subject_subtypes/search/schema"
    assert _body(request) == {"subject_subtype": "elephant"}
    assert dict(request.url.params) == {"store_type": "auto", "format": "arrow"}
    assert request.headers["Authorization"] == "Bearer er-token"
    assert schema.field("type_details").type == pa.struct([("weather", pa.string())])


def test_get_subject_subtype_schema_json_with_parsed_datetimes(wire) -> None:
    mapping = _client().get_subject_subtype_schema(
        "elephant", parse_detail_datetimes=True, format="json"
    )

    (request,) = wire.requests
    assert dict(request.url.params) == {
        "store_type": "auto",
        "format": "json",
        "parse_detail_datetimes": "true",
    }
    assert mapping == {"weather": "string"}


def test_subject_subtype_schema_404_from_the_warehouse_raises_value_error(
    wire,
) -> None:
    wire.respond_with(
        lambda request: httpx.Response(
            404,
            json={"detail": "Subject sub-type 'x' not found for this tenant."},
        )
    )

    with pytest.raises(ValueError, match="Subject sub-type 'x' not found"):
        _client().get_subject_subtype_schema("x")


@pytest.mark.parametrize(
    "payload",
    [
        {"status": {"code": 404, "message": "Not found", "detail": None}},
        {"detail": "Not Found"},
    ],
    ids=["das", "missing_route"],
)
def test_subject_subtype_schema_route_404_raises_http_status_error(
    wire, payload: dict
) -> None:
    wire.respond_with(lambda request: httpx.Response(404, json=payload))

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        _client().get_subject_subtype_schema("x")

    assert exc_info.value.response.status_code == 404


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.get_subject_types(),
        lambda c: c.get_subject_subtypes(),
        lambda c: c.get_subject_subtype_schema("x"),
        lambda c: c.get_subject_subtype_schemas(),
    ],
    ids=["types", "subtypes", "schema", "schemas"],
)
def test_subject_type_reads_surface_a_403_as_http_status_error(
    wire, call: Callable[[ERWarehouseClient], Any]
) -> None:
    wire.respond_with(lambda request: httpx.Response(403, json=_DAS_ERROR))

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        call(_client())

    assert exc_info.value.response.status_code == 403
    assert "You do not have permission" in str(exc_info.value).splitlines()[0]


def test_get_subject_subtype_schemas_returns_the_list_unchanged(wire) -> None:
    payload = [
        {
            "value": "elephant",
            "display": "Elephant",
            "subject_type": "wildlife",
            "schema": {"collar_id": "string"},
            "future_key": 1,
        },
        {
            "value": "ranger",
            "display": "Ranger",
            "subject_type": "person",
            "schema": {},
        },
    ]
    wire.respond_with(lambda request: httpx.Response(200, json=payload))

    result = _client().get_subject_subtype_schemas(
        subject_type=["wildlife", "person"],
        include_inactive=True,
        parse_detail_datetimes=True,
        query_engine="iceberg-dd",
    )

    (request,) = wire.requests
    assert request.url.path == f"{DAS_PREFIX}/subject_subtypes/search/schemas"
    assert _body(request) == {
        "subject_type": ["wildlife", "person"],
        "include_inactive": True,
    }
    assert dict(request.url.params) == {
        "store_type": "iceberg-dd",
        "parse_detail_datetimes": "true",
    }
    assert request.headers["Authorization"] == "Bearer er-token"
    assert result == payload


def test_get_subject_subtype_schemas_sends_no_unset_options(wire) -> None:
    assert _client().get_subject_subtype_schemas() == []

    (request,) = wire.requests
    assert _body(request) == {"include_inactive": False}
    assert dict(request.url.params) == {"store_type": "auto"}


_SUBJECT_ROUTES = [r for r in _ROUTE_CALLS if r.startswith("subject_")]


@pytest.mark.parametrize("route", _SUBJECT_ROUTES)
def test_subject_reads_use_the_client_query_engine_by_default(wire, route) -> None:
    call, _ = _ROUTE_CALLS[route]
    call(_client(query_engine="iceberg-dd"))

    (request,) = wire.requests
    assert request.url.params.get("store_type") == "iceberg-dd"


def test_get_subject_subtype_schemas_rejects_a_non_list_response(wire) -> None:
    wire.respond_with(lambda request: httpx.Response(200, json={"detail": "x"}))

    with pytest.raises(ValueError, match="Expected a JSON list"):
        _client().get_subject_subtype_schemas()


# -------------------------------------------------------------------------
# Read path picked by the datasets_api preview flag
# -------------------------------------------------------------------------


@pytest.mark.parametrize("route", list(_ROUTE_CALLS))
def test_flag_off_posts_to_the_warehouse_directly(wire, id_tokens, route) -> None:
    wire.flag(False)
    call, expected_body = _ROUTE_CALLS[route]
    call(_client())

    (request,) = wire.requests
    assert request.method == "POST"
    assert str(request.url.copy_with(query=None)) == f"{DWH_API_URL}/{route}"
    assert request.headers["X-EarthRanger-API-Token"] == "er-token"
    assert request.headers["Authorization"] == "Bearer google-id-token"
    body = _body(request)
    assert body.items() >= expected_body.items()
    assert body["tenant_domain"] == "site-a.pamdas.org"
    assert "grants" not in body
    assert request.url.params.get("store_type") == "auto"
    assert id_tokens == ["warehouse-api-dev-123.europe-west3.run.app"]


@pytest.mark.parametrize(
    "payload",
    [
        _status_payload(None),
        {"data": {"preview_features": {}, "dwh_settings": {"api_url": DWH_API_URL}}},
        {"data": {"preview_features": None, "dwh_settings": {"api_url": DWH_API_URL}}},
    ],
    ids=["no_preview_features", "flag_missing", "preview_features_null"],
)
def test_missing_flag_reads_directly(wire, payload: dict) -> None:
    wire.status_with(lambda request: httpx.Response(200, json=payload))
    _client().get_event_types()

    (request,) = wire.requests
    assert request.url.host == "warehouse-api-dev-123.europe-west3.run.app"
    assert request.headers["X-EarthRanger-API-Token"] == "er-token"
    assert _body(request) == {"tenant_domain": "site-a.pamdas.org"}


def test_direct_path_scopes_each_client_to_its_own_site(wire) -> None:
    wire.flag(False)
    _client("site-a.pamdas.org").get_event_types()
    _client("site-b.pamdas.org").get_event_types()

    request_a, request_b = wire.requests
    assert _body(request_a) == {"tenant_domain": "site-a.pamdas.org"}
    assert _body(request_b) == {"tenant_domain": "site-b.pamdas.org"}
    status_a, status_b = wire.status_requests
    assert status_a.url.host == "site-a.pamdas.org"
    assert status_b.url.host == "site-b.pamdas.org"


def test_flag_on_reads_through_das_without_tenant(wire) -> None:
    wire.flag(True)
    _client().get_events(since=SINCE, until=UNTIL, event_type=["fire"])

    (request,) = wire.requests
    assert request.url.host == "site-a.pamdas.org"
    assert request.url.path == f"{DAS_PREFIX}/events/search/stream/arrow"
    assert "tenant_domain" not in _body(request)


def test_flag_flip_applies_to_the_next_query_on_the_same_client(wire) -> None:
    client = _client()
    wire.flag(True)
    client.get_event_types()
    wire.flag(False)
    client.get_event_types()
    wire.flag(True)
    client.get_event_types()

    das, direct, das_again = wire.requests
    assert das.url.host == das_again.url.host == "site-a.pamdas.org"
    assert das.headers["Authorization"] == "Bearer er-token"
    assert "tenant_domain" not in _body(das_again)
    assert direct.url.host == "warehouse-api-dev-123.europe-west3.run.app"
    assert direct.headers["Authorization"] == "Bearer google-id-token"
    assert _body(direct) == {"tenant_domain": "site-a.pamdas.org"}
    assert len(wire.status_requests) == 3


def test_tenant_domain_set_on_the_query_is_replaced_on_the_direct_path(wire) -> None:
    wire.flag(False)
    asyncio.run(
        _client()._fetch_events_arrow(
            EventsQuery(tenant_domain="other-site.pamdas.org", event_type=["fire"])
        )
    )

    (request,) = wire.requests
    assert _body(request)["tenant_domain"] == "site-a.pamdas.org"


@pytest.mark.parametrize("flag", [True, False])
def test_warehouse_base_url_overrides_the_flagged_path(
    wire, id_tokens, flag: bool
) -> None:
    wire.flag(flag)
    _client(warehouse_base_url="http://localhost:8000/custom").get_event_types()

    (request,) = wire.requests
    assert str(request.url.copy_with(query=None)) == (
        "http://localhost:8000/custom/event_types/search"
    )
    assert len(wire.status_requests) == 1
    if flag:
        assert request.headers["Authorization"] == "Bearer er-token"
        assert "tenant_domain" not in _body(request)
        assert id_tokens == []
    else:
        assert request.headers["X-EarthRanger-API-Token"] == "er-token"
        assert request.headers["Authorization"] == "Bearer google-id-token"
        assert _body(request) == {"tenant_domain": "site-a.pamdas.org"}
        assert id_tokens == ["localhost"]


def test_status_http_error_raises_with_detail(wire) -> None:
    wire.status_with(
        lambda request: httpx.Response(
            503, json={"detail": "Service temporarily unavailable."}
        )
    )

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        _client().get_event_types()

    assert exc_info.value.response.status_code == 503
    assert "Service temporarily unavailable." in str(exc_info.value)
    assert STATUS_PATH in str(exc_info.value)
    assert wire.requests == []


def test_status_network_error_raises_connection_error(wire) -> None:
    def _fail(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    wire.status_with(_fail)

    with pytest.raises(ConnectionError, match="status endpoint .*connection refused"):
        _client().get_event_types()
    assert wire.requests == []


@pytest.mark.parametrize(
    "payload, error, match",
    [
        ({"data": {}}, KeyError, "missing 'data.dwh_settings.api_url'"),
        ({"data": {"dwh_settings": {}}}, KeyError, "missing"),
        ({}, KeyError, "missing"),
        (_status_payload(False, api_url=""), ValueError, "empty"),
    ],
    ids=["no_dwh_settings", "no_api_url", "no_data", "empty_api_url"],
)
def test_flag_off_without_api_url_raises(
    wire, payload: dict, error: type[Exception], match: str
) -> None:
    wire.status_with(lambda request: httpx.Response(200, json=payload))

    with pytest.raises(error, match=match):
        _client().get_event_types()
    assert wire.requests == []


def test_flag_on_does_not_need_api_url(wire) -> None:
    wire.flag(True, api_url=None)
    _client().get_event_types()

    (request,) = wire.requests
    assert request.url.path == f"{DAS_PREFIX}/event_types/search"


def test_flag_off_rejects_a_base_url_without_hostname(wire) -> None:
    wire.flag(False)

    with pytest.raises(ValueError, match="Could not extract a valid hostname"):
        _client(warehouse_base_url="not-a-url").get_event_types()


def test_direct_schema_404_from_the_warehouse_raises_value_error(wire) -> None:
    wire.flag(False)
    wire.respond_with(
        lambda request: httpx.Response(
            404, json={"detail": "Patrol type 'x' not found for this tenant."}
        )
    )

    with pytest.raises(ValueError, match="Patrol type 'x' not found"):
        _client().get_patrol_schema("x")


def test_direct_schema_404_for_a_missing_route_raises_http_status_error(
    wire,
) -> None:
    wire.flag(False)
    wire.respond_with(lambda request: httpx.Response(404, json={"detail": "Not Found"}))

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        _client().get_patrol_schema("x")
    assert exc_info.value.response.status_code == 404


def test_direct_subject_subtype_schema_404_raises_value_error(wire) -> None:
    wire.flag(False)
    wire.respond_with(
        lambda request: httpx.Response(
            404, json={"detail": "Subject sub-type 'x' not found for this tenant."}
        )
    )

    with pytest.raises(ValueError, match="Subject sub-type 'x' not found"):
        _client().get_subject_subtype_schema("x")
    assert len(wire.status_requests) == 1


def test_subject_reads_replace_the_query_tenant_on_the_direct_path(wire) -> None:
    wire.flag(False)
    client = _client()
    asyncio.run(
        client._fetch_subject_types_arrow(
            SubjectTypesQuery(tenant_domain="other-site.pamdas.org")
        )
    )
    asyncio.run(
        client._fetch_subject_subtype_schemas(
            SubjectSubtypeSchemasQuery(tenant_domain="other-site.pamdas.org"),
            parse_detail_datetimes=False,
        )
    )

    assert len(wire.requests) == 2
    for request in wire.requests:
        assert request.url.host == "warehouse-api-dev-123.europe-west3.run.app"
        assert _body(request)["tenant_domain"] == "site-a.pamdas.org"


def test_direct_path_keeps_both_tokens_out_of_errors(wire) -> None:
    wire.flag(False)
    wire.respond_with(lambda request: httpx.Response(403, json={"detail": "Nope."}))

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        _client().get_events(since=SINCE, until=UNTIL)

    assert "er-token" not in str(exc_info.value)
    assert "google-id-token" not in str(exc_info.value)


# -------------------------------------------------------------------------
# Google ID token cache
# -------------------------------------------------------------------------


def _jwt(exp: float) -> str:
    claims = base64.urlsafe_b64encode(json.dumps({"exp": exp}).encode()).decode()
    return f"header.{claims.rstrip('=')}.signature"


@pytest.fixture
def google_fetch(monkeypatch) -> list[str]:
    from google.oauth2 import id_token

    calls: list[str] = []

    def _fetch(request: Any, audience: str) -> str:
        calls.append(audience)
        return _jwt(time.time() + 3600)

    monkeypatch.setattr(id_token, "fetch_id_token", _fetch)
    return calls


def test_id_token_is_cached_until_close_to_expiry(google_fetch) -> None:
    client = _client()
    first = client._get_id_token("dwh.example.com")
    second = client._get_id_token("dwh.example.com")

    assert first.get_secret_value() == second.get_secret_value()
    assert google_fetch == ["dwh.example.com"]

    client._id_token_expiry = time.time() + 60
    client._get_id_token("dwh.example.com")
    assert google_fetch == ["dwh.example.com", "dwh.example.com"]


def test_id_token_is_refetched_for_another_audience(google_fetch) -> None:
    client = _client()
    client._get_id_token("dwh-a.example.com")
    client._get_id_token("dwh-b.example.com")

    assert google_fetch == ["dwh-a.example.com", "dwh-b.example.com"]


def test_read_path_repr_hides_the_tokens(wire) -> None:
    wire.flag(False)
    path = asyncio.run(_client()._resolve_read_path())

    assert "er-token" not in repr(path)
    assert "google-id-token" not in repr(path)


def test_a_public_call_reads_the_status_once_and_keeps_one_path(wire) -> None:
    flags = iter([True, False])
    wire.status_with(
        lambda request: httpx.Response(200, json=_status_payload(next(flags)))
    )
    wire.respond_with(
        lambda request: httpx.Response(
            200, content=_arrow_stream_of(_patrols_with_two_events())
        )
    )

    events = _client().get_patrol_events(since=SINCE, until=UNTIL)

    assert events.num_rows == 2
    assert len(wire.status_requests) == 1
    (request,) = wire.requests
    assert request.url.path == f"{DAS_PREFIX}/patrols/search/stream/arrow"


def _arrow_stream_of(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def _patrols_with_two_events() -> pa.Table:
    event = {"id": "e1", "event_type": "fire", "geometry": None}
    segment = {"id": "s1", "patrol_type": "routine", "events": [event, event]}
    return pa.Table.from_pylist([{"id": "p1", "patrol_segments": [segment]}])


@pytest.mark.parametrize("flag", ["true", 1, "1", {"enabled": True}])
def test_only_a_json_true_flag_picks_das(wire, flag: Any) -> None:
    payload = _status_payload(None)
    payload["data"]["preview_features"] = {"datasets_api": flag}
    wire.status_with(lambda request: httpx.Response(200, json=payload))
    _client().get_event_types()

    (request,) = wire.requests
    assert request.url.host == "warehouse-api-dev-123.europe-west3.run.app"
    assert _body(request) == {"tenant_domain": "site-a.pamdas.org"}


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, text="<html>maintenance</html>"),
        httpx.Response(200, json=["not", "an", "object"]),
        httpx.Response(200, json={"data": ["not", "an", "object"]}),
        httpx.Response(200, json={"data": "flag"}),
    ],
    ids=["non_json", "non_dict_body", "list_data", "string_data"],
)
def test_malformed_status_raises_naming_the_url(wire, response: httpx.Response) -> None:
    wire.status_with(lambda request: response)

    with pytest.raises(
        ValueError, match=r"https://site-a\.pamdas\.org/api/v1\.0/status"
    ):
        _client().get_event_types()
    assert wire.requests == []


def test_null_data_means_the_direct_path(wire) -> None:
    wire.status_with(lambda request: httpx.Response(200, json={"data": None}))

    with pytest.raises(KeyError, match="missing 'data.dwh_settings.api_url'"):
        _client().get_event_types()

    _client(warehouse_base_url="https://dwh.example.com").get_event_types()
    (request,) = wire.requests
    assert request.url.host == "dwh.example.com"
    assert request.headers["X-EarthRanger-API-Token"] == "er-token"
    assert _body(request) == {"tenant_domain": "site-a.pamdas.org"}


@pytest.mark.parametrize(
    "api_url", ["http://warehouse.example.com", "warehouse.example.com", 42]
)
def test_status_api_url_must_be_https(wire, id_tokens, api_url: Any) -> None:
    wire.flag(False, api_url=api_url)

    with pytest.raises(ValueError, match="non-https"):
        _client().get_event_types()
    assert wire.requests == []
    assert id_tokens == []


def test_id_token_without_exp_is_not_reused(monkeypatch) -> None:
    from google.oauth2 import id_token

    calls: list[str] = []

    def _fetch(request: Any, audience: str) -> str:
        calls.append(audience)
        claims = base64.urlsafe_b64encode(b'{"sub": "x"}').decode().rstrip("=")
        return f"header.{claims}.signature"

    monkeypatch.setattr(id_token, "fetch_id_token", _fetch)
    client = _client()
    client._get_id_token("dwh.example.com")
    client._get_id_token("dwh.example.com")

    assert calls == ["dwh.example.com", "dwh.example.com"]

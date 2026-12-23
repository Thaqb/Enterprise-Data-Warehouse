import pytest
from dlt.extract.exceptions import ResourceExtractionError

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.orders import orders_resource

SETTINGS = HostfullySettings(
    agency_uid="agency",
    table_prefix="raw_",
    page_size=1000,
    start_date="2020-01-01T00:00:00",
)

TWO_PROPERTIES = (200, {"properties": [{"uid": "p1"}, {"uid": "p2"}]})


def orders(*update_times):
    return 200, {"orders": [{"uid": time, "updatedUtcDateTime": time} for time in update_times]}


def order_calls(sent):
    return [request.path_url for request in sent if "/orders" in request.path_url]


def test_asks_every_property_from_the_same_date(fake_api):
    client, sent = fake_api(TWO_PROPERTIES, orders("2026-01-01T10:00:00"), orders())

    rows = list(orders_resource(client, SETTINGS))

    assert [row["uid"] for row in rows] == ["2026-01-01T10:00:00"]
    assert order_calls(sent) == [
        "/api/orders?propertyUid=p1&updatedSince=2020-01-01T00%3A00%3A00",
        "/api/orders?propertyUid=p2&updatedSince=2020-01-01T00%3A00%3A00",
    ]


def test_next_run_starts_one_hour_before_the_newest_order(fake_api, pipeline):
    newest_first = (TWO_PROPERTIES, orders("2026-01-01T10:00:00"), orders("2026-01-01T09:00:00"))
    client, sent = fake_api(*newest_first, TWO_PROPERTIES, orders())

    pipeline.extract(orders_resource(client, SETTINGS))
    pipeline.extract(orders_resource(client, SETTINGS))

    second_run = order_calls(sent)[2:]
    assert len(second_run) == 2
    assert all("updatedSince=2026-01-01T09%3A00%3A00" in url for url in second_run)


def test_failed_property_stops_the_run(fake_api):
    client, _ = fake_api(TWO_PROPERTIES, orders(), (400, {}))

    with pytest.raises(ResourceExtractionError, match="400"):
        list(orders_resource(client, SETTINGS))


@pytest.mark.parametrize(
    ("answers", "missing"),
    [
        ([(200, {"properties": []})], "properties"),
        ([(200, {"unexpected": []})], "properties"),
        ([TWO_PROPERTIES, orders(), (200, {"unexpected": []})], "orders"),
    ],
)
def test_unexpected_reply_stops_the_run(fake_api, answers, missing):
    client, _ = fake_api(*answers)

    with pytest.raises(ResourceExtractionError, match=f"no '{missing}'"):
        list(orders_resource(client, SETTINGS))

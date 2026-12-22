from datetime import UTC, datetime, timedelta

import pytest
from dlt.extract.exceptions import ResourceExtractionError

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.calendar import calendar_resource

SETTINGS = HostfullySettings(
    base_url="https://fake.test/api/",
    agency_uid="agency",
    table_prefix="raw_",
    page_size=1000,
    calendar_days_back=7,
    calendar_days_ahead=90,
)

TWO_PROPERTIES = (200, {"properties": [{"uid": "p1"}, {"uid": "p2"}]})


def calendar(property_uid, *dates):
    entries = [{"date": date} for date in dates]
    return 200, {"calendar": {"propertyUid": property_uid, "entries": entries}}


def test_asks_every_property_for_the_configured_days(fake_api):
    client, sent = fake_api(TWO_PROPERTIES, calendar("p1"), calendar("p2"))
    today = datetime.now(UTC).date()

    list(calendar_resource(client, SETTINGS))

    days = f"from={today - timedelta(days=7)}&to={today + timedelta(days=90)}"
    assert [request.path_url for request in sent[1:]] == [
        f"/api/property-calendar/p1?{days}",
        f"/api/property-calendar/p2?{days}",
    ]


def test_makes_one_row_per_property_and_night(fake_api):
    client, _ = fake_api(
        TWO_PROPERTIES, calendar("p1", "2026-01-01", "2026-01-02"), calendar("p2", "2026-01-01")
    )

    rows = list(calendar_resource(client, SETTINGS))

    assert sorted((row["propertyUid"], row["date"]) for row in rows) == [
        ("p1", "2026-01-01"),
        ("p1", "2026-01-02"),
        ("p2", "2026-01-01"),
    ]


def test_updates_nights_instead_of_replacing_the_table(fake_api):
    client, _ = fake_api(TWO_PROPERTIES)

    resource = calendar_resource(client, SETTINGS)

    assert resource.table_name == "raw_property_calendar"
    assert resource.write_disposition == "merge"
    columns = resource.compute_table_schema().get("columns", {})
    assert {name for name, column in columns.items() if column.get("primary_key")} == {
        "propertyUid",
        "date",
    }


def test_reply_without_a_calendar_stops_the_run(fake_api):
    client, _ = fake_api(TWO_PROPERTIES, (200, {"unexpected": {}}))

    with pytest.raises(ResourceExtractionError, match="calendar"):
        list(calendar_resource(client, SETTINGS))


def test_no_properties_stops_the_run(fake_api):
    client, _ = fake_api((200, {"properties": []}))

    with pytest.raises(ResourceExtractionError, match="properties"):
        list(calendar_resource(client, SETTINGS))

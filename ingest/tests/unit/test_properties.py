import pytest
from dlt.extract.exceptions import ResourceExtractionError

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.properties import property_resources

SETTINGS = HostfullySettings(
    base_url="https://fake.test/api/",
    internal_base_url="https://fake.test/internal/",
    agency_uid="agency",
    table_prefix="raw_",
    page_size=1000,
)

ONE_PROPERTY = (200, {"properties": [{"uid": "p1"}]})


def load(client, name):
    resources = {resource.name: resource for resource in property_resources(client, SETTINGS)}
    return list(resources[name])


def test_every_table_is_fully_replaced(fake_api):
    client, _ = fake_api(ONE_PROPERTY)

    resources = property_resources(client, SETTINGS)

    assert all(resource.write_disposition == "replace" for resource in resources)
    assert {resource.table_name for resource in resources} == {
        "raw_properties",
        "raw_owners",
        "raw_property_descriptions",
        "raw_property_channel_links",
        "raw_property_rules",
        "raw_property_amenities",
        "raw_property_owner",
        "raw_property_booking_dot_com_settings",
        "raw_booking_dot_com_status",
    }


def test_keeps_every_rule_with_its_property(fake_api):
    rules = {"availablePropertyRules": [{"rule": "NO_PETS"}, {"rule": "NO_SMOKING"}]}
    client, _ = fake_api(ONE_PROPERTY, (200, rules))

    assert load(client, "property_rules") == [
        {"rule": "NO_PETS", "_properties_uid": "p1"},
        {"rule": "NO_SMOKING", "_properties_uid": "p1"},
    ]


def test_no_properties_stops_the_run_instead_of_emptying_the_tables(fake_api):
    client, _ = fake_api((200, {"properties": []}))

    with pytest.raises(ResourceExtractionError, match="properties"):
        load(client, "properties")


def test_reply_without_its_list_stops_the_run(fake_api):
    client, _ = fake_api(ONE_PROPERTY, (200, {"unexpected": []}))

    with pytest.raises(ResourceExtractionError, match="amenities"):
        load(client, "property_amenities")


def test_property_not_on_booking_dot_com_has_no_status_row(fake_api):
    error = {"apiErrorMessage": "Property not connected to booking.com"}
    client, _ = fake_api(ONE_PROPERTY, (400, error))

    assert load(client, "booking_dot_com_status") == []


def test_any_other_booking_dot_com_error_stops_the_run(fake_api):
    client, _ = fake_api(ONE_PROPERTY, (400, {"apiErrorMessage": "something else"}))

    with pytest.raises(ResourceExtractionError, match="400"):
        load(client, "booking_dot_com_status")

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
    rules = {"propertyRules": [{"rule": "ALLOWS_PETS"}, {"rule": "IS_FAMILY_FRIENDLY"}]}
    client, _ = fake_api(ONE_PROPERTY, (200, rules))

    assert load(client, "property_rules") == [
        {"rule": "ALLOWS_PETS", "_properties_uid": "p1"},
        {"rule": "IS_FAMILY_FRIENDLY", "_properties_uid": "p1"},
    ]


def test_reads_the_rules_set_on_the_property(fake_api):
    client, sent = fake_api(ONE_PROPERTY, (200, {"propertyRules": []}))

    load(client, "property_rules")

    # `available-property-rules` lists every rule there is, not the property's own.
    assert sent[-1].path_url.startswith("/api/property-rules?propertyUid=p1")


def test_property_without_rules_has_no_rows(fake_api):
    client, _ = fake_api(ONE_PROPERTY, (200, {"propertyRules": []}))

    assert load(client, "property_rules") == []


def test_table_is_emptied_when_its_last_row_is_gone(fake_api, pipeline, monkeypatch):
    monkeypatch.setenv("DESTINATION__DUMMY__COMPLETED_PROB", "1")
    one_rule, no_rules = ({"propertyRules": rules} for rules in ([{"rule": "ALLOWS_PETS"}], []))
    client, _ = fake_api(ONE_PROPERTY, (200, one_rule), ONE_PROPERTY, (200, no_rules))

    for _ in range(2):
        resources = {r.name: r for r in property_resources(client, SETTINGS)}
        info = pipeline.run(resources["property_rules"])

    # dlt empties a table by loading an empty file into it.
    jobs = info.load_packages[0].jobs["completed_jobs"]
    assert "raw_property_rules" in {job.job_file_info.table_name for job in jobs}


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

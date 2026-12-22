import pytest
from dlt.extract.exceptions import ResourceExtractionError

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.agency import agency_resources

SETTINGS = HostfullySettings(
    base_url="https://fake.test/api/",
    agency_uid="agency",
    table_prefix="raw_",
    page_size=1000,
)


def load(client, name):
    resources = {resource.name: resource for resource in agency_resources(client, SETTINGS)}
    return list(resources[name])


def test_updates_rows_instead_of_replacing_the_tables(fake_api):
    client, _ = fake_api((200, {}))

    resources = agency_resources(client, SETTINGS)

    assert [resource.table_name for resource in resources] == [
        "raw_agency",
        "raw_employees",
        "raw_promo_codes",
    ]
    for resource in resources:
        assert resource.write_disposition == "merge"
        assert resource.compute_table_schema().get("columns", {})["uid"].get("primary_key")


@pytest.mark.parametrize(
    ("name", "rows_key", "url"),
    [
        ("agency", "agencies", "/api/agencies"),
        ("employees", "employees", "/api/employees?agencyUid=agency&_limit=1000"),
        ("promo_codes", "promoCodes", "/api/promo-codes?agencyUid=agency&_limit=1000"),
    ],
)
def test_loads_every_row(fake_api, name, rows_key, url):
    client, sent = fake_api((200, {rows_key: [{"uid": "1"}, {"uid": "2"}]}))

    assert load(client, name) == [{"uid": "1"}, {"uid": "2"}]
    assert [request.path_url for request in sent] == [url]


def test_reads_all_promo_code_pages(fake_api):
    client, _ = fake_api(
        (200, {"promoCodes": [{"uid": "1"}], "_paging": {"_nextCursor": "c"}}),
        (200, {"promoCodes": [{"uid": "2"}], "_paging": {"_nextCursor": None}}),
    )

    assert load(client, "promo_codes") == [{"uid": "1"}, {"uid": "2"}]


@pytest.mark.parametrize(
    ("name", "missing"),
    [("agency", "agencies"), ("employees", "employees"), ("promo_codes", "promoCodes")],
)
def test_unexpected_reply_stops_the_run(fake_api, name, missing):
    client, _ = fake_api((200, {"unexpected": []}))

    with pytest.raises(ResourceExtractionError, match=missing):
        load(client, name)

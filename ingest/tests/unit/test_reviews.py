import pytest
from dlt.extract.exceptions import ResourceExtractionError

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.reviews import review_resources

SETTINGS = HostfullySettings(
    base_url="https://fake.test/api/",
    internal_base_url="https://fake.test/internal/",
    agency_uid="agency",
    table_prefix="raw_",
    page_size=1000,
)

ONE_PROPERTY = (200, {"properties": [{"uid": "p1"}]})


def reviews(*uids, next_cursor=None):
    return 200, {"reviews": [{"uid": uid} for uid in uids], "_paging": {"_nextCursor": next_cursor}}


def load(client, name):
    resources = {resource.name: resource for resource in review_resources(client, SETTINGS)}
    return list(resources[name])


def test_updates_rows_instead_of_replacing_the_tables(fake_api):
    client, _ = fake_api(ONE_PROPERTY)

    keys = {}
    for resource in review_resources(client, SETTINGS):
        assert resource.write_disposition == "merge"
        columns = resource.compute_table_schema().get("columns", {})
        keys[resource.table_name] = [
            name for name, col in columns.items() if col.get("primary_key")
        ]

    assert keys == {
        "raw_property_reviews_airbnb": ["uid"],
        "raw_property_reviews_booking": ["propertyUid"],
    }


def test_reads_all_airbnb_pages_and_adds_the_property(fake_api):
    client, sent = fake_api(ONE_PROPERTY, reviews("r1", next_cursor="c"), reviews("r2"))

    assert load(client, "property_reviews_airbnb") == [
        {"uid": "r1", "propertyUid": "p1"},
        {"uid": "r2", "propertyUid": "p1"},
    ]
    assert sent[1].path_url == "/internal/guest-review/airbnb?propertyUid=p1&_limit=1000"


def test_property_without_airbnb_reviews_adds_nothing(fake_api):
    client, _ = fake_api(ONE_PROPERTY, reviews())

    assert load(client, "property_reviews_airbnb") == []


def test_makes_one_booking_dot_com_row_per_property(fake_api):
    scores = {"reviewScore": {"score": 8.5}}
    client, sent = fake_api(ONE_PROPERTY, (200, scores))

    assert load(client, "property_reviews_booking") == [{**scores, "propertyUid": "p1"}]
    assert sent[1].path_url == ("/internal/bookingdotcom/properties/property-scores?resourceUid=p1")


def test_property_not_on_booking_dot_com_has_no_scores(fake_api):
    error = {"apiErrorMessage": "Property not connected to booking.com"}
    client, _ = fake_api(ONE_PROPERTY, (400, error))

    assert load(client, "property_reviews_booking") == []


@pytest.mark.parametrize(
    ("name", "missing"),
    [("property_reviews_airbnb", "reviews"), ("property_reviews_booking", "reviewScore")],
)
def test_unexpected_reply_stops_the_run(fake_api, name, missing):
    client, _ = fake_api(ONE_PROPERTY, (200, {"unexpected": []}))

    with pytest.raises(ResourceExtractionError, match=missing):
        load(client, name)

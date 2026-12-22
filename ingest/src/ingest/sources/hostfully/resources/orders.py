"""raw_orders: the price breakdown of a lead (rent, fees, taxes, commission)."""

from collections.abc import Iterator

import dlt
from dlt.extract import DltResource
from dlt.extract.decorators import TDeferred
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.common import read_pages

# Properties aren't all read at the same moment, so an order can change on one we already read
# while the bookmark moves past that moment. Reading the last hour again catches it.
OVERLAP_SECONDS = 3600


def orders_resource(client: RESTClient, settings: HostfullySettings) -> DltResource:
    """Orders changed since the last successful run, for every property listed in Hostfully."""

    @dlt.resource(
        name="orders",  # dlt saves the last update time under this name: renaming it reloads all
        table_name=f"{settings.table_prefix}orders",
        primary_key="uid",
        write_disposition="merge",
        max_table_nesting=0,  # keep nested objects as JSON columns
        columns={"rateMultiplier": {"data_type": "double"}},  # often 1, but can be a decimal
    )
    def orders(
        updated_at=dlt.sources.incremental(  # noqa: B008 (dlt reads it from the default value)
            "updatedUtcDateTime",
            initial_value=settings.start_date,
            lag=OVERLAP_SECONDS,
            primary_key=(),  # don't skip orders updated in the last saved second
        ),
    ) -> Iterator[TDeferred[list[dict]]]:
        for property_uid in _listed_property_uids(client, settings):
            # start_value stays the same for the whole run; last_value moves after each property.
            yield _orders_of(client, property_uid, updated_at.start_value)

    return orders()


@dlt.defer  # runs in dlt's thread pool, so several properties are read at the same time
def _orders_of(client: RESTClient, property_uid: str, updated_since: str | None) -> list[dict]:
    params = {"propertyUid": property_uid, "updatedSince": updated_since}
    pages = read_pages(client, "orders", params)
    return [order for page in pages for order in page]


def _listed_property_uids(client: RESTClient, settings: HostfullySettings) -> list[str]:
    params = {"agencyUid": settings.agency_uid, "_limit": settings.page_size}
    pages = read_pages(client, "properties", params, not_empty=True)
    return [prop["uid"] for page in pages for prop in page]

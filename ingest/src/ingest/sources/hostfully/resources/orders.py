"""raw_orders: the price breakdown of a lead (rent, fees, taxes, commission)."""

from collections.abc import Iterator

import dlt
from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings

# Properties are read one after another, so an order can change on a property we already read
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
    ) -> Iterator[list[dict]]:
        for property_uid in _listed_property_uids(client, settings):
            # start_value stays the same for the whole run; last_value moves after each property.
            params = {"propertyUid": property_uid, "updatedSince": updated_at.start_value}
            yield from client.paginate("orders", params=params, data_selector="orders")

    return orders()


def _listed_property_uids(client: RESTClient, settings: HostfullySettings) -> list[str]:
    params = {"agencyUid": settings.agency_uid, "_limit": settings.page_size}
    pages = client.paginate("properties", params=params, data_selector="properties")
    return [prop["uid"] for page in pages for prop in page]

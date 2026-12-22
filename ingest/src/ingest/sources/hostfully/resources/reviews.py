"""Airbnb reviews (one row each) and Booking.com scores (one row per property).

Both come from Hostfully's internal API: the public one doesn't offer them.
"""

from typing import Any

from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.rest_api import rest_api_resources

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.common import (
    NOT_ON_BOOKING_DOT_COM,
    client_config,
    listed_properties,
    require,
)

PROPERTY_UID = "{resources.review_properties.uid}"  # dlt makes one call per listed property


def review_resources(client: RESTClient, settings: HostfullySettings) -> list[DltResource]:
    """Reviews and scores of listed properties. Removed properties keep their last rows."""
    internal = settings.internal_base_url

    resources = rest_api_resources(
        {
            "client": client_config(client, settings),
            "resource_defaults": {
                "parallelized": True,  # load the tables next to each other
                "write_disposition": "merge",
                "max_table_nesting": 0,  # keep nested objects as JSON columns
            },
            "resources": [
                {**listed_properties("review_properties", settings), "selected": False},
                {
                    "name": "property_reviews_airbnb",
                    "table_name": f"{settings.table_prefix}property_reviews_airbnb",
                    "primary_key": "uid",
                    "include_from_parent": ["uid"],
                    "endpoint": {
                        "path": f"{internal}guest-review/airbnb",
                        "params": {"propertyUid": PROPERTY_UID, "_limit": settings.page_size},
                        "data_selector": "reviews",
                        "response_actions": [require("reviews")],
                    },
                    "processing_steps": [{"map": _name_property_uid}],
                },
                {
                    "name": "property_reviews_booking",
                    "table_name": f"{settings.table_prefix}property_reviews_booking",
                    "primary_key": "propertyUid",
                    "include_from_parent": ["uid"],
                    "endpoint": {
                        "path": f"{internal}bookingdotcom/properties/property-scores",
                        "params": {"resourceUid": PROPERTY_UID},
                        "data_selector": "$",  # the whole reply is the row
                        "response_actions": [NOT_ON_BOOKING_DOT_COM, require("reviewScore")],
                    },
                    "processing_steps": [{"map": _name_property_uid}],
                },
            ],
        }
    )
    return [resource for resource in resources if resource.name != "review_properties"]


def _name_property_uid(row: dict[str, Any]) -> dict[str, Any]:
    """Rename the uid dlt adds from the property list to `propertyUid`."""
    row["propertyUid"] = row.pop("_review_properties_uid")
    return row

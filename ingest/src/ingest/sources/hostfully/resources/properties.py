"""The 9 property tables: listed properties, their details, and owners.

Every run replaces all 9 tables with what Hostfully lists today. The history, including
properties removed from Hostfully, is kept by the dbt snapshot `snp_dim_properties`.
"""

from typing import Any

from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import EndpointResource

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.common import (
    NOT_ON_BOOKING_DOT_COM,
    client_config,
    listed_properties,
    require,
)

PROPERTY_UID = "{resources.properties.uid}"  # dlt makes one call per listed property


def property_resources(client: RESTClient, settings: HostfullySettings) -> list[DltResource]:
    internal = settings.internal_base_url
    agency = {"agencyUid": settings.agency_uid, "_limit": settings.page_size}
    by_property = {"propertyUid": PROPERTY_UID, "_limit": settings.page_size}

    def table(
        name: str, path: str, params: dict[str, Any], rows_key: str, add_property_uid: bool = False
    ) -> EndpointResource:
        return {
            "name": name,
            "table_name": f"{settings.table_prefix}{name}",
            # Adds `_properties_uid`, for replies that don't say which property they belong to.
            "include_from_parent": ["uid"] if add_property_uid else [],
            "endpoint": {
                "path": path,
                "params": params,
                "data_selector": rows_key,
                "response_actions": [require(rows_key)],
            },
        }

    resources = rest_api_resources(
        {
            "client": client_config(client, settings),
            "resource_defaults": {
                "parallelized": True,  # load the tables next to each other
                "write_disposition": "replace",
                "max_table_nesting": 0,  # keep nested objects as JSON columns
            },
            "resources": [
                {
                    **listed_properties("properties", settings),
                    "table_name": f"{settings.table_prefix}properties",
                },
                table("owners", "owners", agency, "owners"),
                table(
                    "property_descriptions",
                    "property-descriptions",
                    by_property,
                    "propertyDescriptions",
                    add_property_uid=True,
                ),
                table(
                    "property_channel_links",
                    "property-channel-links",
                    by_property,
                    "propertyChannelLinks",
                ),
                table(
                    "property_rules",
                    "property-rules",
                    by_property,
                    "propertyRules",
                    add_property_uid=True,
                ),
                table("property_amenities", "amenities", by_property, "amenities"),
                table(
                    "property_owner",
                    f"property-ownership/{PROPERTY_UID}",
                    {},
                    "propertyOwnership",
                ),
                table(
                    "property_booking_dot_com_settings",
                    f"{internal}properties/{PROPERTY_UID}/main-settings",
                    {},
                    "bookingDotComSettings",
                    add_property_uid=True,
                ),
                {
                    "name": "booking_dot_com_status",
                    "table_name": f"{settings.table_prefix}booking_dot_com_status",
                    "endpoint": {
                        "path": f"{internal}bookingdotcom-operations/property-status",
                        "params": {"uid": PROPERTY_UID},
                        "data_selector": "$",  # the whole reply is the row
                        "response_actions": [NOT_ON_BOOKING_DOT_COM, require("status")],
                    },
                },
            ],
        }
    )
    return [resource.add_step(_drop_empty_page) for resource in resources]


def _drop_empty_page(page: Any, meta: Any = None) -> Any:
    """Without this, a table whose last row is gone in Hostfully keeps its old rows.

    dlt empties a `replace` table that got nothing, but not one that got only empty pages
    (seen with dlt 1.33.0 and `max_table_nesting` 0).
    """
    return page or None

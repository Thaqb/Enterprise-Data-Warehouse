"""raw_property_calendar: price and availability of each listed property, one row per night."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.rest_api import rest_api_resources

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.common import client_config, listed_properties


def calendar_resource(client: RESTClient, settings: HostfullySettings) -> DltResource:
    """Nights around today. Older nights and removed properties keep their last row."""
    today = datetime.now(UTC).date()

    resources = rest_api_resources(
        {
            "client": client_config(client, settings),
            "resources": [
                {**listed_properties("calendar_properties", settings), "selected": False},
                {
                    "name": "property_calendar",
                    "parallelized": True,  # load it next to the other tables
                    "table_name": f"{settings.table_prefix}property_calendar",
                    "primary_key": ["propertyUid", "date"],
                    "write_disposition": "merge",
                    # A whole price would otherwise create an integer column.
                    "columns": {"pricing__value": {"data_type": "double"}},
                    "endpoint": {
                        "path": "property-calendar/{resources.calendar_properties.uid}",
                        "params": {
                            "from": str(today - timedelta(days=settings.calendar_days_back)),
                            "to": str(today + timedelta(days=settings.calendar_days_ahead)),
                        },
                        "data_selector": "$",  # the whole reply, split into nights below
                    },
                    "processing_steps": [{"yield_map": _nights}],
                },
            ],
        }
    )
    return next(resource for resource in resources if resource.name == "property_calendar")


def _nights(reply: dict[str, Any]) -> Iterator[dict[str, Any]]:
    calendar = reply["calendar"]  # a reply without it stops the run
    for night in calendar["entries"]:
        yield {**night, "propertyUid": calendar["propertyUid"]}

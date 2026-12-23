"""Listed properties with their details, calendar and reviews. Runs once a day."""

from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings
from ingest.pipelines.run import run
from ingest.sources.hostfully.resources.calendar import calendar_resource
from ingest.sources.hostfully.resources.properties import property_resources
from ingest.sources.hostfully.resources.reviews import review_resources


def tables(client: RESTClient, settings: HostfullySettings) -> list[DltResource]:
    return [
        *property_resources(client, settings),
        calendar_resource(client, settings),
        *review_resources(client, settings),
    ]


if __name__ == "__main__":
    run(tables)

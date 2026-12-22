"""Payments of all recent, current and future stays, read again. Runs once a night.

Hostfully doesn't tell us when a payment is added or deleted, so `bookings` can miss it.
"""

from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings
from ingest.pipelines.run import run
from ingest.sources.hostfully.resources.transactions import (
    orders_to_recheck_resource,
    transactions_transformer,
)


def tables(client: RESTClient, settings: HostfullySettings) -> list[DltResource]:
    return [orders_to_recheck_resource(settings) | transactions_transformer(client, settings)]


if __name__ == "__main__":
    run(tables)

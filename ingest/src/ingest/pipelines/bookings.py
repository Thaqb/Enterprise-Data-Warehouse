"""Leads, orders, payments and messages that changed since the last run. Runs every few hours."""

from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings
from ingest.pipelines.run import run
from ingest.sources.hostfully.resources.leads import leads_resource
from ingest.sources.hostfully.resources.messages import messages_resource
from ingest.sources.hostfully.resources.orders import orders_resource
from ingest.sources.hostfully.resources.transactions import transactions_transformer


def tables(client: RESTClient, settings: HostfullySettings) -> list[DltResource]:
    orders = orders_resource(client, settings)
    return [
        leads_resource(client, settings),
        orders,
        orders | transactions_transformer(client, settings),
        messages_resource(client, settings),
    ]


if __name__ == "__main__":
    run(tables)

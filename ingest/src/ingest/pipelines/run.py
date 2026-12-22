"""The steps every pipeline shares: read the settings, load the tables, print the row counts."""

from collections.abc import Callable

import dlt
from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings, load_settings
from ingest.sources.hostfully.client.client import create_client

# dlt saves the bookmarks in BigQuery under these two names: renaming one reloads everything.
PIPELINE_NAME = "hostfully_pipeline"
SOURCE_NAME = "hostfully"
DESTINATION = "bigquery"

Tables = Callable[[RESTClient, HostfullySettings], list[DltResource]]


def run(tables: Tables) -> None:
    """Load the tables into the configured dataset. Any error stops the run."""
    dataset_name = dlt.config["dataset_name"]
    settings = load_settings(dataset_name)
    client = create_client(settings.base_url, settings.api_key)

    @dlt.source(name=SOURCE_NAME)
    def hostfully() -> list[DltResource]:
        return tables(client, settings)

    pipeline = dlt.pipeline(PIPELINE_NAME, destination=DESTINATION, dataset_name=dataset_name)
    pipeline.run(hostfully())
    _print_row_counts(pipeline)


def _print_row_counts(pipeline: dlt.Pipeline) -> None:
    trace = pipeline.last_trace
    if trace is None or trace.last_normalize_info is None:
        return
    print(f"Loaded into {pipeline.dataset_name}:")
    for table, rows in sorted(trace.last_normalize_info.row_counts.items()):
        if not table.startswith("_dlt"):
            print(f"  {table}: {rows} rows")

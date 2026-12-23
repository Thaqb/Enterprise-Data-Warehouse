"""The agency, its employees and its promo codes. Runs every 2 weeks."""

from ingest.pipelines.run import run
from ingest.sources.hostfully.resources.agency import agency_resources as tables

if __name__ == "__main__":
    run(tables)

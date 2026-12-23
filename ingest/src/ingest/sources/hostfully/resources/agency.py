"""raw_agency, raw_employees and raw_promo_codes: small lists that rarely change."""

from typing import Any

from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import EndpointResource

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.common import client_config, require


def agency_resources(client: RESTClient, settings: HostfullySettings) -> list[DltResource]:
    """Employees and promo codes removed from Hostfully keep their last row."""
    agency = {"agencyUid": settings.agency_uid, "_limit": settings.page_size}

    def table(name: str, path: str, params: dict[str, Any], rows_key: str) -> EndpointResource:
        return {
            "name": name,
            "table_name": f"{settings.table_prefix}{name}",
            "endpoint": {
                "path": path,
                "params": params,
                "data_selector": rows_key,
                "response_actions": [require(rows_key)],
            },
        }

    return rest_api_resources(
        {
            "client": client_config(client, settings),
            "resource_defaults": {
                "parallelized": True,  # load the tables next to each other
                "primary_key": "uid",
                "write_disposition": "merge",
                "max_table_nesting": 0,  # keep nested objects as JSON columns
            },
            "resources": [
                table("agency", "agencies", {}, "agencies"),
                table("employees", "employees", agency, "employees"),
                {
                    **table("promo_codes", "promo-codes", agency, "promoCodes"),
                    # A whole discount would otherwise create an integer column.
                    "columns": {"value": {"data_type": "double"}},
                },
            ],
        }
    )

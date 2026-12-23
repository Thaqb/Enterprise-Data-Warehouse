"""Pieces shared by the tables."""

from collections.abc import Callable, Iterator
from typing import Any

from dlt.sources.helpers.requests import Response
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.rest_api.typing import ClientConfig, EndpointResource, ResponseActionDict

from ingest.config.settings import HostfullySettings

# Expected for some properties: they get no row, and the run continues.
NOT_ON_BOOKING_DOT_COM: ResponseActionDict = {
    "status_code": 400,
    "content": "Property not connected to booking.com",
    "action": "ignore",
}


def client_config(client: RESTClient, settings: HostfullySettings) -> ClientConfig:
    return {
        "base_url": settings.base_url,
        "paginator": client.paginator,
        "session": client.session,  # carries the API key and the retry rules
    }


def listed_properties(name: str, settings: HostfullySettings) -> EndpointResource:
    """The properties listed in Hostfully today. An empty list stops the run."""
    return {
        "name": name,
        "endpoint": {
            "path": "properties",
            "params": {"agencyUid": settings.agency_uid, "_limit": settings.page_size},
            "data_selector": "properties",
            "response_actions": [require("properties", not_empty=True)],
        },
    }


def read_pages(
    client: RESTClient, name: str, params: dict[str, Any], not_empty: bool = False
) -> Iterator[list[dict]]:
    """The pages of an endpoint whose reply holds its rows under the endpoint's own name."""
    hooks = {"response": [require(name, not_empty)]}
    return client.paginate(name, params=params, data_selector=name, hooks=hooks)


def require(key: str, not_empty: bool = False) -> Callable[..., None]:
    """Stop the run when a reply lacks `key`: dlt would only see "no rows", not an error."""

    def check(response: Response, *args, **kwargs) -> None:
        response.raise_for_status()
        reply = response.json()
        if key not in reply or (not_empty and not reply[key] and "_cursor=" not in response.url):
            raise ValueError(f"Hostfully sent no '{key}', so the run stopped.")

    return check

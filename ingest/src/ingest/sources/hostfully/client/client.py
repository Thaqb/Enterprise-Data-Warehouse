"""HTTP client for the Hostfully API: key, paging and error handling."""

from dlt.sources.helpers.requests import Client, Response
from dlt.sources.helpers.rest_client.auth import APIKeyAuth
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator

# 429 is left out on purpose: Hostfully asks clients to pause for an hour at the rate limit
# and blocks those that keep calling, so the run must stop instead of retrying.
RETRY_STATUS_CODES = range(500, 600)


def create_client(base_url: str, api_key: str) -> RESTClient:
    """Create a client for one base URL (public or internal API)."""
    session = Client(
        raise_for_status=False,  # _raise_for_status does it, also for client.get()
        status_codes=RETRY_STATUS_CODES,
        session_attrs={
            "auth": APIKeyAuth(name="X-HOSTFULLY-APIKEY", api_key=api_key, location="header"),
            "hooks": {"response": [_raise_for_status]},
        },
    ).session
    return RESTClient(
        base_url=base_url,
        # Some endpoints return a next cursor forever, so an empty page also ends the paging.
        paginator=JSONResponseCursorPaginator(
            cursor_path="_paging._nextCursor",
            cursor_param="_cursor",
            stop_after_empty_page=True,
        ),
        session=session,
    )


def _raise_for_status(response: Response, *args, **kwargs) -> None:
    response.raise_for_status()

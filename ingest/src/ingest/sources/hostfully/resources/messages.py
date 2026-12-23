"""raw_messages: every message between Partment and a guest."""

from collections.abc import Iterator

import dlt
from dlt.extract import DltResource
from dlt.extract.decorators import TDeferred
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.common import read_pages


def messages_resource(client: RESTClient, settings: HostfullySettings) -> DltResource:
    """Messages of the threads (conversations) updated since the last successful run."""

    @dlt.resource(name="threads")  # not a table; dlt saves the last update time under this name
    def threads(
        updated_at=dlt.sources.incremental(  # noqa: B008 (dlt reads it from the default value)
            "lastUpdateDate",
            initial_value=settings.start_date,
            row_order="desc",  # newest first: stop at the first thread older than the last run
        ),
    ) -> Iterator[list[dict]]:
        # The API ignores updatedSince here, so there is no date filter to send.
        params = {"agencyUid": settings.agency_uid, "_limit": settings.threads_page_size}
        yield from read_pages(client, "threads", params)

    @dlt.transformer(
        name="messages",
        table_name=f"{settings.table_prefix}messages",
        primary_key=("uid", "thread_uid", "lead_uid"),
        write_disposition="merge",
        max_table_nesting=0,  # keep nested objects as JSON columns
    )
    def messages(updated_threads: list[dict]) -> Iterator[TDeferred[list[dict]]]:
        for thread in updated_threads:
            lead_uid = _lead_uid(thread)
            if lead_uid is None:
                continue  # old GUEST threads, ignored on purpose
            yield _messages_of(client, thread["uid"], lead_uid, settings.page_size)

    return threads() | messages


@dlt.defer  # runs in dlt's thread pool, so several threads are read at the same time
def _messages_of(client: RESTClient, thread_uid: str, lead_uid: str, limit: int) -> list[dict]:
    params = {"threadUid": thread_uid, "_limit": limit}
    pages = read_pages(client, "messages", params)
    return [{**message, "lead_uid": lead_uid} for page in pages for message in page]


def _lead_uid(thread: dict) -> str | None:
    for participant in thread["participants"]:
        if participant["participantType"] == "LEAD":
            return participant["participantUid"]
    return None

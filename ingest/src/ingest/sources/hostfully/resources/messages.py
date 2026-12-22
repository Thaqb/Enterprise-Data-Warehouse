"""raw_messages: every message between Partment and a guest."""

from collections.abc import Iterator

import dlt
from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings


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
        yield from client.paginate("threads", params=params, data_selector="threads")

    @dlt.transformer(
        name="messages",
        table_name=f"{settings.table_prefix}messages",
        primary_key=("uid", "thread_uid", "lead_uid"),
        write_disposition="merge",
        max_table_nesting=0,  # keep nested objects as JSON columns
    )
    def messages(updated_threads: list[dict]) -> Iterator[list[dict]]:
        for thread in updated_threads:
            lead_uid = _lead_uid(thread)
            if lead_uid is None:
                continue  # old GUEST threads, ignored on purpose
            params = {"threadUid": thread["uid"], "_limit": settings.page_size}
            for page in client.paginate("messages", params=params, data_selector="messages"):
                yield [{**message, "lead_uid": lead_uid} for message in page]

    return threads() | messages


def _lead_uid(thread: dict) -> str | None:
    for participant in thread["participants"]:
        if participant["participantType"] == "LEAD":
            return participant["participantUid"]
    return None

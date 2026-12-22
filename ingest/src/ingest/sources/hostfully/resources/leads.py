"""raw_leads: every guest request or reservation."""

from collections.abc import Iterator

import dlt
from dlt.extract import DltResource
from dlt.extract.decorators import TDeferred
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.common import read_pages


def leads_resource(client: RESTClient, settings: HostfullySettings) -> DltResource:
    """Leads changed since the last successful run."""

    @dlt.resource(
        name="leads",  # dlt saves the last update time under this name: renaming it reloads all
        table_name=f"{settings.table_prefix}leads",
        primary_key="uid",
        write_disposition="merge",
        max_table_nesting=0,  # keep nested objects as JSON columns
    )
    def leads(
        updated_at=dlt.sources.incremental(  # noqa: B008 (dlt reads it from the default value)
            "metadata.updatedUtcDateTime",
            initial_value=settings.start_date,
            primary_key=(),  # don't skip leads updated in the last saved second; merge handles them
        ),
    ) -> Iterator[TDeferred[dict]]:
        params = {
            "agencyUid": settings.agency_uid,
            "updatedSince": updated_at.last_value,
            "_limit": settings.page_size,
        }
        for page in read_pages(client, "leads", params):
            for lead in page:
                yield _with_assignee(client, lead)

    return leads()


@dlt.defer  # runs in dlt's thread pool, so several leads are fetched at the same time
def _with_assignee(client: RESTClient, lead: dict) -> dict:
    """The list endpoint can leave out the assignee, so ask for the single lead."""
    if (lead.get("assignee") or {}).get("uid"):
        return lead
    full_lead = client.get(f"leads/{lead['uid']}").json()["lead"]
    return {**lead, "assignee": full_lead.get("assignee")}

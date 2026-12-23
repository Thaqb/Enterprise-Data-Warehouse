import pytest
from dlt.extract.exceptions import ResourceExtractionError

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.leads import leads_resource

SETTINGS = HostfullySettings(
    agency_uid="agency",
    table_prefix="raw_",
    page_size=1000,
    start_date="2020-01-01T00:00:00",
)


def lead(uid, assignee):
    metadata = {"updatedUtcDateTime": "2026-01-01T10:00:00"}
    return {"uid": uid, "assignee": assignee, "metadata": metadata}


def leads_page(*leads):
    return 200, {"leads": list(leads), "_paging": {"_nextCursor": None}}


def test_first_run_asks_for_leads_since_the_start_date(fake_api):
    client, sent = fake_api(leads_page())

    list(leads_resource(client, SETTINGS))

    assert "agencyUid=agency" in sent[0].url
    assert "updatedSince=2020-01-01T00%3A00%3A00" in sent[0].url


@pytest.mark.parametrize("empty", [None, {}, {"uid": None}])
def test_fills_only_the_missing_assignee(fake_api, empty):
    full = {"uid": "agent-2", "name": "Fake Agent"}
    client, sent = fake_api(
        leads_page(lead("a", {"uid": "agent-1"}), lead("b", empty)),
        (200, {"lead": lead("b", full)}),
    )

    rows = list(leads_resource(client, SETTINGS))

    assert [row["assignee"] for row in rows] == [{"uid": "agent-1"}, full]
    assert [request.path_url for request in sent[1:]] == ["/api/leads/b"]


def test_failed_assignee_call_stops_the_run(fake_api):
    client, _ = fake_api(leads_page(lead("a", None)), (404, {}))

    with pytest.raises(ResourceExtractionError, match="404"):
        list(leads_resource(client, SETTINGS))


def test_reply_without_leads_stops_the_run(fake_api):
    client, _ = fake_api((200, {"unexpected": []}))

    with pytest.raises(ResourceExtractionError, match="no 'leads'"):
        list(leads_resource(client, SETTINGS))

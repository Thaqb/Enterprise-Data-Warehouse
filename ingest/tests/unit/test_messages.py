import pytest
from dlt.extract.exceptions import ResourceExtractionError

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.messages import messages_resource

SETTINGS = HostfullySettings(
    agency_uid="agency",
    table_prefix="raw_",
    page_size=1000,
    threads_page_size=500,
    start_date="2020-01-01T00:00:00",
)


def thread(uid, hour, participant_type="LEAD"):
    return {
        "uid": uid,
        "lastUpdateDate": f"2026-01-01T{hour}:00:00.954710948Z",
        "participants": [
            {"participantType": "AGENCY", "participantUid": "agency"},
            {"participantType": participant_type, "participantUid": f"lead-of-{uid}"},
        ],
    }


def threads(*items, next_cursor=None):
    return 200, {"threads": list(items), "_paging": {"_nextCursor": next_cursor}}


def messages(*uids, next_cursor=None):
    items = [{"uid": uid, "threadUid": "A"} for uid in uids]
    return 200, {"messages": items, "_paging": {"_nextCursor": next_cursor}}


def test_reads_all_message_pages_and_adds_the_lead_uid(fake_api):
    client, _ = fake_api(threads(thread("A", 10)), messages("m1", next_cursor="c"), messages("m2"))

    rows = list(messages_resource(client, SETTINGS))

    assert [(row["uid"], row["lead_uid"]) for row in rows] == [
        ("m1", "lead-of-A"),
        ("m2", "lead-of-A"),
    ]


def test_skips_threads_without_a_lead(fake_api):
    client, sent = fake_api(threads(thread("A", 10, participant_type="GUEST")))

    assert list(messages_resource(client, SETTINGS)) == []
    assert len(sent) == 1


def test_next_run_stops_at_the_last_saved_thread(fake_api, pipeline):
    client, sent = fake_api(
        threads(thread("A", 10)),
        messages("m1"),
        threads(thread("B", 12), thread("old", "09"), next_cursor="older threads"),
        messages("m2"),
    )

    pipeline.extract(messages_resource(client, SETTINGS))
    pipeline.extract(messages_resource(client, SETTINGS))

    second_run = [request.path_url for request in sent[2:]]
    assert second_run == [
        "/api/threads?agencyUid=agency&_limit=500",
        "/api/messages?threadUid=B&_limit=1000",
    ]


def test_failed_thread_stops_the_run(fake_api):
    client, _ = fake_api(threads(thread("A", 10)), (400, {}))

    with pytest.raises(ResourceExtractionError, match="400"):
        list(messages_resource(client, SETTINGS))


@pytest.mark.parametrize(
    ("answers", "missing"),
    [
        ([(200, {"unexpected": []})], "threads"),
        ([threads(thread("A", 10)), (200, {"unexpected": []})], "messages"),
    ],
)
def test_unexpected_reply_stops_the_run(fake_api, answers, missing):
    client, _ = fake_api(*answers)

    with pytest.raises(ResourceExtractionError, match=f"no '{missing}'"):
        list(messages_resource(client, SETTINGS))

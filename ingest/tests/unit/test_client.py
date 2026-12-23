import pytest
from requests import HTTPError


def page(rows, next_cursor):
    return 200, {"threads": rows, "_paging": {"_nextCursor": next_cursor}}


def test_follows_cursor_and_stops_at_empty_page(fake_api):
    client, sent = fake_api(page([{"uid": "a"}], "c1"), page([], "c2"), page([], "c3"), (500, {}))

    pages = [list(p) for p in client.paginate("threads", data_selector="threads")]

    assert pages == [[{"uid": "a"}], []]
    assert "_cursor=c1" in sent[1].url
    assert all(request.headers["X-HOSTFULLY-APIKEY"] == "fake-key" for request in sent)


def test_rate_limit_fails_without_retry(fake_api):
    client, sent = fake_api((429, {}))

    with pytest.raises(HTTPError, match="429"):
        list(client.paginate("threads", data_selector="threads"))

    assert len(sent) == 1


def test_server_error_is_retried_then_fails(fake_api):
    client, sent = fake_api((500, {}))

    with pytest.raises(HTTPError, match="500"):
        list(client.paginate("threads", data_selector="threads"))

    assert len(sent) == 5


@pytest.mark.parametrize("status", [400, 429, 500])
def test_single_get_never_returns_an_error_response(fake_api, status):
    client, _ = fake_api((status, {}))

    with pytest.raises(HTTPError, match=str(status)):
        client.get("leads/some-uid")

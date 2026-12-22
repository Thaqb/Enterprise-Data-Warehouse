import dlt
import pytest
from dlt.extract.exceptions import ResourceExtractionError

from ingest.config.settings import HostfullySettings
from ingest.sources.hostfully.resources.transactions import transactions_transformer

SETTINGS = HostfullySettings(table_prefix="raw_")


def load_payments(client, *order_uids):
    orders = dlt.resource([[{"uid": uid} for uid in order_uids]], name="orders")
    return list(orders | transactions_transformer(client, SETTINGS))


def payments(*uids):
    return 200, {"transactions": [{"uid": uid} for uid in uids]}


def test_payments_carry_their_order_uid(fake_api):
    client, sent = fake_api(payments("t1", "t2"), payments("t3"))

    rows = load_payments(client, "X", "Y")

    assert [(row["order_uid"], row["uid"]) for row in rows] == [
        ("X", "t1"),
        ("X", "t2"),
        ("Y", "t3"),
    ]
    assert [request.path_url for request in sent] == [
        "/api/transactions?orderUid=X",
        "/api/transactions?orderUid=Y",
    ]


def test_order_without_payments_sends_a_delete_marker(fake_api):
    client, _ = fake_api(payments())

    assert load_payments(client, "Y") == [{"uid": "Y", "order_uid": "Y", "no_payments": True}]


@pytest.mark.parametrize("bad_answer", [(400, {}), (200, {"unexpected": []})])
def test_bad_answer_stops_the_run_instead_of_deleting(fake_api, bad_answer):
    client, _ = fake_api(bad_answer)

    with pytest.raises(ResourceExtractionError):
        load_payments(client, "Y")

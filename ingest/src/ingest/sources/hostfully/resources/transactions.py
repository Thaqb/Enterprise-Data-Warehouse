"""raw_transactions: payments and refunds recorded against an order."""

from collections.abc import Iterator

import dlt
from dlt.extract import DltResource
from dlt.extract.decorators import TDeferred
from dlt.sources.helpers.rest_client.client import RESTClient

from ingest.config.settings import HostfullySettings


def transactions_transformer(client: RESTClient, settings: HostfullySettings) -> DltResource:
    """The payments of every order it receives. Use as `orders | transactions_transformer(...)`."""

    @dlt.transformer(
        name="transactions",
        table_name=f"{settings.table_prefix}transactions",
        # Replaces all payments of an order, so payments deleted in Hostfully disappear here too.
        write_disposition={"disposition": "merge", "strategy": "delete-insert"},
        primary_key="uid",
        merge_key="order_uid",
        max_table_nesting=0,  # keep nested objects as JSON columns
        columns={"no_payments": {"data_type": "bool", "hard_delete": True}},
    )
    def transactions(orders: list[dict]) -> Iterator[TDeferred[list[dict]]]:
        for order in orders:
            yield _payments_or_marker(client, order["uid"])

    return transactions


def orders_to_recheck_resource(settings: HostfullySettings) -> DltResource:
    """Orders whose payments can still change. Hostfully doesn't tell us when a payment changes."""

    @dlt.resource(name="orders_to_recheck")
    def orders_to_recheck() -> Iterator[list[dict]]:
        query = f"""
            SELECT o.uid
            FROM {settings.table_prefix}orders AS o
            JOIN {settings.table_prefix}leads AS l ON l.uid = o.lead_uid
            WHERE DATE(l.check_out_local_date_time)
                >= DATE_SUB(CURRENT_DATE(), INTERVAL {int(settings.payments_window_days)} DAY)
        """
        with dlt.current.pipeline().sql_client() as sql, sql.execute_query(query) as cursor:
            yield [{"uid": row[0]} for row in cursor.fetchall()]

    return orders_to_recheck()


@dlt.defer  # runs in dlt's thread pool, so several orders are read at the same time
def _payments_or_marker(client: RESTClient, order_uid: str) -> list[dict]:
    # ["transactions"] fails if the list is missing: that must never count as "no payments".
    payments = client.get("transactions", params={"orderUid": order_uid}).json()["transactions"]
    if not payments:
        # dlt deletes the order's old payments when it gets this row, and doesn't save the row.
        return [{"uid": order_uid, "order_uid": order_uid, "no_payments": True}]
    return [{**payment, "order_uid": order_uid} for payment in payments]

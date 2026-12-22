"""API calls that don't need each other must run at the same time."""

import json
import threading
import time

import dlt
import pytest
from requests import Response
from requests.adapters import HTTPAdapter

from ingest.config.settings import HostfullySettings
from ingest.pipelines import agency, bookings, properties
from ingest.sources.hostfully.client.client import create_client

SETTINGS = HostfullySettings(
    base_url="https://fake.test/api/",
    internal_base_url="https://fake.test/internal/",
    agency_uid="agency",
    table_prefix="raw_",
    page_size=1000,
    threads_page_size=500,
    start_date="2020-01-01T00:00:00",
    calendar_days_back=7,
    calendar_days_ahead=90,
)

CHANGED = "2026-01-01T10:00:00"
UIDS = [str(number) for number in range(8)]
LEAD = {"participantType": "LEAD", "participantUid": "lead"}

# One reply that holds the data of every endpoint.
REPLY = {
    "leads": [{"uid": uid, "metadata": {"updatedUtcDateTime": CHANGED}} for uid in UIDS],
    "lead": {"assignee": {"uid": "agent"}},
    "properties": [{"uid": uid} for uid in UIDS],
    "orders": [{"uid": uid, "updatedUtcDateTime": CHANGED} for uid in UIDS],
    "transactions": [],
    "threads": [{"uid": uid, "lastUpdateDate": CHANGED, "participants": [LEAD]} for uid in UIDS],
    "messages": [],
    "calendar": {"propertyUid": "p", "entries": []},
    "agencies": [],
    "employees": [],
    "promoCodes": [],
    "owners": [],
    "propertyDescriptions": [],
    "propertyChannelLinks": [],
    "availablePropertyRules": [],
    "amenities": [],
    "propertyOwnership": {},
    "bookingDotComSettings": {},
    "status": "",
    "reviews": [],
    "reviewScore": {},
}


@pytest.fixture
def most_at_once(monkeypatch):
    """Load the resources, and return the most calls to `path` that ran at the same time."""

    def measure(resources, path):
        lock = threading.Lock()
        running = 0
        most = 0

        def send(self, request, **kwargs):
            nonlocal running, most
            counts = path in request.path_url
            with lock:
                running += counts
                most = max(most, running)
            time.sleep(0.03)
            with lock:
                running -= counts
            response = Response()
            response.status_code = 200
            response._content = json.dumps(REPLY).encode()
            response.request = request
            response.url = request.url
            return response

        monkeypatch.setattr(HTTPAdapter, "send", send)
        for _ in resources:
            pass
        return most

    return measure


@pytest.mark.parametrize(
    ("table", "path"),
    [
        ("leads", "/leads/"),
        ("orders", "/orders?"),
        ("transactions", "/transactions?"),
        ("messages", "/messages?"),
    ],
)
def test_booking_tables_make_parallel_calls(most_at_once, table, path):
    client = create_client(SETTINGS.base_url, "fake-key")
    resources = {resource.name: resource for resource in bookings.tables(client, SETTINGS)}

    assert 2 <= most_at_once(resources[table], path) <= 5


@pytest.mark.parametrize("module", [agency, properties])
def test_other_tables_load_next_to_each_other(most_at_once, module):
    client = create_client(SETTINGS.base_url, "fake-key")

    @dlt.source
    def source():
        return module.tables(client, SETTINGS)

    assert 2 <= most_at_once(source(), "/") <= 5

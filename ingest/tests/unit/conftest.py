import json

import dlt
import pytest
from requests import Response
from requests.adapters import HTTPAdapter

from ingest.sources.hostfully.client.client import create_client


@pytest.fixture
def fake_api(monkeypatch):
    """Answer requests from a list of (status, body). The last answer repeats."""
    # One call at a time, so the answers arrive in the order of the list.
    monkeypatch.setenv("EXTRACT__WORKERS", "1")
    sent = []

    def start(*answers):
        def send(self, request, **kwargs):
            status, body = answers[min(len(sent), len(answers) - 1)]
            sent.append(request)
            response = Response()
            response.status_code = status
            response._content = json.dumps(body).encode()
            response.request = request
            response.url = request.url
            return response

        monkeypatch.setattr(HTTPAdapter, "send", send)
        monkeypatch.setattr("time.sleep", lambda seconds: None)
        return create_client("https://fake.test/api/", "fake-key"), sent

    return start


@pytest.fixture
def pipeline(tmp_path):
    """A pipeline that loads nowhere. Closed after the test, or the next test sees its bookmarks."""
    pipeline = dlt.pipeline("test", destination="dummy", pipelines_dir=str(tmp_path))
    yield pipeline
    pipeline.deactivate()

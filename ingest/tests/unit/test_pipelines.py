import dlt
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from ingest.config.settings import HostfullySettings
from ingest.pipelines import agency, bookings, payments_recheck, properties
from ingest.pipelines import run as run_module
from ingest.pipelines.run import run

SETTINGS = HostfullySettings(
    base_url="https://fake.test/api/",
    internal_base_url="https://fake.test/internal/",
    agency_uid="agency",
    table_prefix="raw_",
    page_size=1000,
    threads_page_size=500,
    start_date="2020-01-01T00:00:00",
    payments_window_days=90,
    calendar_days_back=7,
    calendar_days_ahead=90,
)

AGENCY_REPLY = {
    "agencies": [{"uid": "a1"}],
    "employees": [{"uid": "e1"}],
    "promoCodes": [{"uid": "c1", "value": 10}],
}


@pytest.fixture
def test_run(monkeypatch, tmp_path):
    """Lets `run` work without BigQuery: nothing is loaded, and its files go to a temp folder."""
    monkeypatch.setattr(run_module, "DESTINATION", "dummy")
    monkeypatch.setenv("DESTINATION__DUMMY__COMPLETED_PROB", "1")
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("DATASET_NAME", "sandbox_hostfully")
    monkeypatch.setenv("SOURCES__HOSTFULLY__API_KEY", "fake-key")
    yield
    dlt.pipeline(run_module.PIPELINE_NAME).deactivate()


@pytest.mark.parametrize(
    ("module", "tables"),
    [
        (bookings, {"leads", "orders", "transactions", "messages"}),
        (payments_recheck, {"transactions"}),
        (
            properties,
            {
                "properties",
                "owners",
                "property_descriptions",
                "property_channel_links",
                "property_rules",
                "property_amenities",
                "property_owner",
                "property_booking_dot_com_settings",
                "booking_dot_com_status",
                "property_calendar",
                "property_reviews_airbnb",
                "property_reviews_booking",
            },
        ),
        (agency, {"agency", "employees", "promo_codes"}),
    ],
)
def test_each_file_loads_its_tables(fake_api, module, tables):
    client, _ = fake_api((200, {}))

    resources = module.tables(client, SETTINGS)

    assert {resource.table_name for resource in resources} == {f"raw_{name}" for name in tables}


def test_uses_the_names_the_saved_bookmarks_are_stored_under(fake_api, test_run, capsys):
    fake_api((200, AGENCY_REPLY))

    run(agency.tables)

    pipeline = dlt.current.pipeline()
    assert pipeline.pipeline_name == "hostfully_pipeline"
    assert pipeline.default_schema_name == "hostfully"
    assert pipeline.dataset_name == "sandbox_hostfully"
    assert "raw_employees: 1 rows" in capsys.readouterr().out


def test_failed_call_loads_nothing(fake_api, test_run):
    fake_api((200, AGENCY_REPLY), (400, {}))

    with pytest.raises(PipelineStepFailed, match="400"):
        run(agency.tables)

    pipeline = dlt.current.pipeline()
    assert not pipeline.has_pending_data
    assert pipeline.list_completed_load_packages() == []


def test_refuses_sandbox_data_in_prod_before_any_call(fake_api, test_run, monkeypatch):
    _, sent = fake_api((200, AGENCY_REPLY))
    monkeypatch.setenv("DATASET_NAME", "prod_hostfully")
    monkeypatch.setenv("SOURCES__HOSTFULLY__BASE_URL", "https://sandbox.hostfully.com/api/")

    with pytest.raises(ValueError, match="Refusing to load sandbox data"):
        run(agency.tables)

    assert sent == []

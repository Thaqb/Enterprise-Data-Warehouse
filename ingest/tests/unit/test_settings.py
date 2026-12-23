import pytest

from ingest.config.settings import PROD_DATASET, load_settings

SANDBOX = "https://sandbox.hostfully.com/api/"
REAL = "https://api.hostfully.com/api/"


@pytest.fixture
def hostfully_env(monkeypatch):
    """Set the values that are not in the committed config.toml."""

    def set_env(base_url: str, internal_base_url: str) -> None:
        monkeypatch.setenv("SOURCES__HOSTFULLY__API_KEY", "fake-key")
        monkeypatch.setenv("SOURCES__HOSTFULLY__AGENCY_UID", "fake-agency")
        monkeypatch.setenv("SOURCES__HOSTFULLY__BASE_URL", base_url)
        monkeypatch.setenv("SOURCES__HOSTFULLY__INTERNAL_BASE_URL", internal_base_url)

    return set_env


def test_loads_files_and_environment(hostfully_env):
    hostfully_env(SANDBOX, SANDBOX)

    settings = load_settings("sandbox_hostfully")

    assert settings.base_url == SANDBOX
    assert settings.payments_window_days == 90


@pytest.mark.parametrize("urls", [(SANDBOX, REAL), (REAL, SANDBOX)])
def test_refuses_sandbox_data_in_prod(hostfully_env, urls):
    hostfully_env(*urls)

    with pytest.raises(ValueError, match="Refusing to load sandbox data"):
        load_settings(PROD_DATASET)


def test_allows_real_api_in_prod(hostfully_env):
    hostfully_env(REAL, REAL)

    assert load_settings(PROD_DATASET).base_url == REAL

"""Hostfully settings, filled in by dlt from `.dlt/` files or environment variables."""

# In dlt, `str = None` means "required, no value yet". Type checkers read it as a mistake.
# pyright: reportAssignmentType=false

from dlt.common.configuration import configspec, resolve_configuration
from dlt.common.configuration.specs import BaseConfiguration
from dlt.common.typing import TSecretStrValue

PROD_DATASET = "prod_hostfully"


@configspec
class HostfullySettings(BaseConfiguration):
    """Values under `[sources.hostfully]`. A missing value stops the run."""

    api_key: TSecretStrValue = None
    base_url: str = None
    internal_base_url: str = None
    agency_uid: str = None
    table_prefix: str = None

    page_size: int = None
    threads_page_size: int = None

    start_date: str = None
    payments_window_days: int = None
    calendar_days_back: int = None
    calendar_days_ahead: int = None


def load_settings(dataset_name: str) -> HostfullySettings:
    """Load the settings and check that they are safe to use with `dataset_name`."""
    settings = resolve_configuration(HostfullySettings(), sections=("sources", "hostfully"))
    _refuse_sandbox_data_in_prod(settings, dataset_name)
    return settings


def _refuse_sandbox_data_in_prod(settings: HostfullySettings, dataset_name: str) -> None:
    if dataset_name != PROD_DATASET:
        return
    for name in ("base_url", "internal_base_url"):
        if "sandbox" in getattr(settings, name).lower():
            raise ValueError(
                f"Refusing to load sandbox data into {PROD_DATASET}: "
                f"sources.hostfully.{name} points to the sandbox."
            )

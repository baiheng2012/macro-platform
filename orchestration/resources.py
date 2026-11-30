"""Dagster resources: external dependencies injected into assets.

Using a resource instead of a global makes assets easy to test (swap in a test
database) and keeps connection settings out of the asset code.
"""

from dagster import ConfigurableResource
from sqlalchemy import Engine

from ingestion.db import get_engine


class DatabaseResource(ConfigurableResource):
    """Postgres connection settings shared by all assets."""

    database_url: str

    def get_engine(self) -> Engine:
        """Create a SQLAlchemy engine for the configured database."""
        return get_engine(self.database_url)

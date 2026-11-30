"""Central configuration for the ingestion package.

All tunable values live here so that the other modules contain no magic numbers.
Secrets and environment-specific values come from environment variables (.env).
"""

import os

from dotenv import load_dotenv

# Load variables from a local .env file if present (no-op in CI/production)
load_dotenv()

DATABASE_URL: str = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg2://macro:macro@localhost:5432/macro",
)

VALET_BASE_URL: str = "https://www.bankofcanada.ca/valet"

# HTTP behaviour
REQUEST_TIMEOUT_SECONDS: int = 30
MAX_RETRIES: int = 5

# Incremental loading behaviour
DEFAULT_START_DATE: str = "2015-01-01"  # used on the very first load
OVERLAP_DAYS: int = 7  # re-fetch the last N days to pick up late revisions

# Series to ingest: Valet series id -> human readable description
SERIES: dict[str, str] = {
    "V39079": "Target for the overnight rate (policy rate)",
    "AVG.INTWO": "CORRA (Canadian Overnight Repo Rate Average)",
    "FXUSDCAD": "USD/CAD exchange rate",
    "BD.CDN.2YR.DQ.YLD": "Government of Canada 2-year bond yield",
    "BD.CDN.5YR.DQ.YLD": "Government of Canada 5-year bond yield",
    "BD.CDN.10YR.DQ.YLD": "Government of Canada 10-year bond yield",
    "BD.CDN.LONG.DQ.YLD": "Government of Canada long-term bond yield",
}
# Plausible value range per series (min, max), in the series' own unit.
# Rates are in percent; FX is CAD per 1 USD. Anything outside is quarantined.
VALUE_RANGES: dict[str, tuple[float, float]] = {
    "V39079": (-1.0, 15.0),
    "AVG.INTWO": (-1.0, 15.0),
    "FXUSDCAD": (0.5, 2.5),
    "BD.CDN.2YR.DQ.YLD": (-1.0, 15.0),
    "BD.CDN.5YR.DQ.YLD": (-1.0, 15.0),
    "BD.CDN.10YR.DQ.YLD": (-1.0, 15.0),
    "BD.CDN.LONG.DQ.YLD": (-1.0, 15.0),
}
# Timezone used to decide what "today" means for freshness checks
TIMEZONE: str = "America/Toronto"

# A series is stale if its latest observation is older than this many calendar days.
# 5 covers a normal long weekend (Fri holiday + weekend + publishing delay).
# Overridable via environment variable so it can be tightened or loosened without code changes.
MAX_STALENESS_DAYS: int = int(os.getenv("MAX_STALENESS_DAYS", "5"))
# StatCan Web Data Service (read-only, no API key)
STATCAN_BASE_URL: str = "https://www150.statcan.gc.ca/t1/wds/rest"

# Series id used inside this project -> StatCan vector id.
# CPI all-items, Canada, 2002=100 (table 18-10-0004-01). Verify the vector before use.
STATCAN_SERIES: dict[str, int] = {
    "CPI_ALL_ITEMS": 41690973,
}

# Monthly data: re-fetch the most recent N months on every run (about 12 years)
STATCAN_LATEST_N_PERIODS: int = 144

# Plausible range for the CPI index level (2002=100; currently around 165)
VALUE_RANGES["CPI_ALL_ITEMS"] = (50.0, 300.0)

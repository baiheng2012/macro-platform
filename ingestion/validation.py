"""Data quality gate that runs BEFORE data is written to the raw layer.

Observations are checked with a pandera schema. Rows that pass are returned for
loading; rows that fail are returned together with the reason so they can be
written to a quarantine table instead of being silently dropped or loaded.

Checks:
  * series_id is a configured series
  * obs_date is a real date and not in the future
  * value_raw is numeric (value_num is NaN after coercion if it is not)
  * value is inside the plausible range configured for its series
  * (series_id, obs_date) is unique within the batch
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import pandas as pd
import pandera.pandas as pa

from ingestion import config
from ingestion.valet_client import Observation

logger = logging.getLogger(__name__)
RANGE_CHECK_MESSAGE = "value outside configured range for series"


@dataclass(frozen=True)
class RejectedObservation:
    """An observation that failed validation, with a human readable reason."""

    observation: Observation
    reason: str


def _within_series_range(df: pd.DataFrame) -> pd.Series:
    """Dataframe-level check: value must lie inside the range of its own series.

    Unknown series map to NaN bounds, so the comparison is False and the row is
    flagged. Returns a boolean Series aligned with the dataframe index.
    """
    lower = df["series_id"].map({k: v[0] for k, v in config.VALUE_RANGES.items()})
    upper = df["series_id"].map({k: v[1] for k, v in config.VALUE_RANGES.items()})
    #    return (df["value_num"] >= lower) & (df["value_num"] <= upper)
    in_range = (df["value_num"] >= lower) & (df["value_num"] <= upper)
    # NaN values are already reported by the not-null check on value_num,
    # so do not report them a second time as out of range.
    return in_range | df["value_num"].isna()


def build_schema() -> pa.DataFrameSchema:
    """Build the pandera schema. Built per call so 'today' is always current."""
    today = pd.Timestamp.today().normalize()
    return pa.DataFrameSchema(
        columns={
            "series_id": pa.Column(
                str,
                pa.Check.isin(list(config.SERIES) + list(config.STATCAN_SERIES)),
                nullable=False,
            ),
            "obs_date": pa.Column(pa.DateTime, pa.Check.le(today), nullable=False),
            "value_raw": pa.Column(str, nullable=False),
            "value_num": pa.Column(float, nullable=False),
        },
        checks=pa.Check(_within_series_range, error=RANGE_CHECK_MESSAGE),
        unique=["series_id", "obs_date"],
    )


def _to_dataframe(observations: list[Observation]) -> pd.DataFrame:
    """Convert observations to a dataframe and add the numeric helper column."""
    df = pd.DataFrame(
        {
            "series_id": [o.series_id for o in observations],
            "obs_date": pd.to_datetime([o.obs_date for o in observations]),
            "value_raw": [o.value_raw for o in observations],
        }
    )
    # Non-numeric strings become NaN, which the schema then rejects
    df["value_num"] = pd.to_numeric(df["value_raw"], errors="coerce")
    return df


def validate_observations(
    observations: list[Observation],
) -> tuple[list[Observation], list[RejectedObservation]]:
    """Split observations into (valid, rejected).

    Validation is lazy: all problems are collected in one pass instead of
    stopping at the first error.
    """
    if not observations:
        return [], []

    df = _to_dataframe(observations)
    try:
        build_schema().validate(df, lazy=True)
        return list(observations), []
    except pa.errors.SchemaErrors as exc:
        reasons: dict[int, list[str]] = {}
        for _, case in exc.failure_cases.iterrows():
            check = str(case["check"])
            # The dataframe-level range check is attached to every column by pandera;
            # report it once without a column name.
            if check == RANGE_CHECK_MESSAGE:
                reason = check
            else:
                reason = f"{case['column']}: {check}"
            # A missing index means a whole-column failure (e.g. wrong dtype):
            # fail safe and reject every row in the batch.
            if pd.isna(case["index"]):
                targets = range(len(observations))
            else:
                targets = [int(case["index"])]
            for i in targets:
                reasons.setdefault(i, []).append(reason)

    valid = [o for i, o in enumerate(observations) if i not in reasons]
    rejected = [
        RejectedObservation(observations[i], "; ".join(sorted(set(r))))
        for i, r in sorted(reasons.items())
    ]
    return valid, rejected

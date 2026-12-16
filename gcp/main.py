"""Cloud Run function entry point (HTTP). Cloud Scheduler calls this on a schedule."""

import logging

import functions_framework
from pipeline import run_ingestion

logging.basicConfig(level=logging.INFO)


@functions_framework.http
def ingest(request):
    """Run one ingestion. HTTP 500 if any series failed, so the scheduler can retry."""
    summary = run_ingestion()
    return summary, (500 if summary["failed"] else 200)

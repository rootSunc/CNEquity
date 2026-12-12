"""Where a run is stored and how CNEquity reads one back.

A run's row is the core journal's (``runs``, in the manifest database beside
the batches and dataset results). What only this market records about a run
(row totals, its three status axes) is ``run_results``, one row per run.
Readers select from :data:`RUNS`, which joins the two under the names the batch
and dataset-result rows use too (``job_name``, ``reason_code``,
``error_message``).
"""

from __future__ import annotations

__all__ = ["RUN_RESULTS", "RUN_ROW", "RUNS"]

#: One run as CNEquity reads it: the core journal's row (``runs``) and this
#: market's totals for it (``run_results``), under the names the batch and
#: dataset-result rows use too.
RUN_ROW = """
    SELECT r.run_id, r.job AS job_name, r.status, r.started_at, r.finished_at,
           r.error AS error_message, r.reason AS reason_code, r.metadata_json, r.code_json,
           COALESCE(x.rows_read, 0) AS rows_read, COALESCE(x.rows_written, 0) AS rows_written,
           x.execution_status, COALESCE(x.coverage_status, 'unknown') AS coverage_status,
           COALESCE(x.publication_status, 'none') AS publication_status,
           COALESCE(x.result_schema_version, 1) AS result_schema_version
    FROM runs r LEFT JOIN run_results x USING (run_id)
"""

#: :data:`RUN_ROW` as a table to select from or join, with the same columns.
RUNS = f"({RUN_ROW})"

RUN_RESULTS = """
CREATE TABLE IF NOT EXISTS run_results (
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id),
    rows_read INTEGER NOT NULL DEFAULT 0,
    rows_written INTEGER NOT NULL DEFAULT 0,
    execution_status TEXT,
    coverage_status TEXT NOT NULL DEFAULT 'unknown',
    publication_status TEXT NOT NULL DEFAULT 'none',
    result_schema_version INTEGER NOT NULL DEFAULT 1
)
"""

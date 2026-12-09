"""
Functions for executing stored procedures in bigquery.
"""

import logging

from google.api_core.exceptions import GoogleAPICallError
from google.cloud import bigquery
from google.cloud.bigquery.table import RowIterator

# Note that in order to get these procedures to access the google cloud drive
# containing the spreadsheet updated by Danielle et al, I had to issue the
# following command that I cannot find an equivalent role in the 'architecture'
# project for the clinvar-ingest-pipeline user:
#
# gcloud auth login --enable-gdrive-access --update-adc
#

# These stored procedures are taken directly from the 'clingen-dev' BigQuery
# shared queries:
#   - post-ingest-step-1
#   - post-ingest-step-2
#   - post-ingest-step-3
# Unfortunately, BQ does not appear to provide a way to call those shared
# procedures directly.
#
#

_logger = logging.getLogger("clinvar_ingest")

# `dataset_diff_on` builds the {release}.diff_* tables. variation_identity does not
# read them; clinvar-gkm's downstream gkm_* procedures do (gkm_scv_changed,
# gkm_rcvvcv_changed, gkm_catvar), and each of those falls back to a full build
# when one of its diff tables is missing. dataset_diff_required drops each table's
# diff_<table>, then catches its diff error and reports SKIPPED while still
# returning success, so a failed diff leaves the table missing and cannot fail
# this job. stored-procedures-workflow.py then checks the tables and posts a Slack
# warning for any that are missing or were not rebuilt (clinvar-gkm ADR 0017).
#
# tracker_report_update_release builds the GenomeConnect tracker report from this
# release (issue #319). tracker_report_update() built it from the newest dataset that
# exists, which during a backlog is a later release whose scv_summary is not built yet.
# It is a separate procedure in clinvar-ingest-bq-tools, not a new argument, because
# BigQuery cannot overload a procedure; see check_calls for how a mismatch is caught.
#
# variation_identity is the FULL rebuild, not variation_identity_incremental
# (clinvar-gkm ADR 0016, issue #317). The incremental build carried the prior
# release's rows forward with no check that the same transform produced them,
# so a transform change left stale rows that the export delta could never see.
# The full rebuild costs about a minute and 0.06 TiB more per release, and makes
# the delta that variation_vrs_changed computes independent of the diff tables.
stored_procedures = [
    "CALL `clinvar_ingest.dataset_preparation`({dataset});",
    "CALL `clinvar_ingest.temporal_data_collection`({release_date});",
    "CALL `clinvar_ingest.temporal_data_summation`();",
    "CALL `clinvar_ingest.tracker_report_update_release`({dataset});",
    "CALL `clinvar_ingest.dataset_diff_on`({release_date});",
    "CALL `clinvar_ingest.variation_identity`({release_date}, false);",
]


def render(release_date: str | None, dataset: str) -> list[str]:
    """The stored procedure calls for one release, with its date and dataset filled in.

    :param release_date: yyyy-mm-dd, or None to use the BQ `CURRENT_DATE()`
    :param dataset: the release dataset, e.g. clinvar_2026_12_06_v2_7_2
    """
    as_of_date = "CURRENT_DATE()" if release_date is None else f"'{release_date}'"
    dataset_str = f"'{dataset}'"
    return [query.format(release_date=as_of_date, dataset=dataset_str) for query in stored_procedures]


def check_calls(client: bigquery.Client, project_id: str, release_date: str | None, dataset: str) -> dict[str, str]:
    """Dry-run each stored procedure call on its own, and return {call: BigQuery's error}
    for each one BigQuery rejects. Empty when every call is accepted.

    The procedures are deployed from clinvar-ingest-bq-tools and clinvar-gkm, apart from
    this job's releases, so a procedure's name or arguments can change without these
    calls changing. A dry run is free and checks that each called procedure exists and
    takes the arguments given; it does not run them or check what they do.

    Each call is dry-run separately because a dry run of the whole script checks only
    its first CALL: BigQuery accepts a script whose later CALLs pass the wrong number
    of arguments.
    """
    job_config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
    rejected = {}
    for call in render(release_date, dataset):
        try:
            client.query(call, project=project_id, job_config=job_config)
        except GoogleAPICallError as e:
            rejected[call] = e.errors[0].get("message", str(e)) if e.errors else str(e)
    return rejected


def execute_each(client: bigquery.Client, project_id: str, release_date: str | None, dataset: str) -> list[RowIterator]:
    """Execute each procedure in the list of stored procedures individualy,
       substituting the release_date date if provided.

    :param client: bigquery client
    :param project_id: project id
    :param release_date: yyyy_mm_dd, the yyyy_mm_dd formatted date or None to use the BQ `CURRENT_DATE()`
    """
    results = []
    for query_with_args in render(release_date, dataset):
        try:
            logging.info(f"Executing stored procedure: {query_with_args}")
            job = client.query(query_with_args, project=project_id)
            result = job.result()
            logging.info(f"Successfully ran stored procedure: {query_with_args}\nresult={result}")
            results.append(result)
        except Exception as e:
            msg = f"Failed to execute stored procedure: {query_with_args} {e}"
            logging.error(msg)
            raise e
    return results


def execute_all(client: bigquery.Client, project_id: str, release_date: str | None, dataset: str) -> RowIterator:
    """Execute the list of stored procedures as one single script,
       substituting the release_date date if provided.

    :param client: bigquery client
    :param project_id: project id
    :param release_date: yyyy_mm_dd, the yyyy_mm_dd formatted date or None to use the BQ `CURRENT_DATE()`
    """
    query = "\n".join(render(release_date, dataset))
    _logger.info(f"Executing stored procedures via query: {query}")
    try:
        job = client.query(query, project=project_id)
        result = job.result()
        _logger.info(f"Successfully ran stored procedures, result: {result}")
        return result
    except Exception as e:
        msg = f"Failed to execute stored procedure: {e}"
        logging.error(msg)
        raise e


# TODO Consider external file vs inline as above - might make maintenance easier?
# TODO def execute_all_from_file(file=...,):


if __name__ == "__main__":
    bq_client = bigquery.Client()
    # execute_stored_procedures(client=bq_client, project_id="clingen-dev", yyyy_mm_dd="2024-10-20")
    execute_all(client=bq_client, project_id="clingen-dev", release_date="2024-10-20")

"""
Check that clinvar_ingest.dataset_diff_on rebuilt a release's diff_* tables.

dataset_diff_on calls dataset_diff_required (clinvar-gkm's
src/procedures/dataset-diff-required-proc.sql), which diffs each table in DIFF_TABLES
against the prior release into <release>.diff_<table>. It catches each table's error,
reports it only as a SKIPPED row, and still succeeds. clinvar-gkm's gkm_scv_changed,
gkm_rcvvcv_changed and gkm_catvar build in full when a diff table they read is missing,
but read a table left from an earlier run of the release as current.

So after the stored procedures run, the stored-procedures workflow checks each table
with diff_tables_not_rebuilt and posts alert_message to Slack for any it returns. It
does not fail the job: a failure would pause processing of every later release
(clinvar-gkm ADR 0017).
"""

import datetime

from google.cloud import bigquery

# Keep in step with the table list in clinvar-gkm's dataset-diff-required-proc.sql.
DIFF_TABLES = (
    "clinical_assertion",
    "clinical_assertion_trait",
    "clinical_assertion_trait_set",
    "clinical_assertion_variation",
    "gene",
    "gene_association",
    "rcv_accession",
    "rcv_mapping",
    "submitter",
    "trait",
    "trait_mapping",
    "trait_set",
    "variation",
    "variation_archive",
)


def diff_tables_not_rebuilt(
    client: bigquery.Client, project: str, dataset: str, since: datetime.datetime
) -> dict[str, str]:
    """
    Return {diff table: reason} for each diff_<table> in project.dataset that is missing
    or was created before since (a timezone-aware time taken just before the stored
    procedures ran). Empty when every table was rebuilt.
    """
    query = (
        f"SELECT table_name, creation_time "  # noqa: S608
        f"FROM `{project}.{dataset}.INFORMATION_SCHEMA.TABLES` "
        f"WHERE STARTS_WITH(table_name, 'diff_')"
    )
    created = {row["table_name"]: row["creation_time"] for row in client.query(query, project=project).result()}
    not_rebuilt = {}
    for table in DIFF_TABLES:
        name = f"diff_{table}"
        if name not in created:
            not_rebuilt[name] = "missing"
        elif created[name] < since:
            not_rebuilt[name] = f"left from an earlier run, created {created[name]:%Y-%m-%d %H:%M} UTC"
    return not_rebuilt


def alert_message(release_date: datetime.date, dataset: str, not_rebuilt: dict[str, str]) -> str:
    """The Slack warning for the tables diff_tables_not_rebuilt returned."""
    tables = ", ".join(f"{name} ({reason})" for name, reason in not_rebuilt.items())
    return (
        f"WARNING: dataset_diff_on did not rebuild {len(not_rebuilt)} of {len(DIFF_TABLES)} diff tables "
        f"for release dated {release_date} in {dataset}: {tables}. The stored procedures still "
        f"succeeded and this job continues. A missing table makes clinvar-gkm's gkm_* procedures "
        f"that read it build in full. A table left from an earlier run is read as current, so "
        f"drop it before clinvar-gkm's release for {release_date}. To see why a diff failed, and "
        f"to retry it, run CALL `clinvar_ingest.dataset_diff_on`(DATE '{release_date}') and look "
        f"for its SKIPPED rows."
    )

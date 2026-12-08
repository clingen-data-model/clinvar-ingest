import datetime
from unittest.mock import MagicMock

from clinvar_ingest.cloud.bigquery import diff_tables

UTC = datetime.UTC
SINCE = datetime.datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
FRESH = datetime.datetime(2026, 12, 6, 12, 20, tzinfo=UTC)
EARLIER = datetime.datetime(2026, 12, 1, 9, 5, tzinfo=UTC)


def _client(created: dict[str, datetime.datetime]) -> MagicMock:
    client = MagicMock()
    client.query.return_value.result.return_value = [
        {"table_name": name, "creation_time": when} for name, when in created.items()
    ]
    return client


def _all_fresh() -> dict[str, datetime.datetime]:
    return {f"diff_{t}": FRESH for t in diff_tables.DIFF_TABLES}


def test_lists_the_fourteen_tables_dataset_diff_required_diffs():
    assert len(diff_tables.DIFF_TABLES) == 14
    assert "variation_archive" in diff_tables.DIFF_TABLES and "trait_mapping" in diff_tables.DIFF_TABLES


def test_nothing_to_report_when_every_table_was_rebuilt_this_run():
    client = _client(_all_fresh() | {"diff_something_else": EARLIER})
    assert diff_tables.diff_tables_not_rebuilt(client, "clingen-dev", "clinvar_2026_12_06_v2_7_1", SINCE) == {}
    query = client.query.call_args.args[0]
    assert "`clingen-dev.clinvar_2026_12_06_v2_7_1.INFORMATION_SCHEMA.TABLES`" in query
    assert client.query.call_args.kwargs["project"] == "clingen-dev"


def test_reports_missing_tables_and_tables_left_from_an_earlier_run():
    created = _all_fresh()
    del created["diff_trait"]
    created["diff_gene"] = EARLIER
    not_rebuilt = diff_tables.diff_tables_not_rebuilt(_client(created), "p", "d", SINCE)
    assert list(not_rebuilt) == ["diff_gene", "diff_trait"]
    assert not_rebuilt["diff_trait"] == "missing"
    assert not_rebuilt["diff_gene"] == "left from an earlier run, created 2026-12-01 09:05 UTC"


def test_alert_names_the_tables_and_says_what_to_do():
    message = diff_tables.alert_message(
        datetime.date(2026, 12, 6),
        "clinvar_2026_12_06_v2_7_1",
        {"diff_gene": "left from an earlier run, created 2026-12-01 09:05 UTC", "diff_trait": "missing"},
    )
    assert "2 of 14" in message
    assert "diff_gene (left from an earlier run, created 2026-12-01 09:05 UTC)" in message
    assert "diff_trait (missing)" in message
    assert "CALL `clinvar_ingest.dataset_diff_on`(DATE '2026-12-06')" in message
    assert "build in full" in message and "drop" in message

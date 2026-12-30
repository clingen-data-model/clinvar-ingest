import re
from types import SimpleNamespace
from unittest.mock import MagicMock

from clinvar_ingest.cloud.bigquery import processing_history


def test_view_pairs_files_up_to_two_days_apart(monkeypatch):
    """
    ClinVar dated the 2026-12-28 VCV file two days after its RCV file (2026-12-26). The
    pairing and the match to the BQ ingest row must allow the same gap: if only the pairing
    did, the pair would never match its finished ingest and would be ingested again every run.
    """
    monkeypatch.setattr(processing_history, "get_env", lambda: SimpleNamespace(bq_meta_dataset="clinvar_ingest"))
    client = MagicMock(project="proj")

    processing_history.ensure_history_view_exists("proj.clinvar_ingest.processing_history", client=client)

    sql = client.query.call_args.args[0]
    assert processing_history.MAX_RELEASE_DATE_GAP_DAYS == 2
    assert re.findall(r"INTERVAL (\S+) DAY", sql) == ["2"] * 6

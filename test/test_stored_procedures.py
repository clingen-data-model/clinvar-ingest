import datetime
from unittest.mock import MagicMock

from google.api_core.exceptions import BadRequest

from clinvar_ingest.cloud.bigquery import stored_procedures

DATASET = "clinvar_2026_12_06_v2_7_2"
RELEASE_DATE = datetime.date(2026, 12, 6)


def test_the_tracker_report_is_built_for_the_release_being_processed():
    calls = stored_procedures.render(RELEASE_DATE, DATASET)
    assert f"CALL `clinvar_ingest.tracker_report_update_release`('{DATASET}');" in calls
    assert not any("tracker_report_update`(" in call for call in calls)


def test_every_call_gets_the_release_date_and_dataset():
    calls = stored_procedures.render(RELEASE_DATE, DATASET)
    assert len(calls) == len(stored_procedures.stored_procedures)
    assert not any("{" in call or "}" in call for call in calls)
    assert f"CALL `clinvar_ingest.dataset_preparation`('{DATASET}');" in calls
    assert "CALL `clinvar_ingest.variation_identity`('2026-12-06', false);" in calls


def test_execute_all_runs_the_calls_as_one_script():
    client = MagicMock()
    stored_procedures.execute_all(client, "clingen-dev", RELEASE_DATE, DATASET)
    script = client.query.call_args.args[0]
    assert script == "\n".join(stored_procedures.render(RELEASE_DATE, DATASET))
    assert client.query.call_args.kwargs["project"] == "clingen-dev"


def test_check_calls_dry_runs_each_call_on_its_own():
    client = MagicMock()
    assert stored_procedures.check_calls(client, "clingen-dev", RELEASE_DATE, DATASET) == {}
    checked = [c.args[0] for c in client.query.call_args_list]
    assert checked == stored_procedures.render(RELEASE_DATE, DATASET)
    for c in client.query.call_args_list:
        assert c.kwargs["job_config"].dry_run is True
        assert c.kwargs["project"] == "clingen-dev"


def test_check_calls_returns_the_calls_bigquery_rejects_with_its_message():
    tracker_call = f"CALL `clinvar_ingest.tracker_report_update_release`('{DATASET}');"
    message = "Procedure `clinvar_ingest.tracker_report_update_release` expects 0 argument(s), 1 provided at [1:6]"

    def query(call, **kwargs):
        if call == tracker_call:
            raise BadRequest("POST https://bigquery.googleapis.com/...", errors=[{"message": message}])
        return MagicMock()

    client = MagicMock()
    client.query.side_effect = query
    assert stored_procedures.check_calls(client, "clingen-dev", RELEASE_DATE, DATASET) == {tracker_call: message}

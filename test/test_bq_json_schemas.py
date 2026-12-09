import json

import pytest

from clinvar_ingest.cloud.bigquery.create_tables import bq_schemas_dir

SCHEMAS = sorted(bq_schemas_dir.glob("*.bq.json"))


def test_there_are_table_schemas():
    assert any(path.name == "variation_archive_classification.bq.json" for path in SCHEMAS)


@pytest.mark.parametrize("path", SCHEMAS, ids=lambda path: path.name)
def test_every_table_keeps_the_release_date_parse_writes_into_each_row(path):
    # parse.py adds release_date to every row it writes. The external tables take their
    # columns from these files, so a file without it drops the column on load (#315).
    fields = {field["name"]: field["type"] for field in json.loads(path.read_text())}
    assert fields.get("release_date") == "DATE"

#!/usr/bin/env python3
"""
Dry-run each call in clinvar_ingest/cloud/bigquery/stored_procedures.py against BigQuery,
the same check the stored-procedures job runs before it claims a release.

Run it before publishing a release that changes those calls, and after deploying a
procedure they call from clinvar-ingest-bq-tools or clinvar-gkm. Dry runs are free and
change nothing. By default it fills in the latest release dataset.

    python misc/bin/check-stored-procedure-calls.py
    python misc/bin/check-stored-procedure-calls.py --project clingen-dev --dataset clinvar_2026_11_29_v2_7_1

Exits 1 when BigQuery rejects any call.
"""

import argparse
import sys

from google.cloud import bigquery

from clinvar_ingest.cloud.bigquery.stored_procedures import check_calls, render

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument("--project", default="clingen-dev")
parser.add_argument("--dataset", help="a release dataset; default: the latest, from clinvar_ingest.schema_on")
args = parser.parse_args()

client = bigquery.Client(project=args.project)
query = "SELECT schema_name, release_date FROM `clinvar_ingest.all_schemas`() WHERE schema_name = @dataset"
params = [bigquery.ScalarQueryParameter("dataset", "STRING", args.dataset)]
if args.dataset is None:
    query = "SELECT schema_name, release_date FROM `clinvar_ingest.schema_on`(CURRENT_DATE())"
    params = []
rows = list(client.query(query, project=args.project, job_config=bigquery.QueryJobConfig(query_parameters=params)))
if not rows:
    sys.exit(f"No release dataset {args.dataset or 'for today'} in clinvar_ingest.all_schemas() in {args.project}")
dataset, release_date = rows[0]["schema_name"], rows[0]["release_date"]

rejected = check_calls(client, args.project, release_date, dataset)
for call in render(release_date, dataset):
    print(f"{'REJECTED' if call in rejected else 'ok      '}  {call}")
    if call in rejected:
        print(f"          {rejected[call]}")
sys.exit(1 if rejected else 0)

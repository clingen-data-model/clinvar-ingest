# clinvar-ingest

Successor to https://github.com/DataBiosphere/clinvar-ingest

This project is for loading, processing, outputting, uploading relational-normalized ClinVar Variation Release XML files.


# Parse input files

The primary use case is processing ClinVar Variation Release XML files into relationally normalized, newline delimited JSON. By default a file per model type is written to a directory specified with `-o`, within a directory with the `ReleaseDate` attribute from the top level of the XML file.

```
$ clinvar-ingest parse \
    -i test/data/OriginalTestDataSet.xml.gz \
    -o outputs
```

The above command creates an `outputs` directory, and in this case also a `2023-10-07` directory in that, because that is the release date in this XML file.

# Uploading outputs to Google Cloud Storage (GCS) bucket

While these files are useful on their own, it is useful to have them in a cloud storage bucket, which also enables creating BigQuery external tables.

The source directory `outputs/2023-10-07` in this example is the same one written above in the parsing step.

The destination bucket must be some already-existing bucket. The destination prefix can be anything, and refers to the 'directory' the file tree under local source directory `./outputs/2023-10-07` will be written into in the bucket. It may make sense to include the source directory as the suffix if the destination prefix. As a minimum, the release date directory should be included to anchor all the files to a specific release.

```
clinvar-ingest upload \
    --source-directory outputs/2023-10-07 \
    --destination-bucket clinvar-ingest \
    --destination-prefix outputs/2023-10-07
```

# Creating external database tables

BigQuery is currently supported.

The tables should be created to point to the same bucket and destination prefix as uploaded above. The directory tree under `--path` is expected to match the `<entity_type>/*` structure where each entity_type has a directory that contains some number of newline-delimited JSON files.

```
$ clinvar-ingest create-tables \
    --project clingen-dev \
    --dataset clinvar_ingest_new \
    --bucket clinvar-ingest \
    --path outputs/2023-10-07
```

# Step 06: the production SCV lookup table

The stored procedures step runs once a release is loaded into BigQuery. Its Cloud Run job, `stored-procedures` (`misc/bin/stored-procedures-workflow.py`), runs every 15 minutes in `clingen-dev`. For each release that `processing_history` shows is ready, it runs the calls in `clinvar_ingest/cloud/bigquery/stored_procedures.py`, starting with `CALL clinvar_ingest.dataset_preparation(<dataset>)`. That procedure and the six steps it calls are maintained in [clinvar-ingest-bq-tools](https://github.com/clingen-data-model/clinvar-ingest-bq-tools/blob/main/docs/sql-scripts/dataset-preparation.md).

Step 06, [`clinvar_ingest.refresh_scv_lookup`](https://github.com/clingen-data-model/clinvar-ingest-bq-tools/blob/main/scripts/dataset-preparation/06-refresh_scv_lookup-proc.sql), is the only step that writes outside `clingen-dev`. It rebuilds `clingen-dx.clinvar_qa.scv_lookup` in the production project from the release's `clinical_assertion` and `submitter` tables. The table holds every SCV whose `local_key` starts with a UUID, the form the VCI uses when it submits to ClinVar:

| column | contents |
|---|---|
| `prefix_key` | the UUID at the start of `local_key` |
| `local_key` | the submitter's full local key |
| `id` | the SCV accession |
| `current_name` | the submitter's name |

The ClinVarSCV function in [clinvar-submitter](https://github.com/clingen-data-model/clinvar-submitter#scv-lookup-service-clinvarscv) reads this table to turn a VCI interpretation's UUID into its SCV accession.

```mermaid
flowchart TB
    subgraph DEV["clingen-dev: clinvar-ingest pipeline"]
        SCHED["Cloud Scheduler: stored-procedures<br/>every 15 minutes"]
        PH[("clinvar_ingest.processing_history")]
        JOB["Cloud Run job: stored-procedures<br/>misc/bin/stored-procedures-workflow.py"]
        REL[("release dataset clinvar_YYYY_MM_DD_vX_X_X<br/>clinical_assertion, submitter")]
        subgraph PREP["CALL clinvar_ingest.dataset_preparation(dataset)<br/>procedures from clinvar-ingest-bq-tools"]
            S01["01 normalize_dataset"] --> S02["02 validate_dataset"] --> S03["03 scv_summary"] --> S04["04 single_gene_variation"] --> S05["05 gc_scv_obs"] --> S06["06 refresh_scv_lookup"]
        end
        SCHED --> JOB
        PH -- "releases ready for<br/>stored procedures" --> JOB
        JOB --> PREP
        REL -- "SCVs whose local_key<br/>starts with a UUID" --> S06
    end

    subgraph DX["clingen-dx: production"]
        TBL[("clinvar_qa.scv_lookup<br/>prefix_key, local_key, id, current_name")]
        FN["ClinVarSCV<br/>Cloud Function clinvarscv, gen2, us-central1<br/>entry point findByLocalKey"]
        WEB["clinvar-submitter web service"]
    end

    S06 == "CREATE OR REPLACE TABLE<br/>whole table, every release" ==> TBL
    WEB -- "POST local_key to SCV_SERVICE_URL" --> FN
    FN -- "SELECT id WHERE prefix_key = local_key" --> TBL
    FN -. "SCV accession, or 400 unless<br/>exactly one row matches" .-> WEB

    classDef focus stroke-width:3px
    class S06,TBL,FN focus
```

- `CREATE OR REPLACE TABLE` replaces the whole table, so it holds the SCVs of whichever release most recently went through dataset preparation. Reprocessing an older release replaces it with that release's SCVs.
- The job runs as the pipeline's service account in `clingen-dev`, which needs write access to the `clingen-dx:clinvar_qa` dataset. That grant is made on the dataset itself and is not yet managed in the ClinGen architecture repo's Terraform. Without it, step 06's `CALL` fails, the release's stored procedures step fails, and ClinVarSCV keeps serving the last table written.

# Translating variation_identity expressions to VRS (vrsify)

`vrsify` reads a `variation_identity` export (`gs://clinvar-gkm/YYYY-MM-DD/dev/vi.jsonl.gz`) and writes one line per input record, `{"in": <record>, "out": <VRS object>}`, translating genomic expressions (SPDI, gnomAD, and HGVS `g.`/`m.`) with [vrs-python](https://github.com/ga4gh/vrs-python) against a [RefgetStore](https://refgenie.org/refget/refgetstore-explained/) of genomic sequences. Records that are not translated get `{"errors": ...}` saying why, as failed translations do: transcript and protein expressions, and Allele or copy number records with no source expression. Records of classes vrsify does not translate (`Unknown`, `Not Available`, `Haplotype`) get a null `out`. Translation uses only the RefgetStore: UTA and NCBI sequence fetching are disabled in the translation workers, so a record whose translation would need either, or a sequence missing from the store, gets an `errors` row. A `.provenance.json` file is written beside the output.

It needs the `vrsify` optional dependencies: `pip install '.[vrsify]'`. They install [gtars](https://github.com/databio/gtars) 0.11.2 from PyPI and vrs-python from a pinned commit; hgvs's psycopg2 dependency builds against libpq.

```
clinvar-ingest vrsify --release-date 2026-10-24 \
    --refget-store https://storage.googleapis.com/clingen-public/refgetstore/genomic-2026-10-29
```

writes `gs://clinvar-gkm/2026-10-24/dev/vi-vrs-python.jsonl.gz`. Existing outputs are not replaced without `--overwrite`.

Sequences come from `--refget-store`, or `CLINVAR_INGEST_REFGET_STORE` when it is not given; there is no default store, so one of them (or `--seqrepo`) is required. It takes:

- a `.tar.gz` store archive URL (`https://` or `gs://`), downloaded and extracted at startup, and checked against its SHA-256;
- a local store directory;
- a remote store's `https://` or `http://` URL (its directory, holding `rgstore.json`; for a public GCS bucket, `https://storage.googleapis.com/<bucket>/<path>`). Before translating, vrsify finds every sequence the input reads, fetches just those sequence files into a local cache of the store (`--refget-prefetch-threads` at a time, default 64), and the workers read that cache as a local store. A run fails if any of those sequences cannot be fetched.

`--refget-reads whole` (the default) loads each sequence a worker reads into that worker's memory; `--refget-reads ranges` leaves sequences on disk and reads just the bases each lookup covers, which uses much less memory with several workers at about the same speed. `--seqrepo` reads a [SeqRepo](https://github.com/biocommons/biocommons.seqrepo) instance (a directory or `.tar.gz` archive) instead of a RefgetStore.

`clinvar-ingest vrsify-submit 2026-10-24 --image gcr.io/clingen-dev/clinvar-ingest:vrsify-<release tag>` runs it on Cloud Batch, outside the pipeline and without touching `processing_history` (`--dry-run` prints the job definition). The job reads the store named by `CLINVAR_INGEST_REFGET_STORE` in the submitting environment, or by `-- --refget-store ...`; submission fails if neither is given. Jobs run on a c4-highmem-4 VM (4 vCPUs, so 4 workers, and 31 GB) with a `hyperdisk-balanced` boot disk. For scale: there, reading the remote store above with `--refget-reads whole`, the 2026-10-24 release's 4,692,217 records took a median of 382 s to translate and about 8 minutes end to end, prefetch included (5 runs, 2026-11-04).

## In the pipeline

The `vrsify` step follows the stored procedures step. Its Cloud Run job, the dispatcher (`misc/bin/vrsify-workflow.py`), runs every 15 minutes. It claims the next release whose `sp` row in `processing_history` is finished and that has no `vrsify` row, on or after `VRSIFY_MIN_RELEASE_DATE`, and takes it through to the end in the same execution:

1. writes the release's `vrsify` started row;
2. waits up to an hour for the release's `vi.jsonl.gz` to have been written after its `sp` row finished. The stored procedures job exports `vi.jsonl.gz` after marking its row finished, and an export from an earlier run of the release may still be in place;
3. submits a Batch job that runs `clinvar-ingest vrsify --release-date ...`, and waits for it;
4. once the job has succeeded and its provenance names that job and the release's export, writes the finished row, with the Batch job's name in `parsed_files`.

A failure after the claim is reported once, with the statement that deletes the started row, and the row stays started: later executions only claim ready releases, so the release waits for a person, as a failed stored procedures release does. Once the row is deleted, the next execution claims the release again. A failure before any claim fails that execution without a Slack message: no row is left started, and the next execution retries. The dispatcher only writes `processing_history` rows whose `file_type` is `vrsify`, and reads the table directly rather than through `processing_history_view`.

`deploy-job.sh` deploys it like the other jobs, with an `instance_name` containing `vrsify` (see the script). It builds the image with the `vrsify` dependencies as `vrsify-<release tag>`, next to the other jobs' `workflow-py-<release tag>`, and the Batch jobs run that same image. `VRSIFY_MIN_RELEASE_DATE` is a fixed cutoff chosen at deployment: releases before it were translated outside this pipeline. `CLINVAR_INGEST_REFGET_STORE` names the store the Batch jobs read; the deploy workflow sets it, and the dispatcher passes it on to each job. Its Cloud Scheduler job is created paused.

With `VRSIFY_SLACK=true`, posts go to the `CLINVAR_INGEST_SLACK_CHANNEL` channel: the dispatcher reports a release scheduled, completed, or not retried, and the Batch job reports starting, writing its output, and its own errors. The Batch job reads the token from the `clinvar-ingest-slack-token` secret at run time, so its value is not part of the job definition.

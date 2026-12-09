-- One-off backfill for #315: add release_date to variation_archive_classification in every
-- release dataset made before the schema file had it, and set it to the release date.
--
-- The date comes from the dataset name (clinvar_YYYY_MM_DD_v...), not from variation_archive.
-- In December 2026 the two agreed in 190 of 199 datasets. The other 9, clinvar_2024_03_17 to
-- clinvar_2024_05_27 (v1_6_62), hold rows copied from other releases by bq-tools'
-- missing-2024-data-preparation, so their variation_archive has two release dates, and in
-- clinvar_2024_05_13_v1_6_62 ANY_VALUE picked 2024-05-02.
--
-- Safe to re-run: ADD COLUMN IF NOT EXISTS, and only rows still NULL are updated. Run it after
-- the clinvar-ingest release that adds the column to the schema, so it also covers any
-- dataset made in between. The new column lands last in these tables; in new tables it is
-- first. Readers name their columns, so the order does not matter to them.
--
--   bq query --project_id=clingen-dev --use_legacy_sql=false < misc/backfill/315-variation-archive-classification-release-date.sql

CREATE TEMP TABLE backfilled (dataset STRING, release_date DATE, rows_updated INT64);

FOR ds IN (
  SELECT table_schema
  FROM `region-us.INFORMATION_SCHEMA.TABLES`
  WHERE table_name = 'variation_archive_classification'
    AND REGEXP_CONTAINS(table_schema, r'^clinvar_\d{4}_\d{2}_\d{2}_v\d+_\d+_\d+$')
  ORDER BY table_schema
) DO
  EXECUTE IMMEDIATE FORMAT(
    'ALTER TABLE `%s.variation_archive_classification` ADD COLUMN IF NOT EXISTS release_date DATE',
    ds.table_schema);
  EXECUTE IMMEDIATE FORMAT(
    'UPDATE `%s.variation_archive_classification` SET release_date = %T WHERE release_date IS NULL',
    ds.table_schema, PARSE_DATE('%Y_%m_%d', SUBSTR(ds.table_schema, 9, 10)));
  INSERT INTO backfilled
  VALUES (ds.table_schema, PARSE_DATE('%Y_%m_%d', SUBSTR(ds.table_schema, 9, 10)), @@row_count);
END FOR;

SELECT COUNT(*) AS datasets, SUM(rows_updated) AS rows_updated, MIN(release_date) AS first, MAX(release_date) AS last
FROM backfilled;

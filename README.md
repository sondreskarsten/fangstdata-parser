# fangstdata-parser

Airgapped parser for Fiskeridirektoratet fangstdata. Reads yearly zipped CSVs from GCS, normalizes to snake_case columns, casts numeric/date columns, writes hive-partitioned parquet.

## What it does

For each year where the raw `etag` differs from the stored `parsed.meta.json.source_etag`:

1. Download `raw/{year}.csv.zip`
2. Unzip to local CSV (~425 MB for current year)
3. Read with DuckDB (`delim=';'`, `all_varchar=true` first pass)
4. Snake-case column names (handles æøå, parens, hyphens)
5. `TRY_CAST` numeric columns (replacing `,` decimal with `.`)
6. `TRY_STRPTIME(..., '%d.%m.%Y')` for date columns
7. Write to `parsed/v1/year={year}/part-0.parquet` (hive partitioned, ZSTD)
8. Stamp `parsed.meta.json` with source etag + parsed_at

## Why no CDC

Sluttseddel rows are immutable transactional records. The `dokument_versjonsnummer` field tracks document revisions at source, but only the latest version appears in each year's file. There is no analytic value in tracking version history at the row level — the last-seen state is canonical.

The LUAS for downstream analytics is `(dokumentnummer, linjenummer)`. Bridge to fiskeridir vessel registry on `fartoy_id` (= fiskeridir `vessel_id`) or `radiokallesignal_seddel` (= fiskeridir `radio_call_sign`).

## GCS layout

```
gs://sondre_brreg_data/fangstdata/parsed/v1/
  year={year}/
    part-0.parquet
    parsed.meta.json
```

Hive partitioning lets DuckDB query directly:

```sql
SELECT * FROM read_parquet('gs://sondre_brreg_data/fangstdata/parsed/v1/year=*/part-0.parquet', hive_partitioning=true)
WHERE fangstaar = 2024 AND fartoy_id = '...'
```

## Schedule

`30 8 * * 1` Europe/Oslo (Mondays, 30 min after collector).

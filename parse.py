"""Parser for fangstdata yearly CSVs.

For each year where raw is newer than parsed (or parsed missing):
  1. Download {year}.csv.zip from raw/
  2. Unzip
  3. Read with DuckDB (semicolon delim, UTF-8, all-string first pass)
  4. Snake-case column names
  5. Cast numeric/date columns
  6. Write hive-partitioned: parsed/v1/year={year}/part-0.parquet
  7. Update parsed.meta.json next to it

Env vars:
    GCS_BUCKET   default sondre_brreg_data
    GCS_PREFIX   default fangstdata
    YEARS        CSV of years to force-process (default: detect from raw/parsed timestamps)
    RUN_MODE     daily / backfill (default: daily)
                 backfill = process every year regardless of parsed.meta
    STATE_DIR    local working dir (default: /data)

GCS layout:
    gs://{bucket}/{prefix}/raw/{year}.csv.zip                (input)
    gs://{bucket}/{prefix}/raw/{year}.meta.json              (input)
    gs://{bucket}/{prefix}/parsed/v1/year={year}/part-0.parquet
    gs://{bucket}/{prefix}/parsed/v1/year={year}/parsed.meta.json
"""

import json
import os
import shutil
import subprocess
import sys
import time
import uuid
import zipfile
from datetime import date, datetime, timezone

import duckdb
from google.cloud import storage

from columns import to_snake


GCS_BUCKET = os.environ.get("GCS_BUCKET", "sondre_brreg_data")
GCS_PREFIX = os.environ.get("GCS_PREFIX", "fangstdata")
RUN_MODE = os.environ.get("RUN_MODE", "daily")
STATE_DIR = os.environ.get("STATE_DIR", "/data")


NUMERIC_COLS = {
    "antall_stykk", "bruttovekt", "produktvekt", "produktvekt_over_kvote",
    "rundvekt", "rundvekt_over_kvote",
    "enhetspris_for_kjoper", "belop_for_kjoper",
    "enhetspris_for_fisker", "belop_for_fisker",
    "stottebelop", "lagsavgift", "inndradd_fangstverdi", "etterbetaling", "fangstverdi",
    "storste_lengde", "bruttotonnasje_1969", "bruttotonnasje_annen",
    "byggeaar", "ombyggingsaar", "motorkraft", "motorbyggeaar",
    "fangstaar",
    "lon_hovedomrade", "lat_hovedomrade", "lon_lokasjon", "lat_lokasjon",
    "linjenummer", "dokument_versjonsnummer", "besetning",
}

DATE_COLS = {
    "dokument_salgsdato", "siste_fangstdato", "landingsdato",
}


def _list_raw_years(bucket):
    out = {}
    for blob in bucket.list_blobs(prefix=f"{GCS_PREFIX}/raw/"):
        name = os.path.basename(blob.name)
        if name.endswith(".csv.zip"):
            year = int(name.replace(".csv.zip", ""))
            out.setdefault(year, {})["zip_blob"] = blob
            out[year]["zip_updated"] = blob.updated
        elif name.endswith(".meta.json"):
            year = int(name.replace(".meta.json", ""))
            out.setdefault(year, {})["meta_blob"] = blob
    return out


def _read_parsed_meta(bucket, year):
    blob = bucket.blob(f"{GCS_PREFIX}/parsed/v1/year={year}/parsed.meta.json")
    if not blob.exists():
        return None
    return json.loads(blob.download_as_text())


def _resolve_years(bucket):
    raw = os.environ.get("YEARS", "").strip()
    if raw:
        return sorted(int(y.strip()) for y in raw.split(",") if y.strip())
    raw_years = _list_raw_years(bucket)
    if RUN_MODE == "backfill":
        return sorted(raw_years.keys())
    todo = []
    for year, info in raw_years.items():
        meta_blob = info.get("meta_blob")
        if not meta_blob:
            continue
        raw_meta = json.loads(meta_blob.download_as_text())
        parsed_meta = _read_parsed_meta(bucket, year)
        if parsed_meta is None:
            todo.append(year)
        elif parsed_meta.get("source_etag") != raw_meta.get("etag"):
            todo.append(year)
    return sorted(todo)


def _process_year(bucket, year):
    print(f"\n  --- {year} ---", flush=True)
    started = time.time()

    raw_blob = bucket.blob(f"{GCS_PREFIX}/raw/{year}.csv.zip")
    raw_meta_blob = bucket.blob(f"{GCS_PREFIX}/raw/{year}.meta.json")
    if not raw_blob.exists():
        print(f"    SKIP: raw zip missing", flush=True)
        return None
    raw_meta = json.loads(raw_meta_blob.download_as_text()) if raw_meta_blob.exists() else {}

    zip_local = os.path.join(STATE_DIR, f"{year}.csv.zip")
    csv_local = os.path.join(STATE_DIR, f"{year}.csv")
    pq_local = os.path.join(STATE_DIR, f"{year}.parquet")

    print(f"    download zip ({raw_meta.get('content_length',0):,} bytes)...", flush=True)
    raw_blob.download_to_filename(zip_local)

    print(f"    unzip...", flush=True)
    with zipfile.ZipFile(zip_local) as zf:
        names = zf.namelist()
        csv_name = next((n for n in names if n.endswith(".csv")), names[0])
        with zf.open(csv_name) as src, open(csv_local, "wb") as dst:
            shutil.copyfileobj(src, dst)
    csv_size = os.path.getsize(csv_local)
    print(f"    csv size: {csv_size:,} bytes", flush=True)

    print(f"    read header for column map...", flush=True)
    with open(csv_local, "r", encoding="utf-8") as f:
        header_line = f.readline().rstrip("\n").rstrip("\r")
    headers_raw = [h.strip().strip('"') for h in header_line.split(";")]
    cmap = {h: to_snake(h) for h in headers_raw}
    snake_headers = [cmap[h] for h in headers_raw]

    print(f"    columns: {len(snake_headers)} (numeric coercions: {sum(1 for c in snake_headers if c in NUMERIC_COLS)}, date coercions: {sum(1 for c in snake_headers if c in DATE_COLS)})", flush=True)

    con = duckdb.connect()
    con.execute("PRAGMA threads=4")

    quoted_orig = ",".join(f"'{h}'" for h in headers_raw)
    quoted_snake = ",".join(f'"{c}"' for c in snake_headers)

    print(f"    read CSV with duckdb...", flush=True)
    con.execute(f"""
        CREATE TABLE raw AS
        SELECT * FROM read_csv(
            '{csv_local}',
            delim=';',
            header=true,
            quote='"',
            escape='"',
            all_varchar=true,
            sample_size=-1,
            null_padding=true,
            ignore_errors=true,
            store_rejects=true
        )
    """)
    rejects = con.execute("SELECT COUNT(*) FROM reject_errors").fetchone()[0] if con.execute("SELECT COUNT(*) FROM duckdb_tables() WHERE table_name='reject_errors'").fetchone()[0] else 0
    if rejects:
        print(f"    rejected rows: {rejects:,}", flush=True)
    n_rows = con.execute("SELECT COUNT(*) FROM raw").fetchone()[0]
    print(f"    rows: {n_rows:,}", flush=True)

    actual_cols = [r[0] for r in con.execute("DESCRIBE raw").fetchall()]
    actual_snake = [to_snake(c) for c in actual_cols]

    select_exprs = []
    for orig, snake in zip(actual_cols, actual_snake):
        if snake in NUMERIC_COLS:
            select_exprs.append(f"TRY_CAST(REPLACE(\"{orig}\", ',', '.') AS DOUBLE) AS \"{snake}\"")
        elif snake in DATE_COLS:
            select_exprs.append(f"TRY_STRPTIME(\"{orig}\", '%d.%m.%Y') AS \"{snake}\"")
        else:
            select_exprs.append(f"\"{orig}\" AS \"{snake}\"")

    print(f"    cast and write parquet...", flush=True)
    con.execute(f"""
        COPY (SELECT {','.join(select_exprs)} FROM raw)
        TO '{pq_local}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    pq_size = os.path.getsize(pq_local)
    print(f"    parquet: {pq_size:,} bytes", flush=True)

    out_blob = bucket.blob(f"{GCS_PREFIX}/parsed/v1/year={year}/part-0.parquet")
    out_blob.upload_from_filename(pq_local)
    print(f"    uploaded gs://{GCS_BUCKET}/{out_blob.name}", flush=True)

    parsed_meta = {
        "year": year,
        "rows": n_rows,
        "columns": len(snake_headers),
        "source_etag": raw_meta.get("etag"),
        "source_last_modified": raw_meta.get("last_modified"),
        "source_content_length": raw_meta.get("content_length"),
        "parsed_at": datetime.now(timezone.utc).isoformat(),
        "parsed_size": pq_size,
        "parser_version": "v1",
    }
    meta_blob = bucket.blob(f"{GCS_PREFIX}/parsed/v1/year={year}/parsed.meta.json")
    meta_blob.upload_from_string(json.dumps(parsed_meta, indent=2), content_type="application/json")
    print(f"    meta uploaded", flush=True)

    for p in (zip_local, csv_local, pq_local):
        try:
            os.unlink(p)
        except OSError:
            pass

    print(f"    done in {time.time() - started:.1f}s", flush=True)
    return {"year": year, "rows": n_rows, "parsed_size": pq_size}


def main():
    started_at = datetime.now(timezone.utc)
    run_id = str(uuid.uuid4())
    os.makedirs(STATE_DIR, exist_ok=True)

    print("=" * 60, flush=True)
    print(f"  fangstdata-parser", flush=True)
    print(f"  run_id: {run_id}", flush=True)
    print(f"  mode:   {RUN_MODE}", flush=True)
    print(f"  GCS:    gs://{GCS_BUCKET}/{GCS_PREFIX}/", flush=True)
    print("=" * 60, flush=True)

    gcs = storage.Client()
    bucket = gcs.bucket(GCS_BUCKET)

    years = _resolve_years(bucket)
    print(f"\n  years to process: {years if years else '(none — all parsed are current)'}", flush=True)

    summary = []
    for year in years:
        result = _process_year(bucket, year)
        if result:
            summary.append(result)

    print(f"\n  --- summary ---", flush=True)
    for s in summary:
        print(f"    {s['year']}  rows={s['rows']:>10,}  parsed_size={s['parsed_size']:>12,}", flush=True)
    print(f"\n  total rows: {sum(s['rows'] for s in summary):,}", flush=True)
    print(f"  runtime: {(datetime.now(timezone.utc) - started_at).total_seconds():.1f}s", flush=True)


if __name__ == "__main__":
    main()

import logging
import tempfile
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO

import polars as pl
import pyarrow.parquet as pq
from helpers import BUCKET, LANDING_PREFIX, STAGING_PREFIX, s3_client, list_keys, put_bytes, upload_file

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

START_YEAR, END_YEAR = 2000, 2025
SUFFIX = f"{START_YEAR}_{END_YEAR}"

LANDING_KEY = f"{LANDING_PREFIX}/weather_observations_{SUFFIX}/"
S3_OUT_PREFIX = f"{STAGING_PREFIX}/weather_observations/batches_{SUFFIX}"
SKIPPED_KEY = f"{STAGING_PREFIX}/skipped/skipped_{SUFFIX}.csv"

BATCH_SIZE = 100            # stations in memory at once
BATCHES_PER_FILE = 100      # stations per output file = BATCH_SIZE × BATCHES_PER_FILE
MAX_WORKERS = 8

SCHEMA = pl.Schema([
    ("station_id", pl.Utf8),
    ("date", pl.Date),
    ("prcp", pl.Float64),   # inches
    ("snow", pl.Float64),   # inches
    ("snwd", pl.Float64),   # inches
    ("tmax", pl.Float64),   # °F
    ("tmin", pl.Float64),   # °F
])

RENAME = {"STATION": "station_id", "DATE": "date", "PRCP": "prcp", "SNOW": "snow",
          "SNWD": "snwd", "TMAX": "tmax", "TMIN": "tmin"}

# Skip reasons
S3_ERROR, NOT_NOAA_CSV, PARSE_ERROR, HEADER_ONLY = "S3_ERROR", "NOT_NOAA_CSV", "PARSE_ERROR", "HEADER_ONLY"


def read_csv(key: str):
    """Return (key, DataFrame or None, skip reason or None, detail)."""
    try:
        body = s3_client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:
        return key, None, S3_ERROR, str(e)

    # Valid NOAA files start with the header row (rejects empty files and HTML error pages)
    if not body.lstrip().startswith((b'"STATION"', b"STATION")):
        return key, None, NOT_NOAA_CSV, body[:40].decode(errors="replace")

    try:
        df = pl.read_csv(BytesIO(body), infer_schema_length=None,
                         schema_overrides={"STATION": pl.Utf8, "DATE": pl.Date})
    except pl.exceptions.PolarsError as e:
        return key, None, PARSE_ERROR, str(e).splitlines()[0]

    if df.height == 0:
        return key, None, HEADER_ONLY, ""

    # Rename columns to lowercase/ Lit columns=None station never reported
    df = df.rename(RENAME, strict=False)
    df = df.select([pl.col(c) if c in df.columns else pl.lit(None).alias(c) for c in SCHEMA]).cast(SCHEMA)
    return key, df, None, ""


def read_batch(pool, keys, skipped):
    """Read one batch of station files; record skipped ones. Returns a sorted DataFrame or None."""
    frames = []
    for key, df, reason, detail in pool.map(read_csv, keys):
        if df is not None:
            frames.append(df)
            continue
        skipped.append((key, reason, detail))
        if reason != HEADER_ONLY:
            logging.warning("Skipped %s (%s: %s)", key, reason, detail)
    return pl.concat(frames).sort("station_id", "date") if frames else None


def main():
    keys = list(list_keys(LANDING_KEY, suffix=".csv"))
    logging.info("Found %d station files", len(keys))

    total_rows, skipped = 0, []
    file_size = BATCH_SIZE * BATCHES_PER_FILE

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        for part, f in enumerate(range(0, len(keys), file_size)):
            with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:   # deleted automatically
                writer, part_rows = None, 0

                for b in range(f, min(f + file_size, len(keys)), BATCH_SIZE):
                    batch = read_batch(pool, keys[b:b + BATCH_SIZE], skipped)
                    if batch is None:
                        continue
                    table = batch.to_arrow()
                    if writer is None:
                        writer = pq.ParquetWriter(tmp.name, table.schema, compression="zstd")
                    writer.write_table(table)
                    part_rows += table.num_rows
                    del batch, table

                if writer is None:
                    logging.info("Part %d: no valid files", part)
                    continue

                writer.close()
                upload_file(tmp.name, f"{S3_OUT_PREFIX}/part_{part:04d}.parquet")

            total_rows += part_rows
            logging.info("Part %d (%d/%d files): %d rows, %d total",
                         part, min(f + file_size, len(keys)), len(keys), part_rows, total_rows)

    report = pl.DataFrame(skipped, schema=["key", "reason", "detail"], orient="row")
    put_bytes(report.write_csv(), SKIPPED_KEY)

    logging.info("Done: %d rows, %d files skipped", total_rows, len(skipped))
    logging.info("Skipped by reason:\n%s", report["reason"].value_counts())


if __name__ == "__main__":
    main()